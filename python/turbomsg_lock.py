"""Thin Python client for turbomsg S3-backed distributed locks.

Protocol-compatible with the TypeScript lock in src/lock.ts.
Both clients read/write the same JSON format to the same S3 keys,
so a Python writer and a TypeScript writer safely coordinate.

Lock file format (locks/{name}.json):
    {"owner": "...", "acquiredAt": "...", "expiresAt": "...", "purpose": "..."}

Requires: boto3 (uses the default credential chain).

Usage:
    from turbomsg_lock import acquire

    lease = acquire(
        bucket="my-bucket",
        name="ducklake-public",
        owner=f"{socket.gethostname()}:{os.getpid()}",
        ttl_seconds=300,
        purpose="ship equity dailybars",
    )
    try:
        # ... do work ...
        lease.extend(600)  # extend if long-running
    finally:
        lease.release()
"""

from __future__ import annotations

import json
import os
import socket
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import boto3
from botocore.exceptions import ClientError


@dataclass
class LockState:
    owner: str
    acquiredAt: str  # noqa: N815 — matches TypeScript field name
    expiresAt: str  # noqa: N815
    purpose: str

    def to_json(self) -> str:
        return json.dumps(
            {
                "owner": self.owner,
                "acquiredAt": self.acquiredAt,
                "expiresAt": self.expiresAt,
                "purpose": self.purpose,
            },
            indent=2,
        )

    @staticmethod
    def from_json(data: str) -> LockState:
        d = json.loads(data)
        return LockState(
            owner=d["owner"],
            acquiredAt=d["acquiredAt"],
            expiresAt=d["expiresAt"],
            purpose=d["purpose"],
        )

    @property
    def expired(self) -> bool:
        return datetime.fromisoformat(self.expiresAt.replace("Z", "+00:00")) < datetime.now(UTC)


def _lock_key(name: str) -> str:
    return f"locks/{name}.json"


def _expires_at(ttl_seconds: int) -> str:
    return (datetime.now(UTC) + timedelta(seconds=ttl_seconds)).isoformat().replace("+00:00", "Z")


def _read_lock(s3, bucket: str, name: str) -> LockState | None:
    try:
        resp = s3.get_object(Bucket=bucket, Key=_lock_key(name))
        return LockState.from_json(resp["Body"].read().decode())
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            return None
        raise


def _write_lock(s3, bucket: str, name: str, state: LockState) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=_lock_key(name),
        Body=state.to_json().encode(),
        ContentType="application/json",
    )


def _delete_lock(s3, bucket: str, name: str) -> None:
    s3.delete_object(Bucket=bucket, Key=_lock_key(name))


class LeaseHandle:
    """Handle returned by acquire(). Call extend() and release()."""

    def __init__(self, s3, bucket: str, name: str, state: LockState, default_ttl: int):
        self._s3 = s3
        self._bucket = bucket
        self._name = name
        self.state = state
        self._default_ttl = default_ttl
        self._released = False

    def extend(self, ttl_seconds: int | None = None) -> bool:
        """Extend the TTL. Returns False if the lease was stolen."""
        if self._released:
            return False
        current = _read_lock(self._s3, self._bucket, self._name)
        if (
            not current
            or current.owner != self.state.owner
            or current.acquiredAt != self.state.acquiredAt
        ):
            return False
        self.state.expiresAt = _expires_at(ttl_seconds or self._default_ttl)
        _write_lock(self._s3, self._bucket, self._name, self.state)
        return True

    def release(self) -> None:
        """Release the lock. Always call in a finally block."""
        if self._released:
            return
        self._released = True
        try:
            current = _read_lock(self._s3, self._bucket, self._name)
            if (
                current
                and current.owner == self.state.owner
                and current.acquiredAt == self.state.acquiredAt
            ):
                _delete_lock(self._s3, self._bucket, self._name)
        except Exception:
            pass  # best effort — TTL will expire anyway

    def __enter__(self) -> LeaseHandle:
        return self

    def __exit__(self, *exc) -> None:
        self.release()


def acquire(
    bucket: str,
    name: str,
    owner: str | None = None,
    ttl_seconds: int = 30,
    purpose: str = "",
    wait_seconds: float = 60.0,
    retry_seconds: float = 1.0,
    region: str | None = None,
    profile: str | None = None,
) -> LeaseHandle:
    """Acquire a distributed lock. Blocks until acquired or timeout.

    Args:
        bucket: S3 bucket name.
        name: Lock name — maps to locks/{name}.json in S3.
        owner: Who is taking the lock (default: hostname:pid).
        ttl_seconds: Lease duration in seconds (default: 30).
        purpose: What the lock is for (logged in the lock file).
        wait_seconds: Max time to wait for acquisition (default: 60).
        retry_seconds: Retry interval while waiting (default: 1).
        region: AWS region (default: from env/config).
        profile: AWS profile (default: from env/config).
    """
    if owner is None:
        owner = f"{socket.gethostname()}:{os.getpid()}"

    session = boto3.Session(profile_name=profile, region_name=region)
    s3 = session.client("s3")

    deadline = time.monotonic() + wait_seconds

    state = LockState(
        owner=owner,
        acquiredAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        expiresAt=_expires_at(ttl_seconds),
        purpose=purpose,
    )

    while time.monotonic() < deadline:
        current = _read_lock(s3, bucket, name)

        if current is None or current.expired:
            # No lock or expired — take it
            _write_lock(s3, bucket, name, state)
            # Verify ownership (S3 strong read-after-write)
            check = _read_lock(s3, bucket, name)
            if (
                check
                and check.owner == state.owner
                and check.acquiredAt == state.acquiredAt
            ):
                return LeaseHandle(s3, bucket, name, state, ttl_seconds)

        time.sleep(retry_seconds)

    raise TimeoutError(
        f'Timeout acquiring lock "{name}" after {wait_seconds}s (owner: {owner})'
    )


def inspect(
    bucket: str,
    name: str,
    region: str | None = None,
    profile: str | None = None,
) -> dict | None:
    """Inspect a lock without acquiring it. Returns None if no lock exists."""
    session = boto3.Session(profile_name=profile, region_name=region)
    s3 = session.client("s3")
    state = _read_lock(s3, bucket, name)
    if state is None:
        return None
    return {
        "owner": state.owner,
        "acquiredAt": state.acquiredAt,
        "expiresAt": state.expiresAt,
        "purpose": state.purpose,
        "expired": state.expired,
    }


def force_break(
    bucket: str,
    name: str,
    region: str | None = None,
    profile: str | None = None,
) -> None:
    """Force-break a lock. Use only for manual recovery."""
    session = boto3.Session(profile_name=profile, region_name=region)
    s3 = session.client("s3")
    _delete_lock(s3, bucket, name)
