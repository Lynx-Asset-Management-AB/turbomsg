"""Thin Python producer/consumer for turbomsg S3-backed event queue.

Protocol-compatible with the TypeScript Producer/Consumer in src/.
Both clients read/write the same event JSON files to the same S3 prefixes.

Event file format (topics/{topic}/{sortable-id}.json):
    {"id": "...", "topic": "...", "timestamp": "...", "payload": {...}}

Offset file format (offsets/{topic}/{group_id}.json):
    {"groupId": "...", "topic": "...", "lastId": "...", "updatedAt": "..."}

Requires: boto3 (uses the default credential chain).

Usage:
    from turbomsg_events import Producer, Consumer

    # Publish
    producer = Producer(bucket="my-bucket", profile="ai-sandbox", region="eu-north-1")
    event_id = producer.publish("ducklake.ship.completed", {
        "catalog": "public.ducklake",
        "table": "minutebars",
        "rows_written": 137015806,
    })

    # Consume
    consumer = Consumer(
        bucket="my-bucket", topic="ducklake.ship.completed",
        group_id="auto-research", profile="ai-sandbox", region="eu-north-1",
    )
    events = consumer.poll()
    for event in events:
        print(event["payload"])
    consumer.commit(events[-1]["id"])
"""

from __future__ import annotations

import json
import secrets
from datetime import UTC, datetime

import boto3


def _sortable_id() -> str:
    """Generate a sortable event ID: YYYY-MM-DD-HH-mm-ss-SSS-<hex8>."""
    now = datetime.now(UTC)
    date_part = now.strftime("%Y-%m-%d-%H-%M-%S-") + f"{now.microsecond // 1000:03d}"
    rand = secrets.token_hex(4)
    return f"{date_part}-{rand}"


class Producer:
    """Publish events to an S3-backed topic."""

    def __init__(
        self,
        bucket: str,
        region: str | None = None,
        profile: str | None = None,
    ):
        self._bucket = bucket
        session = boto3.Session(profile_name=profile, region_name=region)
        self._s3 = session.client("s3")

    def publish(self, topic: str, payload: dict) -> str:
        """Publish a single event. Returns the event ID."""
        event_id = _sortable_id()
        event = {
            "id": event_id,
            "topic": topic,
            "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "payload": payload,
        }

        # Write event file
        self._s3.put_object(
            Bucket=self._bucket,
            Key=f"topics/{topic}/{event_id}.json",
            Body=json.dumps(event, indent=2).encode(),
            ContentType="application/json",
        )

        # Update latest pointer
        self._s3.put_object(
            Bucket=self._bucket,
            Key=f"topics/{topic}/latest.json",
            Body=json.dumps(
                {"lastId": event_id, "updatedAt": event["timestamp"]}
            ).encode(),
            ContentType="application/json",
        )

        return event_id

    def publish_batch(self, topic: str, payloads: list[dict]) -> list[str]:
        """Publish multiple events. Returns all event IDs."""
        return [self.publish(topic, p) for p in payloads]


class Consumer:
    """Poll and consume events from an S3-backed topic."""

    def __init__(
        self,
        bucket: str,
        topic: str,
        group_id: str,
        region: str | None = None,
        profile: str | None = None,
    ):
        self._bucket = bucket
        self._topic = topic
        self._group_id = group_id
        session = boto3.Session(profile_name=profile, region_name=region)
        self._s3 = session.client("s3")

    def _offset_key(self) -> str:
        return f"offsets/{self._topic}/{self._group_id}.json"

    def get_offset(self) -> str | None:
        """Read the last committed offset. Returns None if no offset exists."""
        try:
            resp = self._s3.get_object(Bucket=self._bucket, Key=self._offset_key())
            data = json.loads(resp["Body"].read().decode())
            return data.get("lastId")
        except self._s3.exceptions.NoSuchKey:
            return None

    def commit(self, last_id: str) -> None:
        """Commit the offset (last processed event ID)."""
        offset = {
            "groupId": self._group_id,
            "topic": self._topic,
            "lastId": last_id,
            "updatedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        }
        self._s3.put_object(
            Bucket=self._bucket,
            Key=self._offset_key(),
            Body=json.dumps(offset, indent=2).encode(),
            ContentType="application/json",
        )

    def poll(self, max_messages: int = 100) -> list[dict]:
        """Poll for new events after the last committed offset."""
        last_id = self.get_offset()
        prefix = f"topics/{self._topic}/"
        start_after = f"{prefix}{last_id}.json" if last_id else ""

        kwargs = {
            "Bucket": self._bucket,
            "Prefix": prefix,
            "MaxKeys": max_messages + 1,
        }
        if start_after:
            kwargs["StartAfter"] = start_after

        resp = self._s3.list_objects_v2(**kwargs)
        keys = [
            obj["Key"]
            for obj in resp.get("Contents", [])
            if not obj["Key"].endswith("latest.json")
        ][:max_messages]

        events = []
        for key in keys:
            obj = self._s3.get_object(Bucket=self._bucket, Key=key)
            events.append(json.loads(obj["Body"].read().decode()))

        return events

    def consume(self, handler, max_messages: int = 100) -> int:
        """Poll, process each event, and commit offset. Returns count processed."""
        events = self.poll(max_messages)
        for event in events:
            handler(event)
        if events:
            self.commit(events[-1]["id"])
        return len(events)
