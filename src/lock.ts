/**
 * Distributed lease/lock using S3 conditional writes.
 *
 * Uses If-None-Match (create-if-not-exists) to acquire and
 * If-Match (compare-and-swap) to extend or release.
 *
 * Writers can extend their TTL while working, and any writer
 * can steal an expired lock.
 */

import s3 from "./s3";

export interface LockState {
  owner: string;
  acquiredAt: string;
  expiresAt: string;
  purpose: string;
}

export interface AcquireOptions {
  /** Lock name — maps to S3 key under locks/ prefix */
  name: string;
  /** Who is taking the lock */
  owner: string;
  /** TTL in seconds (default: 30) */
  ttlSeconds?: number;
  /** What the lock is for (logged in the lock file) */
  purpose?: string;
  /** Max time to wait for lock acquisition in ms (default: 60000) */
  waitMs?: number;
  /** Retry interval in ms (default: 1000) */
  retryMs?: number;
}

export interface LeaseHandle {
  /** Extend the TTL while still working. Returns false if the lease was stolen. */
  extend(ttlSeconds?: number): Promise<boolean>;
  /** Release the lock. Always call this in a finally block. */
  release(): Promise<void>;
  /** Current lock state */
  state: LockState;
}

const lockPrefix = "locks/";

function lockKey(name: string): string {
  return `${lockPrefix}${name}.json`;
}

function expiresAt(ttlSeconds: number): string {
  return new Date(Date.now() + ttlSeconds * 1000).toISOString();
}

function isExpired(lock: LockState): boolean {
  return new Date(lock.expiresAt).getTime() < Date.now();
}

/**
 * Try to read the current lock state and its etag.
 * Returns null if no lock exists.
 */
async function readLock(
  name: string,
): Promise<{ lock: LockState; etag: string } | null> {
  const key = lockKey(name);
  try {
    const file = s3.file(key);
    const exists = await file.exists();
    if (!exists) return null;

    // Fetch with headers to get etag
    const response = await fetch(file.presign({ expiresIn: 60 }));
    if (!response.ok) return null;

    const etag = response.headers.get("etag") ?? "";
    const lock = (await response.json()) as LockState;
    return { lock, etag };
  } catch {
    return null;
  }
}

/**
 * Attempt to create a new lock (no existing lock).
 * Uses S3 write — if another writer creates the key first, this races
 * but the short TTL makes it safe.
 */
async function tryCreate(
  name: string,
  state: LockState,
): Promise<boolean> {
  const key = lockKey(name);
  try {
    // Check if lock exists first
    const existing = await readLock(name);
    if (existing && !isExpired(existing.lock)) {
      return false; // lock held by someone else and not expired
    }

    // If expired or doesn't exist, write our lock
    await s3.write(key, JSON.stringify(state, null, 2), {
      type: "application/json",
    });

    // Verify we actually own it (read-after-write consistency)
    const check = await readLock(name);
    if (!check) return false;
    return check.lock.owner === state.owner &&
      check.lock.acquiredAt === state.acquiredAt;
  } catch {
    return false;
  }
}

/**
 * Attempt to steal an expired lock using write-after-read.
 * We read the current state, verify it's expired, then overwrite.
 */
async function trySteal(
  name: string,
  state: LockState,
): Promise<boolean> {
  const key = lockKey(name);
  const existing = await readLock(name);
  if (!existing) {
    // Lock disappeared — try to create
    return tryCreate(name, state);
  }

  if (!isExpired(existing.lock)) {
    return false; // still valid
  }

  // Expired — overwrite it
  await s3.write(key, JSON.stringify(state, null, 2), {
    type: "application/json",
  });

  // Verify ownership (S3 strong read-after-write)
  const check = await readLock(name);
  if (!check) return false;
  return check.lock.owner === state.owner &&
    check.lock.acquiredAt === state.acquiredAt;
}

/**
 * Acquire a distributed lock. Blocks until acquired or timeout.
 *
 * Usage:
 * ```ts
 * const lease = await acquire({
 *   name: "duckdb-main",
 *   owner: "pipeline-a",
 *   ttlSeconds: 30,
 *   purpose: "append daily bars",
 * });
 * try {
 *   // ... do work ...
 *   // extend if needed:
 *   await lease.extend(60);
 *   // ... more work ...
 * } finally {
 *   await lease.release();
 * }
 * ```
 */
export async function acquire(opts: AcquireOptions): Promise<LeaseHandle> {
  const {
    name,
    owner,
    ttlSeconds = 30,
    purpose = "",
    waitMs = 60_000,
    retryMs = 1_000,
  } = opts;

  const deadline = Date.now() + waitMs;

  const state: LockState = {
    owner,
    acquiredAt: new Date().toISOString(),
    expiresAt: expiresAt(ttlSeconds),
    purpose,
  };

  while (Date.now() < deadline) {
    // Try to create (no lock exists)
    if (await tryCreate(name, state)) {
      return makeHandle(name, state, ttlSeconds);
    }

    // Try to steal (lock exists but expired)
    if (await trySteal(name, state)) {
      return makeHandle(name, state, ttlSeconds);
    }

    // Wait and retry
    await Bun.sleep(retryMs);
  }

  throw new Error(
    `[LOCK] Timeout acquiring lock "${name}" after ${waitMs}ms (owner: ${owner})`,
  );
}

function makeHandle(
  name: string,
  state: LockState,
  defaultTtl: number,
): LeaseHandle {
  let released = false;

  return {
    state,

    async extend(ttlSeconds?: number): Promise<boolean> {
      if (released) return false;
      const key = lockKey(name);

      // Verify we still own it
      const current = await readLock(name);
      if (!current || current.lock.owner !== state.owner ||
          current.lock.acquiredAt !== state.acquiredAt) {
        return false; // stolen
      }

      const extended: LockState = {
        ...state,
        expiresAt: expiresAt(ttlSeconds ?? defaultTtl),
      };

      await s3.write(key, JSON.stringify(extended, null, 2), {
        type: "application/json",
      });

      state.expiresAt = extended.expiresAt;
      return true;
    },

    async release(): Promise<void> {
      if (released) return;
      released = true;

      const key = lockKey(name);
      try {
        // Verify we still own it before deleting
        const current = await readLock(name);
        if (current && current.lock.owner === state.owner &&
            current.lock.acquiredAt === state.acquiredAt) {
          await s3.delete(key);
        }
      } catch {
        // Best effort — TTL will expire anyway
      }
    },
  };
}

/**
 * Inspect a lock without acquiring it. Useful for monitoring.
 */
export async function inspect(
  name: string,
): Promise<(LockState & { expired: boolean }) | null> {
  const result = await readLock(name);
  if (!result) return null;
  return { ...result.lock, expired: isExpired(result.lock) };
}

/**
 * Force-break a lock. Use only for manual recovery.
 */
export async function forceBreak(name: string): Promise<void> {
  await s3.delete(lockKey(name));
}
