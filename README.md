# turbomsg

A **protocol convention** for distributed messaging and coordination over S3. No broker, no database, no shared library — just a set of JSON file layouts and S3 operations that any language can implement.

Anything that can read and write to S3 can participate: Python, TypeScript, Rust, Go, shell scripts, a Lambda function. The Bun and Python implementations in this repo are **reference examples**, not libraries to import.

Inspired by Turbopuffer's architecture: use S3 as both the message bus and source of truth. Coordination happens via shared JSON files and S3's strong read-after-write consistency.

## The protocol

### S3 layout

```
bucket/
├── catalog.json                              # topic registry
├── topics/
│   └── order.created/
│       ├── 2026-03-20-10-30-00-000-a1b2c3d4.json
│       ├── 2026-03-20-10-30-01-123-e5f6a7b8.json
│       └── latest.json                       # head pointer
├── offsets/
│   └── order.created/
│       └── billing-service.json              # consumer cursor
├── heartbeats/
│   └── order.created/
│       └── billing-service.json              # liveness signal
└── locks/
    └── duckdb-main.json                      # distributed lease
```

### Events

**Topics** are S3 prefixes (`topics/{name}/`). **Events** are individual JSON files with sortable timestamp-based IDs (`YYYY-MM-DD-HH-mm-ss-SSS-<hex>`) for chronological ordering. **Offsets** are per-consumer-group cursor files that track progress. A central **catalog.json** provides service discovery.

```
Producer                        S3 Bucket                         Consumer
   │                               │                                 │
   ├── write event ──────────────► topics/orders/2026-03-20-...json  │
   │                               │                                 │
   │                               │ ◄── list(startAfter=lastId) ───┤
   │                               │ ──── new event keys ──────────► │
   │                               │                                 │
   │                               │ ◄── commit offset ─────────────┤
   │                               offsets/orders/billing.json       │
```

### Distributed lock

Coordinate multiple writers to a shared resource (e.g. a DuckDB catalog on S3) using TTL-based leases.

**Lock file**: `locks/{name}.json`

```json
{
  "owner": "pipeline-a:12345",
  "acquiredAt": "2026-03-23T13:10:54.048Z",
  "expiresAt": "2026-03-23T13:15:54.048Z",
  "purpose": "append daily bars"
}
```

**Operations:**

| Operation | How |
|-----------|-----|
| **Acquire** | Read lock. If missing or expired, write your state. Verify via read-after-write (S3 strong consistency). Retry until acquired or timeout. |
| **Extend** | Read lock, verify you still own it (`owner` + `acquiredAt` match), overwrite with new `expiresAt`. |
| **Release** | Read lock, verify ownership, delete the file. |
| **Steal** | If a lock exists but `expiresAt` is in the past, overwrite it. The previous holder crashed. |
| **Inspect** | Read lock file without modifying. For monitoring and debugging. |

**Safety properties:**
- S3 strong read-after-write consistency ensures the verify step catches races
- TTL expiry means crashed writers never permanently block others
- Any language that can GET/PUT/DELETE S3 objects can participate

## Reference implementations

This repo contains example implementations in two languages. They are **not** libraries to depend on — copy the logic or reimplement the protocol in your own project.

### Bun/TypeScript (`src/`)

Zero-dependency implementation using Bun's native `S3Client`.

```bash
bun install
```

```env
S3_BUCKET=my-queue-bucket
S3_REGION=eu-north-1
S3_ACCESS_KEY_ID=...
S3_SECRET_ACCESS_KEY=...
```

**Lock example:**

```ts
import { acquire } from "./index";

const lease = await acquire({
  name: "ducklake-public",
  owner: "pipeline-a",
  ttlSeconds: 300,
  purpose: "append daily bars",
});

try {
  // ... do work ...
  await lease.extend(300);  // still working, extend TTL
  // ... more work ...
} finally {
  await lease.release();
}
```

**Event example:**

```ts
import { Producer, Consumer } from "./index";

const producer = new Producer();
await producer.publish("order.created", { orderId: "abc-123", amount: 99.95 });

const consumer = new Consumer("order.created", "billing-service");
await consumer.consume(async (event) => {
  console.log(`Processing: ${event.payload.orderId}`);
});
```

### Python (`python/`)

Requires `boto3`. Uses the standard AWS credential chain.

**Lock example:**

```python
from turbomsg_lock import acquire

with acquire(
    bucket="my-queue-bucket",
    name="ducklake-public",
    ttl_seconds=300,
    purpose="append daily bars",
    profile="ai-sandbox",
    region="eu-north-1",
) as lease:
    # ... do work ...
    lease.extend(300)
    # ... more work ...
```

**Event example:**

```python
from turbomsg_events import Producer, Consumer

producer = Producer(bucket="my-queue-bucket", profile="ai-sandbox", region="eu-north-1")
producer.publish("ducklake.ship.completed", {
    "catalog": "public.ducklake",
    "table": "minutebars",
    "rows_written": 137015806,
})

consumer = Consumer(
    bucket="my-queue-bucket",
    topic="ducklake.ship.completed",
    group_id="auto-research",
    profile="ai-sandbox",
    region="eu-north-1",
)
for event in consumer.poll():
    print(event["payload"]["table"])
```

## Implementing in your own project

To participate in turbomsg coordination, implement these S3 operations against the same bucket:

**Lock (minimal):**
1. `GET locks/{name}.json` — read current state (handle 404 = no lock)
2. `PUT locks/{name}.json` — write your lock state JSON
3. `DELETE locks/{name}.json` — release
4. After PUT, always GET to verify you won the race

**Events (minimal):**
1. `PUT topics/{topic}/{sortable-id}.json` — publish
2. `LIST topics/{topic}/ startAfter={lastId}` — poll for new events
3. `GET/PUT offsets/{topic}/{group}.json` — track consumer progress

That's it. No SDK, no client library, no version compatibility concerns.

## API reference (Bun)

### `Catalog`

| Method | Description |
|--------|-------------|
| `load()` | Load the full catalog from S3 |
| `register(name, { schema, description })` | Register a new topic |
| `list()` | List all topic names |
| `get(name)` | Get topic metadata |
| `unregister(name)` | Remove a topic |

### `Producer`

| Method | Description |
|--------|-------------|
| `publish(topic, payload)` | Write a single event, returns its ID |
| `publishBatch(topic, payloads)` | Write multiple events sequentially |

### `Consumer`

| Method | Description |
|--------|-------------|
| `poll(maxMessages?)` | Fetch new events without committing |
| `consume(handler, maxMessages?)` | Poll + process + commit offset |
| `getOffset()` | Read current offset |
| `commitOffset(lastId)` | Manually commit an offset |
| `heartbeat()` | Update liveness status in S3 |

### `Lock`

| Function | Description |
|----------|-------------|
| `acquire(opts)` | Acquire a lease. Blocks until acquired or timeout. Returns a `LeaseHandle`. |
| `inspect(name)` | Read lock state without acquiring. Returns owner, TTL, expired status. |
| `forceBreak(name)` | Delete a lock. Use only for manual recovery. |

**`LeaseHandle`**

| Method | Description |
|--------|-------------|
| `extend(ttlSeconds?)` | Extend the TTL. Returns `false` if the lease was stolen. |
| `release()` | Release the lock. Always call in a `finally` block. |
| `state` | Current lock state (owner, acquiredAt, expiresAt, purpose). |

**`AcquireOptions`**

| Option | Default | Description |
|--------|---------|-------------|
| `name` | required | Lock name — maps to `locks/{name}.json` in S3 |
| `owner` | required | Identifier for the lock holder |
| `ttlSeconds` | 30 | Lease duration in seconds |
| `purpose` | `""` | Description of what the lock is for |
| `waitMs` | 60000 | Max time to wait for acquisition |
| `retryMs` | 1000 | Retry interval while waiting |

## Design choices

- **Protocol, not library** — Any language participates by following the S3 file conventions
- **Sortable IDs** — `YYYY-MM-DD-HH-mm-ss-SSS-<hex>` ensures lexicographic = chronological
- **`startAfter` pagination** — Consumers only list keys newer than their offset (no full scans)
- **At-least-once delivery** — Offset commits after processing; crashes may reprocess
- **Stateless** — All state lives in S3; any process can pick up where another left off
- **TTL-based leases** — Dead producers don't block the queue; locks expire and get stolen
- **Lease extension** — Long-running writers heartbeat their TTL to avoid premature expiry

## Requirements

- Any S3-compatible storage (AWS S3, MinIO, R2, etc.) with strong read-after-write consistency
- Reference implementations: [Bun](https://bun.sh) >= 1.3 (TypeScript), Python 3.10+ with boto3
