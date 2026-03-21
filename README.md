# turbomsg

S3-backed distributed message queue and coordination primitives for Bun. No broker, no database — just S3.

Inspired by Turbopuffer's architecture: use S3 as both the message bus and source of truth. Coordination happens via shared JSON files and S3's strong read-after-write consistency.

## How it works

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

**Topics** are S3 prefixes (`topics/{name}/`). **Events** are individual JSON files with sortable timestamp-based IDs for chronological ordering. **Offsets** are per-consumer-group cursor files that track progress. A central **catalog.json** provides service discovery.

## Quick start

```bash
bun install
```

Set environment variables (or use a `.env` file — Bun loads it automatically):

```env
S3_BUCKET=my-queue-bucket
S3_ENDPOINT=https://s3.us-east-1.amazonaws.com
S3_ACCESS_KEY_ID=...
S3_SECRET_ACCESS_KEY=...
S3_REGION=us-east-1
```

### Register a topic

```ts
import { Catalog } from "./index";

const catalog = new Catalog();
await catalog.register("order.created", {
  schema: "v1",
  description: "Order lifecycle events",
});
```

### Produce events

```ts
import { Producer } from "./index";

const producer = new Producer();
const id = await producer.publish("order.created", {
  orderId: "abc-123",
  amount: 99.95,
  currency: "SEK",
});
console.log(`Published: ${id}`);
```

### Consume events

```ts
import { Consumer } from "./index";

const consumer = new Consumer("order.created", "billing-service");

// Process new events and auto-commit offset
const count = await consumer.consume(async (event) => {
  console.log(`Processing order: ${event.payload.orderId}`);
});
console.log(`Processed ${count} events`);
```

### Poll loop

```ts
const consumer = new Consumer("order.created", "billing-service");

setInterval(async () => {
  const count = await consumer.consume(async (event) => {
    // handle event
  });
  if (count > 0) console.log(`Processed ${count} events`);
  await consumer.heartbeat();
}, 5000);
```

### Distributed lock

Coordinate multiple writers to a shared resource (e.g. a DuckDB file in S3) using TTL-based leases.

```ts
import { acquire } from "./index";

const lease = await acquire({
  name: "duckdb-main",
  owner: "pipeline-a",
  ttlSeconds: 30,
  purpose: "append daily bars",
});

try {
  // Download shared DuckDB, write to it...

  // Taking longer than expected? Extend the lease:
  await lease.extend(60);

  // Continue working...

  // Upload DuckDB back to S3
} finally {
  await lease.release();
}
```

Multiple writers competing for the same lock will queue up — each retries with backoff until the lock becomes available or the timeout is reached.

```ts
// Writer B tries to acquire the same lock
const lease = await acquire({
  name: "duckdb-main",
  owner: "pipeline-b",
  ttlSeconds: 30,
  purpose: "append sentiment scores",
  waitMs: 120_000,  // wait up to 2 minutes
  retryMs: 2_000,   // check every 2 seconds
});
```

If a producer crashes without releasing, the TTL expires and the next writer steals the lock automatically.

### Monitor and recover locks

```ts
import { inspect, forceBreak } from "./index";

// Check who holds a lock
const lock = await inspect("duckdb-main");
if (lock) {
  console.log(`Held by ${lock.owner}, expires ${lock.expiresAt}, expired: ${lock.expired}`);
}

// Manual recovery — force-break a stuck lock
await forceBreak("duckdb-main");
```

### Python client

A protocol-compatible Python client lives in `python/turbomsg_lock.py`. It reads and writes the same `locks/{name}.json` files, so Python and TypeScript writers safely coordinate.

Requires: `boto3`

```python
from turbomsg_lock import acquire

# Context manager — releases on exit
with acquire(
    bucket="my-queue-bucket",
    name="duckdb-main",
    owner="pipeline-a",
    ttl_seconds=300,
    purpose="append daily bars",
    profile="ai-sandbox",
    region="eu-north-1",
) as lease:
    # Download shared DuckDB, write to it...

    # Taking longer than expected? Extend the lease:
    lease.extend(600)

    # Upload DuckDB back to S3
```

Manual acquire/release:

```python
from turbomsg_lock import acquire, inspect, force_break

lease = acquire(
    bucket="my-queue-bucket",
    name="duckdb-main",
    owner="pipeline-a",
    ttl_seconds=30,
    purpose="append daily bars",
)
try:
    # ... do work ...
    lease.extend(60)
finally:
    lease.release()

# Monitor
lock = inspect(bucket="my-queue-bucket", name="duckdb-main")
# {'owner': 'pipeline-a', 'acquiredAt': '...', 'expiresAt': '...', 'expired': False}

# Manual recovery
force_break(bucket="my-queue-bucket", name="duckdb-main")
```

### Lock protocol

Both the TypeScript and Python clients use the same protocol:

1. **Lock file**: `locks/{name}.json` — a JSON object with `owner`, `acquiredAt`, `expiresAt`, `purpose`
2. **Acquire**: Read lock. If missing or expired, write our state. Verify via read-after-write (S3 strong consistency)
3. **Extend**: Verify ownership, overwrite with new `expiresAt`
4. **Release**: Verify ownership, delete the lock file
5. **TTL expiry**: If a writer crashes, the lock expires and the next writer steals it

Any language can participate by implementing this protocol against the same S3 bucket.

### Python events (producer/consumer)

A protocol-compatible Python producer and consumer live in `python/turbomsg_events.py`.

```python
from turbomsg_events import Producer, Consumer

# Publish an event
producer = Producer(bucket="my-queue-bucket", profile="ai-sandbox", region="eu-north-1")
event_id = producer.publish("ducklake.ship.completed", {
    "catalog": "public.ducklake",
    "table": "minutebars",
    "rows_written": 137015806,
})

# Consume events
consumer = Consumer(
    bucket="my-queue-bucket",
    topic="ducklake.ship.completed",
    group_id="auto-research",
    profile="ai-sandbox",
    region="eu-north-1",
)
events = consumer.poll()
for event in events:
    print(event["payload"]["table"], event["payload"]["rows_written"])

# Commit offset (at-least-once delivery)
if events:
    consumer.commit(events[-1]["id"])
```

## S3 layout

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

## API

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
| `extend(ttlSeconds?)` | Extend the TTL while working. Returns `false` if the lease was stolen. |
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

- **Zero dependencies** — Uses Bun's native `S3Client`, no aws-sdk
- **Sortable IDs** — `YYYY-MM-DD-HH-mm-ss-SSS-<hex>` ensures lexicographic = chronological
- **`startAfter` pagination** — Consumers only list keys newer than their offset (no full scans)
- **At-least-once delivery** — Offset commits after processing; crashes may reprocess
- **Stateless** — All state lives in S3; any process can pick up where another left off
- **TTL-based leases** — Dead producers don't block the queue; locks expire and get stolen
- **Lease extension** — Long-running writers heartbeat their TTL to avoid premature expiry

## Requirements

- [Bun](https://bun.sh) >= 1.3
- Any S3-compatible storage (AWS S3, MinIO, R2, etc.)
