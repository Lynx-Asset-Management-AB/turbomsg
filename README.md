# turbomsg

S3-backed distributed message queue for Bun. No broker, no database — just S3.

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
└── heartbeats/
    └── order.created/
        └── billing-service.json              # liveness signal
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

## Design choices

- **Zero dependencies** — Uses Bun's native `S3Client`, no aws-sdk
- **Sortable IDs** — `YYYY-MM-DD-HH-mm-ss-SSS-<hex>` ensures lexicographic = chronological
- **`startAfter` pagination** — Consumers only list keys newer than their offset (no full scans)
- **At-least-once delivery** — Offset commits after processing; crashes may reprocess
- **Stateless** — All state lives in S3; any process can pick up where another left off

## Requirements

- [Bun](https://bun.sh) >= 1.3
- Any S3-compatible storage (AWS S3, MinIO, R2, etc.)
