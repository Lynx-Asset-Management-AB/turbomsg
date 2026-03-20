/** Writes event files to S3 with sortable IDs */

import s3 from "./s3";
import type { Event } from "./types";

/** Generate a sortable event ID: YYYY-MM-DD-HH-mm-ss-SSS-<random> */
function generateSortableId(): string {
  const now = new Date();
  const pad = (n: number, len = 2) => String(n).padStart(len, "0");
  const datePart = [
    now.getUTCFullYear(),
    pad(now.getUTCMonth() + 1),
    pad(now.getUTCDate()),
    pad(now.getUTCHours()),
    pad(now.getUTCMinutes()),
    pad(now.getUTCSeconds()),
    pad(now.getUTCMilliseconds(), 3),
  ].join("-");

  // 8 random hex chars for uniqueness within the same millisecond
  const rand = crypto.randomUUID().replace(/-/g, "").slice(0, 8);
  return `${datePart}-${rand}`;
}

export class Producer {
  /** Publish an event to a topic. Returns the generated event ID. */
  async publish<T = unknown>(topic: string, payload: T): Promise<string> {
    const id = generateSortableId();
    const event: Event<T> = {
      id,
      topic,
      timestamp: new Date().toISOString(),
      payload,
    };

    const key = `topics/${topic}/${id}.json`;
    await s3.write(key, JSON.stringify(event), {
      type: "application/json",
    });

    // Update the latest pointer for fast head lookups
    await s3.write(
      `topics/${topic}/latest.json`,
      JSON.stringify({ lastId: id, updatedAt: event.timestamp }),
      { type: "application/json" },
    );

    return id;
  }

  /** Publish multiple events to a topic. Returns all generated IDs. */
  async publishBatch<T = unknown>(
    topic: string,
    payloads: T[],
  ): Promise<string[]> {
    const ids: string[] = [];
    for (const payload of payloads) {
      ids.push(await this.publish(topic, payload));
    }
    return ids;
  }
}
