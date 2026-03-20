/** Polling, processing, and offset management for S3-backed queue */

import s3 from "./s3";
import type { ConsumeResult, ConsumerHeartbeat, Event, OffsetData } from "./types";

export class Consumer {
  readonly groupId: string;
  readonly topic: string;

  private get offsetKey(): string {
    return `offsets/${this.topic}/${this.groupId}.json`;
  }

  private get heartbeatKey(): string {
    return `heartbeats/${this.topic}/${this.groupId}.json`;
  }

  constructor(topic: string, groupId: string) {
    this.topic = topic;
    this.groupId = groupId;
  }

  /** Read the last committed offset from S3. Returns null if no offset exists. */
  async getOffset(): Promise<string | null> {
    const exists = await s3.exists(this.offsetKey);
    if (!exists) return null;
    const data = (await s3.file(this.offsetKey).json()) as OffsetData;
    return data.lastId;
  }

  /** Commit the offset (last processed ID) to S3. */
  async commitOffset(lastId: string): Promise<void> {
    const offset: OffsetData = {
      groupId: this.groupId,
      topic: this.topic,
      lastId,
      updatedAt: new Date().toISOString(),
    };
    await s3.write(this.offsetKey, JSON.stringify(offset), {
      type: "application/json",
    });
  }

  /**
   * Poll for new events after the last committed offset.
   * Uses S3's `startAfter` to fetch only new messages.
   * Returns at most `maxMessages` events (default 100).
   */
  async poll<T = unknown>(maxMessages = 100): Promise<ConsumeResult<T>> {
    const lastId = await this.getOffset();
    const prefix = `topics/${this.topic}/`;

    // startAfter is the full key of the last consumed event.
    // If no offset, list from the beginning.
    const startAfter = lastId ? `${prefix}${lastId}.json` : undefined;

    const result = await s3.list({
      prefix,
      maxKeys: maxMessages + 1, // +1 to account for latest.json if present
      startAfter,
    });

    const events: Event<T>[] = [];
    const keys = (result.contents ?? [])
      .map((obj) => obj.key)
      .filter((key) => !key.endsWith("latest.json")) // skip the head pointer
      .slice(0, maxMessages);

    for (const key of keys) {
      const file = s3.file(key);
      const event = (await file.json()) as Event<T>;
      events.push(event);
    }

    const newLastId = events.length > 0 ? events.at(-1)!.id : null;

    return { events, lastId: newLastId };
  }

  /**
   * Poll, process each event with the handler, and commit the offset.
   * Returns the number of events processed.
   */
  async consume<T = unknown>(
    handler: (event: Event<T>) => Promise<void> | void,
    maxMessages = 100,
  ): Promise<number> {
    const { events, lastId } = await this.poll<T>(maxMessages);

    for (const event of events) {
      await handler(event);
    }

    if (lastId) {
      await this.commitOffset(lastId);
    }

    return events.length;
  }

  /** Update heartbeat status in S3. Call this periodically to signal liveness. */
  async heartbeat(): Promise<void> {
    const lastId = await this.getOffset();
    const hb: ConsumerHeartbeat = {
      groupId: this.groupId,
      topic: this.topic,
      lastId: lastId ?? "",
      heartbeatAt: new Date().toISOString(),
      status: "active",
    };
    await s3.write(this.heartbeatKey, JSON.stringify(hb), {
      type: "application/json",
    });
  }
}
