/** Shared interfaces for the S3-Queue-TS system */

export interface TopicMetadata {
  schema: string;
  description: string;
  createdAt: string;
}

export interface CatalogData {
  topics: Record<string, TopicMetadata>;
}

export interface Event<T = unknown> {
  id: string;
  topic: string;
  timestamp: string;
  payload: T;
}

export interface OffsetData {
  groupId: string;
  topic: string;
  lastId: string;
  updatedAt: string;
}

export interface ConsumerHeartbeat {
  groupId: string;
  topic: string;
  lastId: string;
  heartbeatAt: string;
  status: "active" | "idle";
}

export interface ConsumeResult<T = unknown> {
  events: Event<T>[];
  lastId: string | null;
}
