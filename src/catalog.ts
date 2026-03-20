/** Topic registration and discovery via catalog.json in S3 */

import s3 from "./s3";
import type { CatalogData, TopicMetadata } from "./types";

const CATALOG_PATH = "catalog.json";

export class Catalog {
  /** Load the current catalog from S3, or return an empty one if it doesn't exist. */
  async load(): Promise<CatalogData> {
    const exists = await s3.exists(CATALOG_PATH);
    if (!exists) {
      return { topics: {} };
    }
    const file = s3.file(CATALOG_PATH);
    return (await file.json()) as CatalogData;
  }

  /** Persist the catalog to S3. */
  private async save(catalog: CatalogData): Promise<void> {
    await s3.write(CATALOG_PATH, JSON.stringify(catalog, null, 2), {
      type: "application/json",
    });
  }

  /** Register a new topic. Throws if the topic already exists. */
  async register(
    name: string,
    metadata: Omit<TopicMetadata, "createdAt">,
  ): Promise<void> {
    const catalog = await this.load();
    if (catalog.topics[name]) {
      throw new Error(`Topic "${name}" already exists`);
    }
    catalog.topics[name] = {
      ...metadata,
      createdAt: new Date().toISOString(),
    };
    await this.save(catalog);
  }

  /** List all registered topic names. */
  async list(): Promise<string[]> {
    const catalog = await this.load();
    return Object.keys(catalog.topics);
  }

  /** Get metadata for a specific topic. */
  async get(name: string): Promise<TopicMetadata | null> {
    const catalog = await this.load();
    return catalog.topics[name] ?? null;
  }

  /** Remove a topic from the catalog. */
  async unregister(name: string): Promise<void> {
    const catalog = await this.load();
    if (!catalog.topics[name]) {
      throw new Error(`Topic "${name}" not found`);
    }
    delete catalog.topics[name];
    await this.save(catalog);
  }
}
