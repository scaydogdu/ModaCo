import { createClient, type RedisClientType } from "redis";
import { config } from "../config.js";

let client: RedisClientType | null = null;
let warned = false;

export async function redis(): Promise<RedisClientType> {
  if (!client) {
    client = createClient({
      url: config.REDIS_URL,
      socket: { connectTimeout: 500, reconnectStrategy: false }
    });
    client.on("error", (error) => {
      if (!warned) console.warn("redis cache unavailable; falling back to PostgreSQL", error.message);
      warned = true;
    });
  }
  if (!client.isOpen) await client.connect();
  return client;
}

export async function getCachedProduct<T = unknown>(id: string): Promise<T | null> {
  try {
    const value = await (await redis()).get(`product:${id}`);
    return value ? (JSON.parse(value) as T) : null;
  } catch {
    return null;
  }
}

export async function setCachedProduct(id: string, value: unknown): Promise<void> {
  try {
    await (await redis()).set(`product:${id}`, JSON.stringify(value), {
      EX: config.PRODUCT_CACHE_TTL_SECONDS
    });
  } catch {
    // Cache availability must not turn a successful database read into a 5xx.
  }
}

export async function invalidateProducts(ids: readonly string[]): Promise<void> {
  if (ids.length === 0) return;
  try {
    await (await redis()).del(ids.map((id) => `product:${id}`));
  } catch {
    // Absolute TTL bounds stale data while Redis is unavailable.
  }
}

export async function closeRedis(): Promise<void> {
  if (client?.isOpen) await client.quit().catch(() => undefined);
  client = null;
  warned = false;
}
