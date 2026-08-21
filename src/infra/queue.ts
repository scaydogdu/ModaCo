import { Queue } from "bullmq";
import { config } from "../config.js";

export const QUEUE_NAME = "modaco-background";

function connection() {
  const value = new URL(config.REDIS_URL);
  return {
    host: value.hostname,
    port: Number(value.port || 6379),
    ...(value.username ? { username: value.username } : {}),
    ...(value.password ? { password: value.password } : {})
  };
}

export const queueConnection = connection();
export const backgroundQueue = new Queue(QUEUE_NAME, { connection: queueConnection });
