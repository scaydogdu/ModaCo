import { config } from "../config.js";
import { closeRedis } from "../infra/cache.js";
import { closeDatabase } from "../infra/db.js";
import { createApp } from "./app.js";

const app = createApp();
const server = app.listen(config.PORT, () => {
  console.log(`ModaCo API listening on :${config.PORT}`);
});

async function shutdown(signal: string): Promise<void> {
  console.log(`received ${signal}`);
  server.close();
  await Promise.allSettled([closeRedis(), closeDatabase()]);
  process.exit(0);
}

process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
