import { Worker } from "bullmq";
import { config } from "../config.js";
import { closeRedis } from "../infra/cache.js";
import { closeDatabase } from "../infra/db.js";
import { backgroundQueue, QUEUE_NAME, queueConnection } from "../infra/queue.js";
import { processPromotionBoundary } from "./boundary.js";
import { processIngestChunk, splitIngestJob } from "./ingest.js";
import { runOutboxRelay } from "./outbox.js";
import { recomputeProjection } from "./recompute.js";
import { markEventProcessed, wasEventProcessed } from "./processed-events.js";

const abortController = new AbortController();
const relay = runOutboxRelay(abortController.signal);
const worker = new Worker(QUEUE_NAME, async (job) => {
  const eventId = String(job.data.eventId);
  const consumerName = job.name === "pricing.recompute"
    ? "pricing-worker"
    : job.name === "promotion.boundary"
      ? "promotion-boundary-worker"
      : "ingest-worker";
  if (await wasEventProcessed(consumerName, eventId)) return;
  switch (job.name) {
    case "ingest.split":
      await splitIngestJob(String(job.data.jobId), eventId);
      break;
    case "ingest.chunk":
      await processIngestChunk(String(job.data.jobId), Number(job.data.chunkNo), eventId);
      break;
    case "pricing.recompute":
      await recomputeProjection(String(job.data.jobId));
      break;
    case "promotion.boundary":
      await processPromotionBoundary(String(job.data.promotionId), Number(job.data.expectedRevision), eventId);
      break;
    default:
      throw new Error(`unknown job ${job.name}`);
  }
  await markEventProcessed(consumerName, eventId);
}, { connection: queueConnection, concurrency: config.WORKER_CONCURRENCY });

worker.on("failed", (job, error) => console.error("worker failed", job?.name, job?.id, error));
console.log(`ModaCo worker listening on ${QUEUE_NAME}`);

async function shutdown(): Promise<void> {
  abortController.abort();
  await relay;
  await worker.close();
  await backgroundQueue.close();
  await closeRedis();
  await closeDatabase();
}

process.on("SIGINT", () => void shutdown().then(() => process.exit(0)));
process.on("SIGTERM", () => void shutdown().then(() => process.exit(0)));
