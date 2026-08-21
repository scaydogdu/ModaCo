import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { writeFile, mkdir } from "node:fs/promises";
import path from "node:path";
import { resolveObjectPath } from "../app/ingest.js";

const baseUrl = process.env.API_URL ?? "http://localhost:3000";
const objectKey = process.env.OBJECT_KEY ?? "vendor-500k.csv";

async function sha256(filePath: string): Promise<string> {
  const hash = createHash("sha256");
  await new Promise<void>((resolve, reject) => {
    createReadStream(filePath).on("data", (chunk) => hash.update(chunk)).on("end", resolve).on("error", reject);
  });
  return hash.digest("hex");
}

async function main(): Promise<void> {
  const startedAt = Date.now();
  const digest = await sha256(resolveObjectPath(objectKey));
  const created = await fetch(`${baseUrl}/ingest-jobs`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      objectKey,
      sha256: digest,
      vendorSequence: String(Date.now()),
      vendorUpdatedAt: new Date().toISOString(),
      pricingConfigVersion: "v1"
    })
  });
  if (!created.ok) throw new Error(`create ingest failed: ${created.status} ${await created.text()}`);
  let job = await created.json() as { id: string; status: string; [key: string]: unknown };
  while (!['completed', 'failed'].includes(job.status)) {
    await new Promise((resolve) => setTimeout(resolve, 500));
    const response = await fetch(`${baseUrl}/ingest-jobs/${job.id}`);
    job = await response.json() as typeof job;
  }
  const report = { profile: "reduced-local-demo", elapsedMs: Date.now() - startedAt, job };
  await mkdir("benchmark-results", { recursive: true });
  await writeFile(path.resolve("benchmark-results/ingest-latest.json"), JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
  if (job.status !== "completed") process.exitCode = 1;
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
