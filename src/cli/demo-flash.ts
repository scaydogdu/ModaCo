import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";

const baseUrl = process.env.API_URL ?? "http://localhost:3000";

async function main(): Promise<void> {
  const categories = await fetch(`${baseUrl}/products?category=accessories&limit=1`);
  if (!categories.ok) throw new Error("API is not ready");
  const categoryId = process.env.ACCESSORIES_CATEGORY_ID ?? "1";
  const startedAt = Date.now();
  const response = await fetch(`${baseUrl}/promotions`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      name: "50% Accessories Flash Sale",
      discountType: "percentage",
      value: "5000",
      startsAt: new Date().toISOString(),
      endsAt: new Date(Date.now() + 3_600_000).toISOString(),
      categoryId
    })
  });
  if (!response.ok) throw new Error(`create promotion failed: ${response.status} ${await response.text()}`);
  let promotion = await response.json() as { id: string; projectionStatus: string; [key: string]: unknown };
  while (promotion.projectionStatus !== "ready") {
    await new Promise((resolve) => setTimeout(resolve, 250));
    promotion = await (await fetch(`${baseUrl}/promotions/${promotion.id}`)).json() as typeof promotion;
  }
  const report = { profile: "reduced-local-demo", projectionElapsedMs: Date.now() - startedAt, promotion };
  await mkdir("benchmark-results", { recursive: true });
  await writeFile(path.resolve("benchmark-results/flash-latest.json"), JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
