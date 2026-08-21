import { mkdir } from "node:fs/promises";
import { createWriteStream } from "node:fs";
import path from "node:path";
import { once } from "node:events";

const rows = Number(process.env.VENDOR_ROWS ?? process.argv[2] ?? 500_000);
const output = path.resolve(process.env.VENDOR_OUTPUT ?? process.argv[3] ?? "storage/uploads/vendor-500k.csv");
if (!Number.isInteger(rows) || rows < 1) throw new Error("row count must be a positive integer");

async function main(): Promise<void> {
  await mkdir(path.dirname(output), { recursive: true });
  const stream = createWriteStream(output);
  stream.write("sku,name,category_slug,base_price,stock\n");
  for (let index = 1; index <= rows; index += 1) {
    const category = index <= Math.min(50_000, rows) ? "accessories" : index % 2 ? "apparel" : "footwear";
    const name = index === 17 ? '"Quoted shoe\nlimited edition"' : `Vendor Product ${index}`;
    if (!stream.write(`VENDOR-${String(index).padStart(8, "0")},${name},${category},${1000 + index % 100_000},${index % 250}\n`)) {
      await once(stream, "drain");
    }
  }
  stream.end();
  await once(stream, "finish");
  console.log(JSON.stringify({ output, rows }));
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
