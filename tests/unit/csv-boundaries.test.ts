import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { firstRecordBoundary, splitCsvRanges } from "../../src/ingest/csv-boundaries.js";

const directories: string[] = [];
afterEach(async () => Promise.all(directories.splice(0).map((directory) => rm(directory, { recursive: true }))));

describe("CSV byte-range splitter", () => {
  it("never splits inside a quoted newline", async () => {
    const directory = await mkdtemp(path.join(tmpdir(), "modaco-csv-"));
    directories.push(directory);
    const file = path.join(directory, "vendor.csv");
    const content = "sku,name,category_slug,base_price,stock\n1,\"shoe\nblue\",shoes,1000,2\n2,hat,hats,500,4\n";
    await writeFile(file, content);
    const header = await firstRecordBoundary(file);
    const result = await splitCsvRanges(file, header, 1, 10_000);
    expect(result.complete).toBe(true);
    expect(result.ranges).toHaveLength(2);
    expect(content.slice(result.ranges[0]!.start, result.ranges[0]!.end)).toContain("shoe\nblue");
  });
});
