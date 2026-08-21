import { open } from "node:fs/promises";

export interface ByteRange {
  start: number;
  end: number;
}

export interface SplitResult {
  ranges: ByteRange[];
  nextOffset: number;
  complete: boolean;
}

export async function firstRecordBoundary(filePath: string, maxBytes = 64 * 1024): Promise<number> {
  const file = await open(filePath, "r");
  try {
    const buffer = Buffer.allocUnsafe(Math.min(64 * 1024, maxBytes));
    let position = 0;
    let inQuotes = false;
    while (true) {
      const remaining = maxBytes - position;
      if (remaining <= 0) throw new Error(`CSV header exceeds ${maxBytes} bytes`);
      const { bytesRead } = await file.read(buffer, 0, Math.min(buffer.length, remaining), position);
      if (bytesRead === 0) throw new Error("CSV has no complete header row");
      for (let index = 0; index < bytesRead; index += 1) {
        const byte = buffer[index]!;
        if (byte === 34) {
          if (inQuotes && buffer[index + 1] === 34) index += 1;
          else inQuotes = !inQuotes;
        } else if (byte === 10 && !inQuotes) {
          return position + index + 1;
        }
      }
      position += bytesRead;
      if (position >= maxBytes) throw new Error(`CSV header exceeds ${maxBytes} bytes`);
    }
  } finally {
    await file.close();
  }
}

export async function splitCsvRanges(
  filePath: string,
  startOffset: number,
  rowsPerChunk: number,
  budgetMs: number
): Promise<SplitResult> {
  const file = await open(filePath, "r");
  const stat = await file.stat();
  const started = Date.now();
  const ranges: ByteRange[] = [];
  const buffer = Buffer.allocUnsafe(1024 * 1024);
  let position = startOffset;
  let chunkStart = startOffset;
  let rowCount = 0;
  let inQuotes = false;
  let complete = false;

  try {
    while (position < stat.size) {
      const { bytesRead } = await file.read(buffer, 0, buffer.length, position);
      if (bytesRead === 0) {
        complete = true;
        break;
      }
      for (let index = 0; index < bytesRead; index += 1) {
        const byte = buffer[index]!;
        if (byte === 34) {
          const next = index + 1 < bytesRead ? buffer[index + 1] : undefined;
          if (inQuotes && next === 34) index += 1;
          else inQuotes = !inQuotes;
          continue;
        }
        if (byte !== 10 || inQuotes) continue;

        rowCount += 1;
        const boundary = position + index + 1;
        const budgetReached = Date.now() - started >= budgetMs;
        if (rowCount >= rowsPerChunk || budgetReached) {
          ranges.push({ start: chunkStart, end: boundary });
          chunkStart = boundary;
          rowCount = 0;
        }
        if (budgetReached) {
          return { ranges, nextOffset: chunkStart, complete: chunkStart >= stat.size };
        }
      }
      position += bytesRead;
    }

    if (chunkStart < stat.size) ranges.push({ start: chunkStart, end: stat.size });
    complete = true;
    return { ranges, nextOffset: stat.size, complete };
  } finally {
    await file.close();
  }
}
