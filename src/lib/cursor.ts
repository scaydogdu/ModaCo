import { createHmac, timingSafeEqual } from "node:crypto";

export interface ProductCursor {
  price: string;
  id: string;
  direction: "asc" | "desc";
  category: string | null;
}

function signature(payload: string, secret: string): Buffer {
  return createHmac("sha256", secret).update(payload).digest();
}

export function encodeCursor(cursor: ProductCursor, secret: string): string {
  const payload = Buffer.from(JSON.stringify(cursor)).toString("base64url");
  return `${payload}.${signature(payload, secret).toString("base64url")}`;
}

export function decodeCursor(value: string, secret: string): ProductCursor {
  const [payload, encodedSignature] = value.split(".");
  if (!payload || !encodedSignature) throw new Error("invalid cursor");
  const expected = signature(payload, secret);
  const actual = Buffer.from(encodedSignature, "base64url");
  if (actual.length !== expected.length || !timingSafeEqual(actual, expected)) {
    throw new Error("invalid cursor signature");
  }
  const decoded = JSON.parse(Buffer.from(payload, "base64url").toString("utf8")) as ProductCursor;
  if (!decoded.id || !decoded.price || !["asc", "desc"].includes(decoded.direction)) {
    throw new Error("invalid cursor payload");
  }
  return decoded;
}
