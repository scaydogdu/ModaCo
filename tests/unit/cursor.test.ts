import { describe, expect, it } from "vitest";
import { decodeCursor, encodeCursor } from "../../src/lib/cursor.js";

const secret = "a-long-enough-test-secret";

describe("signed product cursor", () => {
  it("round-trips its query binding", () => {
    const value = { price: "1234", id: "99", direction: "asc" as const, category: "shoes" };
    expect(decodeCursor(encodeCursor(value, secret), secret)).toEqual(value);
  });

  it("rejects tampering", () => {
    const encoded = encodeCursor({ price: "1", id: "2", direction: "desc", category: null }, secret);
    expect(() => decodeCursor(`${encoded}x`, secret)).toThrow("invalid cursor signature");
  });
});
