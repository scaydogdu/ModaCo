import { describe, expect, it } from "vitest";
import { fixedPrice, percentagePrice } from "../../src/domain/money.js";

describe("minor-unit money", () => {
  it("rounds percentage prices half-up without floating point", () => {
    expect(percentagePrice(999n, 1_500n)).toBe(849n);
    expect(percentagePrice(1n, 5_000n)).toBe(1n);
  });

  it("floors fixed discounts at zero", () => {
    expect(fixedPrice(500n, 700n)).toBe(0n);
  });
});
