import { describe, expect, it } from "vitest";
import { resolvePrice } from "../../src/domain/resolve.js";
import type { PromotionRule } from "../../src/domain/types.js";

const now = new Date("2026-08-21T10:00:00Z");

function rule(overrides: Partial<PromotionRule> & Pick<PromotionRule, "id">): PromotionRule {
  const { id, ...rest } = overrides;
  return {
    id,
    productId: null,
    categoryId: "7",
    discountType: "percentage",
    value: 1_000n,
    startsAt: new Date("2026-08-20T00:00:00Z"),
    endsAt: null,
    createdAt: new Date("2026-08-20T00:00:00Z"),
    ...rest
  };
}

describe("resolvePrice", () => {
  it("prefers product scope over a larger category saving", () => {
    const result = resolvePrice({ id: "42", categoryId: "7", basePrice: 10_000n }, [
      rule({ id: "1", value: 5_000n }),
      rule({ id: "2", productId: "42", categoryId: null, value: 1_000n })
    ], now);
    expect(result).toEqual({ effectivePrice: 9_000n, promotionId: "2" });
  });

  it("breaks same-scope ties by saving, creation time, then id", () => {
    const result = resolvePrice({ id: "42", categoryId: "7", basePrice: 10_000n }, [
      rule({ id: "8", value: 1_000n }),
      rule({ id: "9", value: 2_000n, createdAt: new Date("2026-08-19T00:00:00Z") }),
      rule({ id: "10", value: 2_000n, createdAt: new Date("2026-08-19T00:00:00Z") })
    ], now);
    expect(result.promotionId).toBe("10");
    expect(result.effectivePrice).toBe(8_000n);
  });

  it("uses half-open validity windows", () => {
    const result = resolvePrice({ categoryId: "7", basePrice: 1_000n }, [
      rule({ id: "1", endsAt: now })
    ], now);
    expect(result).toEqual({ effectivePrice: 1_000n, promotionId: null });
  });
});
