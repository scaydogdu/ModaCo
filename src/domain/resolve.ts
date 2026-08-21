import { fixedPrice, percentagePrice } from "./money.js";
import type { ProductInput, PromotionRule, ResolvedPrice } from "./types.js";

function isApplicable(product: ProductInput, rule: PromotionRule, now: Date): boolean {
  const inWindow = rule.startsAt <= now && (rule.endsAt === null || now < rule.endsAt);
  const targetsProduct = product.id !== undefined && rule.productId === product.id;
  const targetsCategory = rule.categoryId === product.categoryId;
  return inWindow && (targetsProduct || targetsCategory);
}

function priceFor(basePrice: bigint, rule: PromotionRule): bigint {
  return rule.discountType === "percentage"
    ? percentagePrice(basePrice, rule.value)
    : fixedPrice(basePrice, rule.value);
}

export function resolvePrice(
  product: ProductInput,
  rules: readonly PromotionRule[],
  now: Date
): ResolvedPrice {
  const candidates = rules
    .filter((rule) => isApplicable(product, rule, now))
    .map((rule) => ({
      rule,
      price: priceFor(product.basePrice, rule),
      specificity: rule.productId === product.id ? 1 : 0
    }))
    .sort((a, b) => {
      if (a.specificity !== b.specificity) return b.specificity - a.specificity;
      if (a.price !== b.price) return a.price < b.price ? -1 : 1;
      const created = b.rule.createdAt.getTime() - a.rule.createdAt.getTime();
      if (created !== 0) return created;
      const aId = BigInt(a.rule.id);
      const bId = BigInt(b.rule.id);
      return aId === bId ? 0 : aId < bId ? 1 : -1;
    });

  const winner = candidates[0];
  return winner
    ? { effectivePrice: winner.price, promotionId: winner.rule.id }
    : { effectivePrice: product.basePrice, promotionId: null };
}
