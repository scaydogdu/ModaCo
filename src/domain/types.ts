export type DiscountType = "percentage" | "fixed";

export interface ProductInput {
  id?: string;
  categoryId: string;
  basePrice: bigint;
}

export interface PromotionRule {
  id: string;
  productId: string | null;
  categoryId: string | null;
  discountType: DiscountType;
  value: bigint;
  startsAt: Date;
  endsAt: Date | null;
  createdAt: Date;
}

export interface ResolvedPrice {
  effectivePrice: bigint;
  promotionId: string | null;
}
