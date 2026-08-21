export const MAX_MONEY_MINOR = 900_000_000_000_000n;

export function assertMoney(value: bigint, label: string): void {
  if (value < 0n || value > MAX_MONEY_MINOR) {
    throw new RangeError(`${label} must be between 0 and ${MAX_MONEY_MINOR}`);
  }
}

export function percentagePrice(basePrice: bigint, basisPoints: bigint): bigint {
  assertMoney(basePrice, "basePrice");
  if (basisPoints <= 0n || basisPoints > 10_000n) {
    throw new RangeError("basisPoints must be between 1 and 10000");
  }
  return (basePrice * (10_000n - basisPoints) + 5_000n) / 10_000n;
}

export function fixedPrice(basePrice: bigint, discount: bigint): bigint {
  assertMoney(basePrice, "basePrice");
  if (discount <= 0n || discount > MAX_MONEY_MINOR) {
    throw new RangeError("fixed discount is outside the supported range");
  }
  return basePrice > discount ? basePrice - discount : 0n;
}
