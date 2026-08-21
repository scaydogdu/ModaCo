import type pg from "pg";
import { resolvePrice } from "../domain/resolve.js";
import type { ProductInput, PromotionRule, ResolvedPrice } from "../domain/types.js";

interface PromotionRow {
  id: string;
  product_id: string | null;
  category_id: string | null;
  discount_type: "percentage" | "fixed";
  value: string;
  starts_at: Date;
  ends_at: Date | null;
  created_at: Date;
}

function mapRule(row: PromotionRow): PromotionRule {
  return {
    id: row.id,
    productId: row.product_id,
    categoryId: row.category_id,
    discountType: row.discount_type,
    value: BigInt(row.value),
    startsAt: row.starts_at,
    endsAt: row.ends_at,
    createdAt: row.created_at
  };
}

export async function loadApplicableRules(
  client: pg.PoolClient,
  product: ProductInput,
  now: Date
): Promise<PromotionRule[]> {
  const result = await client.query<PromotionRow>(
    `SELECT id::text, product_id::text, category_id::text, discount_type, value::text,
            starts_at, ends_at, created_at
       FROM promotions
      WHERE status = 'active'
        AND starts_at <= $1
        AND (ends_at IS NULL OR ends_at > $1)
        AND (($2::bigint IS NOT NULL AND product_id = $2::bigint) OR category_id = $3::bigint)`,
    [now, product.id ?? null, product.categoryId]
  );
  return result.rows.map(mapRule);
}

export async function loadRulesForProducts(
  client: pg.PoolClient,
  products: readonly { id?: string; categoryId: string }[],
  now: Date
): Promise<PromotionRule[]> {
  const productIds = products.flatMap((product) => product.id ? [product.id] : []);
  const categoryIds = [...new Set(products.map((product) => product.categoryId))];
  const result = await client.query<PromotionRow>(
    `SELECT id::text, product_id::text, category_id::text, discount_type, value::text,
            starts_at, ends_at, created_at
       FROM promotions
      WHERE status = 'active'
        AND starts_at <= $1
        AND (ends_at IS NULL OR ends_at > $1)
        AND (product_id = ANY($2::bigint[]) OR category_id = ANY($3::bigint[]))`,
    [now, productIds, categoryIds]
  );
  return result.rows.map(mapRule);
}

export async function resolveCurrentPrice(
  client: pg.PoolClient,
  product: ProductInput,
  now = new Date()
): Promise<ResolvedPrice> {
  return resolvePrice(product, await loadApplicableRules(client, product, now), now);
}
