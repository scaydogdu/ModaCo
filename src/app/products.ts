import { config } from "../config.js";
import { decodeCursor, encodeCursor } from "../lib/cursor.js";
import { jsonSafe } from "../lib/json.js";
import { getCachedProduct, invalidateProducts, setCachedProduct } from "../infra/cache.js";
import { pool, withTransaction } from "../infra/db.js";
import { resolveCurrentPrice } from "./pricing.js";

interface ProductRow {
  id: string;
  sku: string;
  name: string;
  category_id: string;
  category_slug?: string;
  base_price: string;
  stock: number;
  effective_price: string;
  applied_promotion_id: string | null;
  pricing_epoch: string;
  product_version: string;
}

function response(row: ProductRow, live?: { effectivePrice: bigint; promotionId: string | null }) {
  return jsonSafe({
    id: row.id,
    sku: row.sku,
    name: row.name,
    categoryId: row.category_id,
    ...(row.category_slug ? { category: row.category_slug } : {}),
    basePrice: row.base_price,
    stock: row.stock,
    effectivePrice: live?.effectivePrice ?? row.effective_price,
    appliedPromotionId: live?.promotionId ?? row.applied_promotion_id,
    projectionEpoch: row.pricing_epoch,
    productVersion: row.product_version
  });
}

export interface CreateProductInput {
  sku: string;
  name: string;
  categoryId: string;
  basePrice: bigint;
  stock: number;
}

export async function createProduct(input: CreateProductInput) {
  const created = await withTransaction(async (client) => {
    const category = await client.query<{ id: string }>(
      "SELECT id::text FROM categories WHERE id = $1 FOR UPDATE",
      [input.categoryId]
    );
    if (!category.rowCount) throw Object.assign(new Error("category not found"), { status: 404 });
    const epoch = await client.query<{ epoch: string }>("SELECT epoch::text FROM pricing_state WHERE singleton_id");
    const live = await resolveCurrentPrice(client, {
      categoryId: input.categoryId,
      basePrice: input.basePrice
    });
    const result = await client.query<ProductRow>(
      `INSERT INTO products
        (sku, name, category_id, base_price, stock, effective_price,
         applied_promotion_id, pricing_epoch, product_version, source_version)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, 1)
       RETURNING id::text, sku, name, category_id::text, base_price::text, stock,
                 effective_price::text, applied_promotion_id::text, pricing_epoch::text,
                 product_version::text`,
      [input.sku, input.name, input.categoryId, input.basePrice.toString(), input.stock,
        live.effectivePrice.toString(), live.promotionId, epoch.rows[0]?.epoch ?? "0"]
    );
    return result.rows[0]!;
  });
  await invalidateProducts([created.id]);
  return response(created);
}

export async function getProduct(id: string) {
  const cached = await getCachedProduct(id);
  if (cached) return { source: "cache", product: cached };
  const client = await pool.connect();
  try {
    const result = await client.query<ProductRow>(
      `SELECT id::text, sku, name, category_id::text, base_price::text, stock,
              effective_price::text, applied_promotion_id::text, pricing_epoch::text,
              product_version::text
         FROM products WHERE id = $1`,
      [id]
    );
    const row = result.rows[0];
    if (!row) throw Object.assign(new Error("product not found"), { status: 404 });
    const live = await resolveCurrentPrice(client, {
      id: row.id,
      categoryId: row.category_id,
      basePrice: BigInt(row.base_price)
    });
    const product = response(row, live);
    await setCachedProduct(id, product);
    return { source: "database", product };
  } finally {
    client.release();
  }
}

export interface ListProductsInput {
  category?: string;
  direction: "asc" | "desc";
  cursor?: string;
  limit: number;
}

export async function listProducts(input: ListProductsInput) {
  let cursor = null;
  try {
    cursor = input.cursor ? decodeCursor(input.cursor, config.CURSOR_SECRET) : null;
  } catch {
    throw Object.assign(new Error("invalid cursor"), { status: 422 });
  }
  if (cursor && (cursor.direction !== input.direction || cursor.category !== (input.category ?? null))) {
    throw Object.assign(new Error("cursor does not match query"), { status: 422 });
  }
  const operator = input.direction === "asc" ? ">" : "<";
  const order = input.direction === "asc" ? "ASC" : "DESC";
  const values: unknown[] = [];
  const clauses: string[] = [];
  if (input.category) {
    values.push(input.category);
    clauses.push(`c.slug = $${values.length}`);
  }
  if (cursor) {
    values.push(cursor.price, cursor.id);
    clauses.push(`(p.effective_price, p.id) ${operator} ($${values.length - 1}::bigint, $${values.length}::bigint)`);
  }
  values.push(input.limit + 1);
  const where = clauses.length ? `WHERE ${clauses.join(" AND ")}` : "";
  const result = await pool.query<ProductRow>(
    `SELECT p.id::text, p.sku, p.name, p.category_id::text, c.slug AS category_slug,
            p.base_price::text, p.stock, p.effective_price::text,
            p.applied_promotion_id::text, p.pricing_epoch::text, p.product_version::text
       FROM products p JOIN categories c ON c.id = p.category_id
       ${where}
      ORDER BY p.effective_price ${order}, p.id ${order}
      LIMIT $${values.length}`,
    values
  );
  const hasMore = result.rows.length > input.limit;
  const rows = result.rows.slice(0, input.limit);
  const last = rows.at(-1);
  return {
    data: rows.map((row) => response(row)),
    nextCursor: hasMore && last
      ? encodeCursor({
          price: last.effective_price,
          id: last.id,
          direction: input.direction,
          category: input.category ?? null
        }, config.CURSOR_SECRET)
      : null
  };
}
