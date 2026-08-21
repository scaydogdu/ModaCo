import { pool } from "../infra/db.js";

const total = Number(process.env.SEED_PRODUCTS ?? 100_000);
const accessories = Math.min(total, Number(process.env.SEED_ACCESSORIES ?? 50_000));
if (!Number.isInteger(total) || total < 1 || !Number.isInteger(accessories) || accessories < 0) {
  throw new Error("SEED_PRODUCTS and SEED_ACCESSORIES must be non-negative integers");
}

async function main(): Promise<void> {
  await pool.query(
    `INSERT INTO categories (slug, name) VALUES
       ('accessories', 'Accessories'), ('apparel', 'Apparel'), ('footwear', 'Footwear')
     ON CONFLICT (slug) DO NOTHING`
  );
  const result = await pool.query<{ count: string }>(
    `WITH source AS (
       SELECT n,
              CASE WHEN n <= $2 THEN 'accessories'
                   WHEN n % 2 = 0 THEN 'apparel' ELSE 'footwear' END AS slug
         FROM generate_series(1, $1::integer) AS n
     ), inserted AS (
       INSERT INTO products
         (sku, name, category_id, base_price, stock, effective_price,
          pricing_epoch, product_version, source_version)
       SELECT 'SKU-' || lpad(source.n::text, 8, '0'), 'Product ' || source.n,
              c.id, 1000 + (source.n % 100000), source.n % 250,
              1000 + (source.n % 100000), 0, 1, 1
         FROM source JOIN categories c USING (slug)
       ON CONFLICT (sku) DO NOTHING
       RETURNING 1
     ) SELECT count(*)::text AS count FROM inserted`,
    [total, accessories]
  );
  console.log(JSON.stringify({ requested: total, inserted: result.rows[0]!.count, accessories }));
  await pool.end();
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
