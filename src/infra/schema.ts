import { bigint, pgTable, text, timestamp } from "drizzle-orm/pg-core";

export const promotionsTable = pgTable("promotions", {
  id: bigint("id", { mode: "bigint" }).primaryKey(),
  name: text("name").notNull(),
  productId: bigint("product_id", { mode: "bigint" }),
  categoryId: bigint("category_id", { mode: "bigint" }),
  discountType: text("discount_type").notNull(),
  value: bigint("value", { mode: "bigint" }).notNull(),
  startsAt: timestamp("starts_at", { withTimezone: true }).notNull(),
  endsAt: timestamp("ends_at", { withTimezone: true }),
  status: text("status").notNull(),
  revision: bigint("revision", { mode: "bigint" }).notNull(),
  requestedEpoch: bigint("projection_requested_epoch", { mode: "bigint" }).notNull(),
  readyEpoch: bigint("projection_ready_epoch", { mode: "bigint" })
});
