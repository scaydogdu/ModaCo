import express from "express";
import { z, ZodError } from "zod";
import { createIngestJob, getIngestJob, retryIngestJob } from "../app/ingest.js";
import { createProduct, getProduct, listProducts } from "../app/products.js";
import { assignPromotion, cancelPromotion, createPromotion, getPromotion } from "../app/promotions.js";
import { pool } from "../infra/db.js";

const id = z.string().regex(/^\d+$/);
const money = z.string().regex(/^\d+$/).transform((value) => BigInt(value));

const productSchema = z.object({
  sku: z.string().min(1).max(100),
  name: z.string().min(1).max(255),
  categoryId: id,
  basePrice: money,
  stock: z.number().int().nonnegative()
});

const promotionSchema = z.object({
  name: z.string().min(1).max(255),
  discountType: z.enum(["percentage", "fixed"]),
  value: money,
  startsAt: z.iso.datetime().transform((value) => new Date(value)),
  endsAt: z.iso.datetime().nullable().optional().transform((value) => value ? new Date(value) : null),
  productId: id.optional(),
  categoryId: id.optional()
}).refine((value) => Boolean(value.productId) !== Boolean(value.categoryId), {
  message: "exactly one productId or categoryId is required"
});

const assignmentSchema = z.object({
  productId: id.optional(),
  categoryId: id.optional()
}).refine((value) => Boolean(value.productId) !== Boolean(value.categoryId), {
  message: "exactly one productId or categoryId is required"
});

const ingestSchema = z.object({
  objectKey: z.string().min(1),
  sha256: z.string().regex(/^[0-9a-f]{64}$/),
  vendorSequence: money,
  vendorUpdatedAt: z.iso.datetime().transform((value) => new Date(value)),
  pricingConfigVersion: z.string().min(1).optional()
});

export function createApp() {
  const app = express();
  app.disable("x-powered-by");
  app.set("json replacer", (_key: string, value: unknown) =>
    typeof value === "bigint" ? value.toString() : value
  );
  app.use(express.json({ limit: "1mb" }));

  app.get("/health", async (_request, response) => {
    await pool.query("SELECT 1");
    response.json({ status: "ok" });
  });

  app.get("/products", async (request, response) => {
    const query = z.object({
      category: z.string().min(1).optional(),
      sort: z.enum(["effective_price:asc", "effective_price:desc"]).default("effective_price:asc"),
      cursor: z.string().optional(),
      limit: z.coerce.number().int().min(1).max(100).default(25)
    }).parse(request.query);
    response.json(await listProducts({
      ...(query.category ? { category: query.category } : {}),
      ...(query.cursor ? { cursor: query.cursor } : {}),
      direction: query.sort.endsWith(":desc") ? "desc" : "asc",
      limit: query.limit
    }));
  });

  app.get("/products/:id", async (request, response) => {
    response.json(await getProduct(id.parse(request.params.id)));
  });

  app.post("/products", async (request, response) => {
    response.status(201).json(await createProduct(productSchema.parse(request.body)));
  });

  app.post("/promotions", async (request, response) => {
    response.status(202).json(await createPromotion(promotionSchema.parse(request.body)));
  });

  app.get("/promotions/:id", async (request, response) => {
    response.json(await getPromotion(id.parse(request.params.id)));
  });

  app.put("/promotions/:id/assignment", async (request, response) => {
    response.json(await assignPromotion(id.parse(request.params.id), assignmentSchema.parse(request.body)));
  });

  app.post("/promotions/:id/cancel", async (request, response) => {
    response.status(202).json(await cancelPromotion(id.parse(request.params.id)));
  });

  app.post("/ingest-jobs", async (request, response) => {
    response.status(202).json(await createIngestJob(ingestSchema.parse(request.body)));
  });

  app.get("/ingest-jobs/:id", async (request, response) => {
    response.json(await getIngestJob(z.string().uuid().parse(request.params.id)));
  });

  app.post("/ingest-jobs/:id/retry", async (request, response) => {
    response.status(202).json(await retryIngestJob(z.string().uuid().parse(request.params.id)));
  });

  app.use((error: unknown, _request: express.Request, response: express.Response, _next: express.NextFunction) => {
    if (error instanceof ZodError) {
      response.status(422).json({ error: "validation_error", details: error.issues });
      return;
    }
    const value = error as { message?: string; status?: number; code?: string };
    const status = value.status ?? (value.code === "23P01" || value.code === "23505" ? 409 : 500);
    if (status >= 500) console.error(error);
    response.status(status).json({
      error: status >= 500 ? "internal_server_error" : (value.message ?? "request_failed")
    });
  });

  return app;
}
