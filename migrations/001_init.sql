CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE categories (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  slug text NOT NULL UNIQUE,
  name text NOT NULL,
  promotion_epoch bigint NOT NULL DEFAULT 0 CHECK (promotion_epoch >= 0)
);

CREATE TABLE products (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  sku text NOT NULL UNIQUE,
  name text NOT NULL,
  category_id bigint NOT NULL REFERENCES categories(id),
  base_price bigint NOT NULL CHECK (base_price BETWEEN 0 AND 900000000000000),
  stock integer NOT NULL DEFAULT 0 CHECK (stock >= 0),
  effective_price bigint NOT NULL CHECK (
    effective_price >= 0 AND effective_price <= base_price
  ),
  applied_promotion_id bigint,
  pricing_epoch bigint NOT NULL DEFAULT 0 CHECK (pricing_epoch >= 0),
  product_version bigint NOT NULL DEFAULT 0 CHECK (product_version >= 0),
  source_version bigint NOT NULL DEFAULT 0 CHECK (source_version >= 0),
  vendor_sequence bigint,
  vendor_updated_at timestamptz,
  vendor_blob_sha256 text CHECK (
    vendor_blob_sha256 IS NULL OR vendor_blob_sha256 ~ '^[0-9a-f]{64}$'
  ),
  vendor_row_ordinal bigint CHECK (vendor_row_ordinal IS NULL OR vendor_row_ordinal >= 0),
  source_job_id uuid,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  CHECK (
    (vendor_sequence IS NULL AND vendor_updated_at IS NULL AND
     vendor_blob_sha256 IS NULL AND vendor_row_ordinal IS NULL)
    OR
    (vendor_sequence IS NOT NULL AND vendor_updated_at IS NOT NULL AND
     vendor_blob_sha256 IS NOT NULL AND vendor_row_ordinal IS NOT NULL)
  )
);

CREATE TABLE promotions (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name text NOT NULL,
  product_id bigint REFERENCES products(id),
  category_id bigint REFERENCES categories(id),
  discount_type text NOT NULL CHECK (discount_type IN ('percentage', 'fixed')),
  value bigint NOT NULL CHECK (value > 0),
  starts_at timestamptz NOT NULL,
  ends_at timestamptz,
  status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'cancelled')),
  revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
  projection_requested_epoch bigint NOT NULL,
  projection_ready_epoch bigint,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  CHECK ((product_id IS NOT NULL)::integer + (category_id IS NOT NULL)::integer = 1),
  CHECK (ends_at IS NULL OR ends_at > starts_at),
  CHECK (projection_ready_epoch IS NULL OR projection_ready_epoch <= projection_requested_epoch),
  CHECK (
    (discount_type = 'percentage' AND value <= 10000)
    OR (discount_type = 'fixed' AND value <= 900000000000000)
  )
);

ALTER TABLE products
  ADD CONSTRAINT products_applied_promotion_fk
  FOREIGN KEY (applied_promotion_id) REFERENCES promotions(id);

ALTER TABLE promotions
  ADD CONSTRAINT no_overlapping_product_promos
  EXCLUDE USING gist (
    product_id WITH =,
    tstzrange(starts_at, ends_at, '[)') WITH &&
  ) WHERE (product_id IS NOT NULL AND status = 'active');

CREATE INDEX products_listing_idx ON products (category_id, effective_price, id);
CREATE INDEX products_global_listing_idx ON products (effective_price, id);
CREATE INDEX promotions_active_product_idx ON promotions (product_id, starts_at, ends_at)
  WHERE status = 'active' AND product_id IS NOT NULL;
CREATE INDEX promotions_active_category_idx ON promotions (category_id, starts_at, ends_at)
  WHERE status = 'active' AND category_id IS NOT NULL;

CREATE TABLE pricing_state (
  singleton_id boolean PRIMARY KEY DEFAULT true CHECK (singleton_id),
  epoch bigint NOT NULL DEFAULT 0 CHECK (epoch >= 0),
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO pricing_state (singleton_id, epoch) VALUES (true, 0);

CREATE TABLE outbox_events (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  event_type text NOT NULL,
  aggregate_type text NOT NULL,
  aggregate_id text NOT NULL,
  payload jsonb NOT NULL,
  available_at timestamptz NOT NULL DEFAULT now(),
  attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  published_at timestamptz,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX outbox_unpublished_idx ON outbox_events (available_at, id)
  WHERE published_at IS NULL;

CREATE TABLE processed_events (
  consumer_name text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE pricing_recompute_jobs (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id uuid NOT NULL UNIQUE,
  promotion_id bigint REFERENCES promotions(id),
  requested_epoch bigint NOT NULL,
  scope_type text NOT NULL CHECK (scope_type IN ('product', 'category')),
  scope_id bigint NOT NULL,
  status text NOT NULL DEFAULT 'pending' CHECK (
    status IN ('pending', 'running', 'completed', 'failed')
  ),
  lease_token uuid,
  lease_expires_at timestamptz,
  processed_rows integer NOT NULL DEFAULT 0 CHECK (processed_rows >= 0),
  last_product_id bigint NOT NULL DEFAULT 0 CHECK (last_product_id >= 0),
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz,
  CHECK (
    (status = 'running' AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
    OR (status <> 'running' AND lease_token IS NULL AND lease_expires_at IS NULL)
  )
);
CREATE INDEX pricing_jobs_pending_idx ON pricing_recompute_jobs (created_at, id)
  WHERE status = 'pending';

CREATE TABLE ingest_jobs (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  object_key text NOT NULL,
  blob_sha256 text NOT NULL CHECK (blob_sha256 ~ '^[0-9a-f]{64}$'),
  blob_size_bytes bigint NOT NULL CHECK (blob_size_bytes > 0),
  pricing_config_version text NOT NULL DEFAULT 'v1',
  vendor_sequence bigint NOT NULL,
  vendor_updated_at timestamptz NOT NULL,
  header jsonb NOT NULL,
  status text NOT NULL DEFAULT 'pending' CHECK (
    status IN ('pending', 'splitting', 'processing', 'completed', 'failed')
  ),
  next_byte_offset bigint NOT NULL CHECK (next_byte_offset >= 0),
  next_chunk_no integer NOT NULL DEFAULT 0 CHECK (next_chunk_no >= 0),
  splitting_complete boolean NOT NULL DEFAULT false,
  total_chunks integer NOT NULL DEFAULT 0 CHECK (total_chunks >= 0),
  rows_ok bigint NOT NULL DEFAULT 0 CHECK (rows_ok >= 0),
  rows_failed bigint NOT NULL DEFAULT 0 CHECK (rows_failed >= 0),
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz
);
CREATE UNIQUE INDEX ingest_jobs_active_blob_idx
  ON ingest_jobs (object_key, blob_sha256, pricing_config_version)
  WHERE status <> 'failed';

CREATE TABLE ingest_chunks (
  job_id uuid NOT NULL REFERENCES ingest_jobs(id) ON DELETE CASCADE,
  chunk_no integer NOT NULL CHECK (chunk_no >= 0),
  byte_start bigint NOT NULL CHECK (byte_start >= 0),
  byte_end bigint NOT NULL CHECK (byte_end > byte_start),
  status text NOT NULL DEFAULT 'pending' CHECK (
    status IN ('pending', 'processing', 'done', 'failed')
  ),
  attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  lease_token uuid,
  lease_expires_at timestamptz,
  rows_ok integer NOT NULL DEFAULT 0 CHECK (rows_ok >= 0),
  rows_failed integer NOT NULL DEFAULT 0 CHECK (rows_failed >= 0),
  error text,
  completed_at timestamptz,
  PRIMARY KEY (job_id, chunk_no),
  CHECK (
    (status = 'processing' AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
    OR (status <> 'processing' AND lease_token IS NULL AND lease_expires_at IS NULL)
  )
);
CREATE INDEX ingest_chunks_pending_idx ON ingest_chunks (job_id, chunk_no)
  WHERE status = 'pending';

ALTER TABLE products
  ADD CONSTRAINT products_source_job_fk
  FOREIGN KEY (source_job_id) REFERENCES ingest_jobs(id) ON DELETE SET NULL;
