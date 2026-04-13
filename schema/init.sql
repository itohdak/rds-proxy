CREATE TABLE IF NOT EXISTS lab_tenants (
	id BIGINT PRIMARY KEY,
	name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lab_customers (
	id BIGSERIAL PRIMARY KEY,
	tenant_id BIGINT NOT NULL REFERENCES lab_tenants(id),
	external_ref TEXT NOT NULL,
	tier SMALLINT NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	UNIQUE (tenant_id, external_ref)
);

CREATE TABLE IF NOT EXISTS lab_orders (
	id BIGSERIAL PRIMARY KEY,
	tenant_id BIGINT NOT NULL REFERENCES lab_tenants(id),
	customer_id BIGINT NOT NULL REFERENCES lab_customers(id),
	status SMALLINT NOT NULL,
	created_at TIMESTAMPTZ NOT NULL,
	order_total_cents BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS lab_order_items (
	id BIGSERIAL PRIMARY KEY,
	order_id BIGINT NOT NULL REFERENCES lab_orders(id) ON DELETE CASCADE,
	tenant_id BIGINT NOT NULL REFERENCES lab_tenants(id),
	sku TEXT NOT NULL,
	qty INTEGER NOT NULL,
	unit_price_cents INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_lab_customers_tenant_tier_id
	ON lab_customers (tenant_id, tier, id);

CREATE INDEX IF NOT EXISTS idx_lab_orders_tenant_customer_created
	ON lab_orders (tenant_id, customer_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_lab_order_items_tenant_order
	ON lab_order_items (tenant_id, order_id);
