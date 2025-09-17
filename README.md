# PostgreSQL Project: E‑commerce Marketplace (Scalable + Optimized)

**Problem to be solved**

E‑commerce marketplace platforms need to handle: high order and event (activity logs) volumes, consistency requirements for stock management, real‑time analytical reporting (daily sales, conversion, delivery SLA), and efficient historical archiving. The challenge is to ensure **transactional consistency** (reserving stock when creating orders), **high performance** in analytical queries over large volumes (billions of rows in orders/events tables), and keeping storage/backup costs under control.

**Proposed solution (overview)**

We design a PostgreSQL schema built for: 1) relational modeling of the marketplace (users, products, warehouses, stock, orders, order\_items), 2) architecture for event ingestion (event\_store) with partitioning and indexing for analytics, 3) stored procedures (PL/pgSQL) for atomic order flow and stock reservation, 4) views and materialized views for frequent reporting, 5) partitioning (range by date and hash where applicable), 6) specialized indexes (GIN for jsonb, BRIN for time series), 7) maintenance routines (rotate/archive partitions), audit triggers, 8) tuning recommendations and optimization strategies.

---

## Repository structure (suggestion)

```
postgresql-ecommerce-project/
├─ README.md
├─ docker-compose.yml
├─ sql/
│  ├─ schema.sql
│  ├─ functions.sql
│  ├─ views.sql
│  ├─ maintenance.sql
│  ├─ sample_data.sql
│  └─ indexes_and_optimizations.sql
└─ docs/
   └─ tuning.md
```

---

## Main files (summary)

> **Note:** below are the complete files as code blocks for copy/paste. They include explanatory comments.

### 1) `schema.sql` (modeling and partitioning)

```sql
-- schema.sql
-- Base schema creation
CREATE SCHEMA IF NOT EXISTS marketplace;
SET search_path = marketplace, public;

-- Users and roles
CREATE TABLE IF NOT EXISTS users (
  id BIGSERIAL PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  full_name TEXT,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT now()
);

-- Products
CREATE TABLE IF NOT EXISTS products (
  id BIGSERIAL PRIMARY KEY,
  sku TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  description TEXT,
  metadata JSONB,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT now()
);

-- Stock by warehouse (available quantity)
CREATE TABLE IF NOT EXISTS warehouses (
  id BIGSERIAL PRIMARY KEY,
  name TEXT NOT NULL,
  location TEXT
);

CREATE TABLE IF NOT EXISTS stock (
  product_id BIGINT REFERENCES products(id) ON DELETE CASCADE,
  warehouse_id BIGINT REFERENCES warehouses(id) ON DELETE CASCADE,
  available INTEGER NOT NULL DEFAULT 0,
  reserved INTEGER NOT NULL DEFAULT 0,
  last_updated TIMESTAMP WITH TIME ZONE DEFAULT now(),
  PRIMARY KEY (product_id, warehouse_id)
);

-- Orders: partitioned by range (order_date)
CREATE TABLE IF NOT EXISTS orders (
  id BIGSERIAL,
  user_id BIGINT REFERENCES users(id) ON DELETE SET NULL,
  order_date TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  status TEXT NOT NULL,
  total_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
  currency TEXT NOT NULL DEFAULT 'USD',
  shipping_address JSONB,
  metadata JSONB,
  PRIMARY KEY (id, order_date)
) PARTITION BY RANGE (order_date);

-- Example: monthly partitions (for 2024)
CREATE TABLE IF NOT EXISTS orders_2024_01 PARTITION OF orders FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
CREATE TABLE IF NOT EXISTS orders_2024_02 PARTITION OF orders FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

-- Order items
CREATE TABLE IF NOT EXISTS order_items (
  id BIGSERIAL PRIMARY KEY,
  order_id BIGINT NOT NULL,
  order_date TIMESTAMP WITH TIME ZONE NOT NULL,
  product_id BIGINT REFERENCES products(id) ON DELETE RESTRICT,
  warehouse_id BIGINT REFERENCES warehouses(id) ON DELETE SET NULL,
  quantity INTEGER NOT NULL,
  unit_price NUMERIC(12,2) NOT NULL,
  subtotal NUMERIC(12,2) NOT NULL,
  FOREIGN KEY (order_id, order_date) REFERENCES orders(id, order_date) ON DELETE CASCADE
) PARTITION BY RANGE (order_date);

-- Partitioned in sync with orders
CREATE TABLE IF NOT EXISTS order_items_2024_01 PARTITION OF order_items FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
CREATE TABLE IF NOT EXISTS order_items_2024_02 PARTITION OF order_items FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

-- Event store (activity/telemetry logs) - partitioned by RANGE + BRIN
CREATE TABLE IF NOT EXISTS event_store (
  id BIGSERIAL PRIMARY KEY,
  event_time TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  event_type TEXT NOT NULL,
  user_id BIGINT,
  payload JSONB,
  metadata JSONB
) PARTITION BY RANGE (event_time);

-- Example weekly partition for events
CREATE TABLE IF NOT EXISTS event_store_2024_wk01 PARTITION OF event_store FOR VALUES FROM ('2024-01-01') TO ('2024-01-08');

-- Simple audit table (trigger‑based)
CREATE TABLE IF NOT EXISTS audit_log (
  id BIGSERIAL PRIMARY KEY,
  table_name TEXT NOT NULL,
  operation TEXT NOT NULL,
  changed_by BIGINT,
  change_time TIMESTAMP WITH TIME ZONE DEFAULT now(),
  row_data JSONB
);
```

### 2) `functions.sql` (procedures, transactional stock reservation and order creation)

```sql
-- functions.sql
-- Function to reserve stock atomically
CREATE OR REPLACE FUNCTION marketplace.reserve_stock_for_order(
  p_items JSONB, -- array of {product_id, warehouse_id, quantity}
  p_user_id BIGINT,
  OUT p_order_id BIGINT
) RETURNS BIGINT LANGUAGE plpgsql AS $$
DECLARE
  v_total NUMERIC := 0;
  v_row JSONB;
  v_product_id BIGINT;
  v_wh_id BIGINT;
  v_qty INTEGER;
BEGIN
  INSERT INTO orders (user_id, order_date, status, total_amount)
  VALUES (p_user_id, now(), 'PENDING', 0)
  RETURNING id INTO p_order_id;

  FOR v_row IN SELECT * FROM jsonb_array_elements(p_items)
  LOOP
    v_product_id := (v_row->>'product_id')::BIGINT;
    v_wh_id := (v_row->>'warehouse_id')::BIGINT;
    v_qty := (v_row->>'quantity')::INT;

    UPDATE stock
    SET reserved = reserved + v_qty,
        available = available - v_qty,
        last_updated = now()
    WHERE product_id = v_product_id AND warehouse_id = v_wh_id AND available >= v_qty
    RETURNING available INTO STRICT v_qty;

    IF NOT FOUND THEN
      RAISE EXCEPTION 'Insufficient stock for product % in warehouse %', v_product_id, v_wh_id;
    END IF;

    INSERT INTO order_items (order_id, order_date, product_id, warehouse_id, quantity, unit_price, subtotal)
    VALUES (p_order_id, now(), v_product_id, v_wh_id, (v_row->>'quantity')::INT, (v_row->>'unit_price')::NUMERIC, ((v_row->>'quantity')::INT * (v_row->>'unit_price')::NUMERIC));

    v_total := v_total + ((v_row->>'quantity')::INT * (v_row->>'unit_price')::NUMERIC);
  END LOOP;

  UPDATE orders SET total_amount = v_total WHERE id = p_order_id;

  RETURN p_order_id;
END;
$$;
```

### 3) `views.sql` (views and materialized views for analytics)

```sql
-- views.sql
-- Simple daily sales view
CREATE OR REPLACE VIEW marketplace.v_sales_by_day AS
SELECT date_trunc('day', order_date) AS day,
       count(DISTINCT id) AS orders_count,
       sum(total_amount) AS total_revenue
FROM marketplace.orders
WHERE status IN ('COMPLETED','SHIPPED')
GROUP BY 1
ORDER BY 1 DESC;

-- Materialized view for dashboard
CREATE MATERIALIZED VIEW IF NOT EXISTS marketplace.mv_top_products AS
SELECT oi.product_id, p.name, sum(oi.quantity) AS total_qty_sold, sum(oi.subtotal) AS revenue
FROM marketplace.order_items oi
JOIN marketplace.products p ON p.id = oi.product_id
GROUP BY oi.product_id, p.name
ORDER BY total_qty_sold DESC
WITH NO DATA;
```

### 4) `indexes_and_optimizations.sql`

```sql
-- Indexes and optimizations
CREATE INDEX IF NOT EXISTS orders_status_idx ON marketplace.orders (status);
CREATE INDEX IF NOT EXISTS orders_order_date_brin ON marketplace.orders USING BRIN (order_date);
CREATE INDEX IF NOT EXISTS products_metadata_gin ON marketplace.products USING GIN (metadata jsonb_path_ops);
CREATE INDEX IF NOT EXISTS event_payload_gin ON marketplace.event_store USING GIN (payload);
CREATE INDEX IF NOT EXISTS stock_available_idx ON marketplace.stock (product_id) WHERE available > 0;
```

### 5) `maintenance.sql` (maintenance routines and audit triggers)

```sql
-- maintenance.sql
CREATE OR REPLACE FUNCTION marketplace.audit_trigger_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO marketplace.audit_log(table_name, operation, changed_by, row_data)
  VALUES (TG_TABLE_NAME, TG_OP, current_setting('app.current_user', true)::BIGINT, row_to_json(NEW));
  RETURN NEW;
END;
$$;

CREATE TRIGGER audit_products_trigger
AFTER INSERT OR UPDATE ON marketplace.products
FOR EACH ROW EXECUTE FUNCTION marketplace.audit_trigger_fn();
```

### 6) `sample_data.sql` (sample data for testing)

```sql
-- sample_data.sql
INSERT INTO marketplace.users (email, full_name) VALUES ('alice@example.com','Alice');
INSERT INTO marketplace.warehouses (name, location) VALUES ('NY-WH-01','New York');
INSERT INTO marketplace.products (sku, name, description, metadata) VALUES ('SKU-001','Bluetooth Headset','Wireless headset', jsonb_build_object('brand','Acme','color','black'));
INSERT INTO marketplace.stock (product_id, warehouse_id, available) SELECT p.id, w.id, 100 FROM marketplace.products p CROSS JOIN marketplace.warehouses w;
```

### 7) `docker-compose.yml`

```yaml
version: '3.8'
services:
  db:
    image: postgres:15
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: marketplace_db
    volumes:
      - ./pgdata:/var/lib/postgresql/data
      - ./sql:/docker-entrypoint-initdb.d
    ports:
      - "5432:5432"
    ulimits:
      nofile: 262144
```
