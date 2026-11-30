"""initial oltp schema

Revision ID: 0001
Revises:
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

TABLES_WITH_UPDATED_AT = (
    "customers",
    "addresses",
    "products",
    "inventory",
    "carts",
    "orders",
    "order_items",
    "payments",
)

UPGRADE = """
CREATE SCHEMA IF NOT EXISTS serving;

CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
  NEW.updated_at = now();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE customers (
  customer_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  email text NOT NULL,
  full_name text NOT NULL,
  phone text,
  country_code char(2) NOT NULL,
  currency char(3) NOT NULL,
  loyalty_tier text NOT NULL DEFAULT 'bronze' CHECK (loyalty_tier IN ('bronze', 'silver', 'gold', 'platinum')),
  marketing_opt_in boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX ux_customers_email ON customers (lower(email));

CREATE TABLE addresses (
  address_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  customer_id uuid NOT NULL REFERENCES customers ON DELETE CASCADE,
  line1 text NOT NULL,
  city text NOT NULL,
  postal_code text,
  country_code char(2) NOT NULL,
  is_default boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_addresses_customer ON addresses (customer_id);
CREATE UNIQUE INDEX ux_addresses_one_default ON addresses (customer_id) WHERE is_default;

CREATE TABLE categories (
  category_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name text NOT NULL UNIQUE,
  parent_id integer REFERENCES categories
);

CREATE TABLE products (
  product_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  sku text NOT NULL UNIQUE,
  name text NOT NULL,
  description text,
  category_id integer NOT NULL REFERENCES categories,
  price_usd numeric(12, 2) NOT NULL CHECK (price_usd > 0),
  is_active boolean NOT NULL DEFAULT true,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_products_category_active ON products (category_id) INCLUDE (name, price_usd) WHERE is_active;

CREATE TABLE inventory (
  product_id uuid PRIMARY KEY REFERENCES products ON DELETE CASCADE,
  quantity integer NOT NULL CHECK (quantity >= 0),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE carts (
  cart_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  session_id text NOT NULL,
  customer_id uuid REFERENCES customers,
  status text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'converted', 'abandoned')),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_carts_open_session ON carts (session_id) WHERE status = 'open';

CREATE TABLE cart_items (
  cart_id uuid NOT NULL REFERENCES carts ON DELETE CASCADE,
  product_id uuid NOT NULL REFERENCES products,
  quantity integer NOT NULL CHECK (quantity > 0),
  added_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (cart_id, product_id)
);

CREATE TABLE orders (
  order_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  customer_id uuid NOT NULL REFERENCES customers,
  cart_id uuid REFERENCES carts,
  status text NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'paid', 'shipped', 'delivered', 'cancelled')),
  currency char(3) NOT NULL,
  subtotal numeric(14, 2) NOT NULL CHECK (subtotal >= 0),
  shipping_fee numeric(14, 2) NOT NULL DEFAULT 0 CHECK (shipping_fee >= 0),
  total_amount numeric(14, 2) NOT NULL,
  shipping_address_id bigint REFERENCES addresses,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT ck_orders_total CHECK (total_amount = subtotal + shipping_fee)
);
CREATE INDEX ix_orders_customer_created ON orders (customer_id, created_at DESC);
CREATE INDEX ix_orders_in_flight ON orders (status, created_at) WHERE status IN ('pending', 'paid', 'shipped');

CREATE TABLE order_items (
  order_item_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders ON DELETE CASCADE,
  product_id uuid NOT NULL REFERENCES products,
  quantity integer NOT NULL CHECK (quantity > 0),
  unit_price numeric(12, 2) NOT NULL CHECK (unit_price >= 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (order_id, product_id)
);
CREATE INDEX ix_order_items_product ON order_items (product_id);

CREATE TABLE payments (
  payment_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id uuid NOT NULL REFERENCES orders,
  method text NOT NULL CHECK (method IN ('card', 'wallet', 'cod', 'bank_transfer')),
  status text NOT NULL CHECK (status IN ('authorized', 'captured', 'failed', 'refunded')),
  amount numeric(14, 2) NOT NULL CHECK (amount >= 0),
  currency char(3) NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_payments_order ON payments (order_id);

CREATE TABLE outbox (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  aggregatetype text NOT NULL,
  aggregateid text NOT NULL,
  type text NOT NULL,
  payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_outbox_created ON outbox (created_at);

ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE products REPLICA IDENTITY FULL;

CREATE TABLE serving.kpi_1m (
  window_start timestamptz PRIMARY KEY,
  window_end timestamptz NOT NULL,
  active_sessions bigint NOT NULL,
  add_to_cart bigint NOT NULL,
  purchases bigint NOT NULL,
  revenue numeric(14, 2) NOT NULL
);

CREATE TABLE serving.customer_segments (
  customer_id uuid PRIMARY KEY,
  segment text NOT NULL,
  recency_days integer NOT NULL,
  frequency integer NOT NULL,
  monetary_usd numeric(14, 2) NOT NULL,
  recommended_product_ids text[] NOT NULL DEFAULT '{}',
  refreshed_at timestamptz NOT NULL
);
"""

DOWNGRADE = """
DROP TABLE IF EXISTS serving.customer_segments, serving.kpi_1m;
DROP TABLE IF EXISTS outbox, payments, order_items, orders, cart_items, carts,
  inventory, products, categories, addresses, customers;
DROP FUNCTION IF EXISTS set_updated_at();
"""


def upgrade() -> None:
    op.execute(UPGRADE)
    for table in TABLES_WITH_UPDATED_AT:
        op.execute(
            f"CREATE TRIGGER trg_{table}_updated_at BEFORE UPDATE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION set_updated_at()"
        )


def downgrade() -> None:
    op.execute(DOWNGRADE)
