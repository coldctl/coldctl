-- coldctl quickstart: two years of synthetic shop data.
--
-- Runs once, when the disposable quickstart Postgres container starts with an
-- empty volume. Every name, email and address is fake. setseed() makes the data
-- the same on every machine; only the dates move, because they are relative to
-- the moment the container starts.
--
-- Shape (similar to examples/postgres-demo.sql, but larger):
--   shop.customers   20,000 rows
--   shop.orders     150,000 rows over ~2 years, more of them recent (a growing shop)
--   shop.events     300,000 rows of clickstream-style JSON over ~2 years
-- Orders older than 30 days are almost all 'completed' and no longer change.
-- Those are the rows the quickstart archives.
BEGIN;
SELECT setseed(0.42);

CREATE SCHEMA shop;

CREATE TABLE shop.customers (
    id bigint PRIMARY KEY,
    name text NOT NULL,
    email text NOT NULL UNIQUE,
    country text NOT NULL,
    created_at timestamptz NOT NULL
);

CREATE TABLE shop.orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL REFERENCES shop.customers(id),
    status text NOT NULL CHECK (status IN ('completed', 'pending', 'cancelled')),
    total numeric(12,2) NOT NULL CHECK (total >= 0),
    currency text NOT NULL,
    shipping_address text NOT NULL,
    created_at timestamptz NOT NULL,
    completed_at timestamptz
);
CREATE INDEX orders_created_at_idx ON shop.orders (created_at);
CREATE INDEX orders_customer_id_idx ON shop.orders (customer_id);

CREATE TABLE shop.events (
    id bigint PRIMARY KEY,
    customer_id bigint,
    event_type text NOT NULL,
    occurred_at timestamptz NOT NULL,
    payload jsonb NOT NULL
);
CREATE INDEX events_occurred_at_idx ON shop.events (occurred_at);

INSERT INTO shop.customers
SELECT n,
       'Demo customer ' || n,
       'customer' || n || '@example.test',
       (ARRAY['US', 'GB', 'DE', 'FR', 'NL', 'PT', 'IN', 'BR', 'CA', 'AU'])[1 + (n % 10)],
       CURRENT_TIMESTAMP - INTERVAL '3 years' + (n % 1000) * INTERVAL '1 day'
FROM generate_series(1, 20000) AS g(n);

-- age_days = 730 * (1 - sqrt(random())) spreads orders over two years with
-- density rising linearly towards today. ids follow time order.
INSERT INTO shop.orders
SELECT row_number() OVER (ORDER BY created_at),
       customer_id,
       status,
       total,
       currency,
       shipping_address,
       created_at,
       CASE WHEN status = 'completed'
            THEN LEAST(created_at + (1 + r_ship * 4) * INTERVAL '1 day', CURRENT_TIMESTAMP)
       END
FROM (
    SELECT CURRENT_TIMESTAMP - age_days * INTERVAL '1 day' AS created_at,
           customer_id,
           CASE WHEN age_days > 30 THEN CASE WHEN r_status < 0.96 THEN 'completed' ELSE 'cancelled' END
                WHEN age_days > 7 THEN CASE WHEN r_status < 0.80 THEN 'completed'
                                            WHEN r_status < 0.95 THEN 'pending' ELSE 'cancelled' END
                ELSE CASE WHEN r_status < 0.20 THEN 'completed'
                          WHEN r_status < 0.97 THEN 'pending' ELSE 'cancelled' END
           END AS status,
           total,
           currency,
           shipping_address,
           r_ship
    FROM (
        SELECT 730 * (1 - sqrt(random())) AS age_days,
               1 + floor(random() * 20000)::bigint AS customer_id,
               random() AS r_status,
               random() AS r_ship,
               round((5 + random() * 295)::numeric, 2) AS total,
               (ARRAY['USD', 'EUR', 'GBP'])[1 + floor(random() * 3)::int] AS currency,
               (100 + floor(random() * 9800)::int) || ' Example Street, Unit '
                   || (1 + floor(random() * 400)::int) || ', '
                   || (ARRAY['Austin', 'Lisbon', 'Berlin', 'Leeds', 'Utrecht', 'Pune',
                             'Curitiba', 'Toronto', 'Lyon', 'Perth'])[1 + floor(random() * 10)::int]
                   AS shipping_address
        FROM generate_series(1, 150000)
    ) raw
) shaped;

INSERT INTO shop.events
SELECT row_number() OVER (ORDER BY occurred_at),
       customer_id,
       event_type,
       occurred_at,
       jsonb_build_object(
           'synthetic', true,
           'session', md5(session_seed::text),
           'path', path,
           'user_agent', 'Mozilla/5.0 (X11; Linux x86_64) quickstart-synthetic',
           'duration_ms', duration_ms
       )
FROM (
    SELECT CURRENT_TIMESTAMP - 730 * (1 - sqrt(random())) * INTERVAL '1 day' AS occurred_at,
           CASE WHEN random() < 0.7 THEN 1 + floor(random() * 20000)::bigint END AS customer_id,
           (ARRAY['page_view', 'page_view', 'page_view', 'add_to_cart', 'checkout_started',
                  'login'])[1 + floor(random() * 6)::int] AS event_type,
           random() AS session_seed,
           (ARRAY['/', '/products', '/products/42', '/cart', '/checkout', '/account'])
               [1 + floor(random() * 6)::int] AS path,
           floor(random() * 5000)::int AS duration_ms
    FROM generate_series(1, 300000)
) raw;

COMMIT;

-- Planner statistics, so `coldctl analyze` has row estimates to work with.
ANALYZE shop.customers;
ANALYZE shop.orders;
ANALYZE shop.events;
