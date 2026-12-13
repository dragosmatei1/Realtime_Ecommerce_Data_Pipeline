-- 1. Tabela dimensionala: Utilizatori
CREATE TABLE IF NOT EXISTS dim_users (
    user_id INT PRIMARY KEY,
    username VARCHAR(100),
    country VARCHAR(2),
    segment VARCHAR(20) DEFAULT 'standard',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 2. Tabela dimensionala: Produse
CREATE TABLE IF NOT EXISTS dim_products (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(150),
    category VARCHAR(50),
    unit_price NUMERIC(10, 2)
);

-- 3. Tabela de fapte: Comenzi
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id UUID PRIMARY KEY,
    user_id INT REFERENCES dim_users(user_id),
    product_id INT REFERENCES dim_products(product_id),
    amount NUMERIC(10, 2) NOT NULL CHECK (amount > 0),
    tax_amount NUMERIC(10, 2) NOT NULL,
    total_amount NUMERIC(10, 2) NOT NULL,
    country VARCHAR(2) NOT NULL,
    order_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Indecși
CREATE INDEX IF NOT EXISTS idx_fact_orders_timestamp ON fact_orders(order_timestamp);
CREATE INDEX IF NOT EXISTS idx_fact_orders_user_id ON fact_orders(user_id);
CREATE INDEX IF NOT EXISTS idx_fact_orders_country ON fact_orders(country);

-- Populam dimensiunile cu date de referința
INSERT INTO dim_users (user_id, username, country, segment)
SELECT
    gs,
    'user_' || gs,
    (ARRAY['RO', 'DE', 'FR', 'US', 'UK'])[1 + (gs % 5)],
    CASE WHEN gs % 4 = 0 THEN 'vip' ELSE 'standard' END
FROM generate_series(1000, 1050) AS gs
ON CONFLICT (user_id) DO NOTHING;

INSERT INTO dim_products (product_id, product_name, category, unit_price)
SELECT
    gs,
    'Product_' || gs,
    (ARRAY['Electronics', 'Clothing', 'Home', 'Books'])[1 + (gs % 4)],
    round((15 + (gs * 12.5))::numeric, 2)
FROM generate_series(1, 20) AS gs
ON CONFLICT (product_id) DO NOTHING;