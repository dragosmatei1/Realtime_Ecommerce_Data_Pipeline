CREATE TABLE IF NOT EXISTS ecommerce_analytics.orders_analytics (
    order_id UUID,
    user_id UInt32,
    product_id UInt32,
    category LowCardinality(String),
    amount Decimal(10, 2),
    tax_amount Decimal(10, 2),
    total_amount Decimal(10, 2),
    country LowCardinality(String),
    order_timestamp DateTime64(3, 'UTC'),
    order_date Date MATERIALIZED toDate(order_timestamp)
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(order_timestamp)
ORDER BY (country, order_date, order_id);