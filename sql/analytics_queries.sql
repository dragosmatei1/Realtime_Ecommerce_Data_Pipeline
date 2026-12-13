-- 1. Venituri zilnice pe tara si cresterea procentuala fata de ziua anterioara (PostgreSQL)
WITH daily_sales AS (
    SELECT
        DATE(order_timestamp) AS sales_date,
        country,
        COUNT(order_id) AS total_orders,
        SUM(total_amount) AS daily_revenue
    FROM fact_orders
    GROUP BY DATE(order_timestamp), country
)
SELECT
    sales_date,
    country,
    total_orders,
    daily_revenue,
    LAG(daily_revenue) OVER (PARTITION BY country ORDER BY sales_date) AS prev_day_revenue,
    ROUND(
        ((daily_revenue - LAG(daily_revenue) OVER (PARTITION BY country ORDER BY sales_date))
        / NULLIF(LAG(daily_revenue) OVER (PARTITION BY country ORDER BY sales_date), 0)) * 100,
        2
    ) AS pct_growth
FROM daily_sales
ORDER BY country, sales_date DESC;

-- 2. Top 3 cei mai valorosi clienti din fiecare segment
WITH user_totals AS (
    SELECT
        u.user_id,
        u.username,
        u.segment,
        SUM(f.total_amount) AS lifetime_value,
        RANK() OVER (PARTITION BY u.segment ORDER BY SUM(f.total_amount) DESC) AS rank_in_segment
    FROM fact_orders f
    JOIN dim_users u ON f.user_id = u.user_id
    GROUP BY u.user_id, u.username, u.segment
)
SELECT * FROM user_totals WHERE rank_in_segment <= 3;