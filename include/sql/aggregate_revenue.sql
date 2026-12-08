CREATE TABLE IF NOT EXISTS {target_schema}_daily_revenue (
     order_date TEXT PRIMARY KEY,
     total_net_revenue REAL NOT NULL,
     order_count INTEGER NOT NULL
);

INSERT OR REPLACE INTO {target_schema}_daily_revenue (
    order_date,
    total_net_revenue,
    order_count
)
SELECT
    order_date,
    ROUND(SUM(net_amount), 2) AS total_net_revenue,
    COUNT(order_id) AS order_count
FROM {target_schema}_raw_orders
GROUP BY order_date;