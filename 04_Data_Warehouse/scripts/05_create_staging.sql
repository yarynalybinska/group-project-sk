
-- Створення проміжних таблиць для імпорту CSV

-- 1. Проміжна таблиця продажів та повернень

CREATE TEMP TABLE IF NOT EXISTS stg_sales (
    sales_line_id TEXT,
    invoice_no TEXT,
    line_no TEXT,
    customer_id TEXT,
    is_guest TEXT,
    stock_code TEXT,
    category_id TEXT,
    date_key TEXT,
    invoice_ts TEXT,
    quantity TEXT,
    unit_price TEXT,
    line_amount TEXT,
    row_class TEXT,
    is_return TEXT,
    run_id TEXT
) ON COMMIT PRESERVE ROWS;

-- 2. Проміжна таблиця виключених записів Spark

CREATE TEMP TABLE IF NOT EXISTS stg_spark_rejected (
    stock_code TEXT,
    invoice_no TEXT,
    customer_id TEXT,
    invoice_ts TEXT,
    line_no TEXT,
    quantity TEXT,
    unit_price TEXT,
    source_revenue TEXT,
    order_month TEXT,
    category_id TEXT,
    is_product TEXT,
    line_amount TEXT,
    date_key TEXT,
    invoice_prefix TEXT,
    is_guest TEXT,
    reject_type TEXT,
    reject_reason TEXT,
    row_class TEXT,
    is_return TEXT,
    run_id TEXT
) ON COMMIT PRESERVE ROWS;