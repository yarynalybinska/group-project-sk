
-- Наповнення таблиць вимірів

-- 1. Наповнення виміру дат

INSERT INTO dwh.dim_date (
    date_key,
    full_date,
    year,
    quarter,
    month,
    month_name,
    day,
    day_of_week,
    day_name,
    is_weekend
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER,
    d::DATE,
    EXTRACT(YEAR FROM d)::SMALLINT,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    TO_CHAR(d, 'FMMonth'),
    EXTRACT(DAY FROM d)::SMALLINT,
    EXTRACT(ISODOW FROM d)::SMALLINT,
    TO_CHAR(d, 'FMDay'),
    EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series(
    (SELECT MIN(invoice_date)::DATE FROM oltp.invoices),
    (SELECT MAX(invoice_date)::DATE FROM oltp.invoices),
    INTERVAL '1 day'
) AS dates(d)
ON CONFLICT (date_key) DO NOTHING;


-- 2. Наповнення виміру товарів

INSERT INTO dwh.dim_product (
    stock_code,
    description,
    category_id,
    category_name,
    parent_category,
    is_product
)
SELECT
    p.stock_code,
    p.description,
    c.category_id,
    c.category_name,
    pc.category_name,
    c.is_product
FROM oltp.products p
JOIN oltp.categories c
    ON p.category_id = c.category_id
LEFT JOIN oltp.categories pc
    ON c.parent_id = pc.category_id
ON CONFLICT (stock_code) DO UPDATE
SET
    description = EXCLUDED.description,
    category_id = EXCLUDED.category_id,
    category_name = EXCLUDED.category_name,
    parent_category = EXCLUDED.parent_category,
    is_product = EXCLUDED.is_product;


-- 3. Створення окремого запису для гостей

INSERT INTO dwh.dim_customer (
    customer_id,
    country_name,
    region,
    is_guest,
    valid_from,
    valid_to,
    is_current
)
VALUES (
    NULL,
    'Unknown',
    NULL,
    TRUE,
    '-infinity'::TIMESTAMP,
    'infinity'::TIMESTAMP,
    TRUE
)
ON CONFLICT DO NOTHING;


-- 4. Початкове наповнення виміру клієнтів

INSERT INTO dwh.dim_customer (
    customer_id,
    country_name,
    region,
    is_guest,
    valid_from,
    valid_to,
    is_current
)
SELECT
    c.customer_id,
    co.country_name,
    co.region,
    FALSE,
    '-infinity'::TIMESTAMP,
    'infinity'::TIMESTAMP,
    TRUE
FROM oltp.customers c
JOIN oltp.countries co
    ON c.country_id = co.country_id
WHERE NOT EXISTS (
    SELECT 1
    FROM dwh.dim_customer dc
    WHERE dc.customer_id = c.customer_id
)
ON CONFLICT DO NOTHING;




-- 5. Перевірка кількості записів

SELECT 'dim_customer' AS table_name,
       COUNT(*) AS row_count
FROM dwh.dim_customer

UNION ALL

SELECT 'dim_product', COUNT(*)
FROM dwh.dim_product

UNION ALL

SELECT 'dim_date', COUNT(*)
FROM dwh.dim_date

UNION ALL

SELECT 'sales_fact', COUNT(*)
FROM dwh.sales_fact

UNION ALL

SELECT 'rejected_rows', COUNT(*)
FROM dwh.rejected_rows;
