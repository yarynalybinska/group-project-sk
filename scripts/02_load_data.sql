-- Учасник 1. Крок 2. Завантаження даних і нормалізація.
-- Запускати з теки 01_PostgreSQL_SQL (run_all.cmd робить це сам): шляхи відносні.
\set ON_ERROR_STOP on
SET client_min_messages = warning;

TRUNCATE oltp.invoice_lines, oltp.invoices, oltp.products, oltp.customers,
         oltp.category_rules, oltp.categories, oltp.countries, oltp.raw_transactions RESTART IDENTITY;

\echo ===== 2.1. Вихідні файли -> raw_transactions =====
\copy oltp.raw_transactions (invoice, stock_code, description, quantity, invoice_date, price, customer_id, country) FROM 'data/online_retail_II_2009_2010.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')
UPDATE oltp.raw_transactions SET source_file = '2009_2010' WHERE source_file IS NULL;
\copy oltp.raw_transactions (invoice, stock_code, description, quantity, invoice_date, price, customer_id, country) FROM 'data/online_retail_II_2010_2011.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')
UPDATE oltp.raw_transactions SET source_file = '2010_2011' WHERE source_file IS NULL;

\echo ===== 2.2. Довідники =====
\copy oltp.countries (country_name, region) FROM 'data/countries.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')
\copy oltp.categories FROM 'data/categories.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')
\copy oltp.category_rules FROM 'data/category_rules.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')

\echo ===== 2.3. Нормалізація =====
-- Типізоване представлення raw: перетворення типів в одному місці.
CREATE TEMP VIEW raw_typed AS
SELECT row_id, invoice, stock_code, nullif(trim(description), '') AS description,
       quantity::int AS quantity, invoice_date::timestamp AS invoice_date, price::numeric(10,3) AS price,
       nullif(customer_id, '')::int AS customer_id, country
FROM oltp.raw_transactions;

-- Клієнти: країна з останнього рахунку; дати першого й останнього рахунку.
INSERT INTO oltp.customers (customer_id, country_id, first_invoice_at, last_invoice_at)
SELECT DISTINCT ON (r.customer_id) r.customer_id, c.country_id,
       min(r.invoice_date) OVER (PARTITION BY r.customer_id),
       max(r.invoice_date) OVER (PARTITION BY r.customer_id)
FROM raw_typed r JOIN oltp.countries c ON c.country_name = r.country
WHERE r.customer_id IS NOT NULL
ORDER BY r.customer_id, r.invoice_date DESC, r.row_id DESC;

-- Товари: найчастіша назва; категорія — перше правило, що спрацювало.
INSERT INTO oltp.products (stock_code, description, description_variants, category_id)
SELECT p.stock_code, p.description, p.variants,
       COALESCE(rule.category_id, 181)                  -- 181 = Other Products
FROM (SELECT stock_code,
             mode() WITHIN GROUP (ORDER BY description) AS description,
             count(DISTINCT description)::smallint AS variants
      FROM raw_typed GROUP BY stock_code) p
LEFT JOIN LATERAL (
      SELECT cr.category_id FROM oltp.category_rules cr
      WHERE (cr.match_type = 'code' AND p.stock_code ~ cr.pattern)
         OR (cr.match_type = 'description' AND upper(p.description) ~ cr.pattern)
      ORDER BY cr.priority LIMIT 1) rule ON true;

-- Рахунки: тип з префікса номера, найраніший час рядка.
INSERT INTO oltp.invoices (invoice_no, invoice_type, customer_id, country_id, invoice_date)
SELECT r.invoice,
       CASE left(r.invoice, 1) WHEN 'C' THEN 'C' WHEN 'A' THEN 'A' ELSE 'S' END,
       max(r.customer_id), min(c.country_id), min(r.invoice_date)
FROM raw_typed r JOIN oltp.countries c ON c.country_name = r.country
GROUP BY r.invoice;

-- Рядки рахунків без точних дублікатів (однакові всі поля, напр. через перекриття вивантажень).
INSERT INTO oltp.invoice_lines (invoice_no, line_no, stock_code, quantity, unit_price)
SELECT invoice, row_number() OVER (PARTITION BY invoice ORDER BY row_id), stock_code, quantity, price
FROM (SELECT DISTINCT ON (invoice, stock_code, description, quantity, invoice_date, price, customer_id, country) *
      FROM raw_typed
      ORDER BY invoice, stock_code, description, quantity, invoice_date, price, customer_id, country, row_id) d;
ANALYZE;

\echo ===== Кількість рядків =====
SELECT 'raw_transactions' AS table_name, count(*) AS rows FROM oltp.raw_transactions
UNION ALL SELECT 'countries',      count(*) FROM oltp.countries
UNION ALL SELECT 'categories',     count(*) FROM oltp.categories
UNION ALL SELECT 'category_rules', count(*) FROM oltp.category_rules
UNION ALL SELECT 'customers',      count(*) FROM oltp.customers
UNION ALL SELECT 'products',       count(*) FROM oltp.products
UNION ALL SELECT 'invoices',       count(*) FROM oltp.invoices
UNION ALL SELECT 'invoice_lines',  count(*) FROM oltp.invoice_lines
ORDER BY rows DESC;

\echo ===== Контрольні значення (мають збігатися в усіх учасників) =====
SELECT (SELECT count(*) FROM oltp.raw_transactions) - (SELECT count(*) FROM oltp.invoice_lines) AS duplicates_removed,
       round(sum(revenue) FILTER (WHERE NOT is_return), 2) AS gross_sales,
       round(sum(revenue) FILTER (WHERE is_return), 2)     AS returns,
       round(sum(revenue), 2)                              AS net_revenue,
       count(DISTINCT invoice_no) FILTER (WHERE NOT is_return) AS sales_invoices,
       count(DISTINCT customer_id) FILTER (WHERE NOT is_return) AS customers_with_sales
FROM oltp.v_sales;
