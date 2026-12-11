-- Учасник 1. Крок 4. Індекси на ключові стовпці і перевірка їх користі.
-- PostgreSQL створює індекси для PRIMARY KEY і UNIQUE, але не для FOREIGN KEY.
\set ON_ERROR_STOP on
SET client_min_messages = warning;

DROP INDEX IF EXISTS oltp.idx_invoices_customer_id, oltp.idx_invoices_invoice_date, oltp.idx_invoices_country_id,
                     oltp.idx_invoice_lines_stock_code, oltp.idx_products_category_id,
                     oltp.idx_categories_parent_id, oltp.idx_customers_country_id;

\echo ===== Плани ДО створення індексів =====
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT * FROM oltp.invoices WHERE customer_id = 14911;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT sum(quantity) FROM oltp.invoice_lines WHERE stock_code = '85123A';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT count(*) FROM oltp.invoices WHERE invoice_date >= '2011-11-01' AND invoice_date < '2011-11-02';

CREATE INDEX idx_invoices_customer_id     ON oltp.invoices (customer_id);
CREATE INDEX idx_invoices_country_id      ON oltp.invoices (country_id);
CREATE INDEX idx_invoice_lines_stock_code ON oltp.invoice_lines (stock_code);
CREATE INDEX idx_products_category_id     ON oltp.products (category_id);
CREATE INDEX idx_categories_parent_id     ON oltp.categories (parent_id);
CREATE INDEX idx_customers_country_id     ON oltp.customers (country_id);
-- Дата рахунку: інкрементальний експорт і звіти за період фільтрують саме за нею.
CREATE INDEX idx_invoices_invoice_date    ON oltp.invoices (invoice_date);
-- invoice_lines(invoice_no) не потребує окремого індексу: стоїть першим у первинному ключі.
ANALYZE oltp.invoices; ANALYZE oltp.invoice_lines; ANALYZE oltp.products; ANALYZE oltp.customers;

\echo ===== Плани ПІСЛЯ створення індексів =====
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT * FROM oltp.invoices WHERE customer_id = 14911;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT sum(quantity) FROM oltp.invoice_lines WHERE stock_code = '85123A';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT count(*) FROM oltp.invoices WHERE invoice_date >= '2011-11-01' AND invoice_date < '2011-11-02';

\echo ===== Усі індекси схеми oltp =====
SELECT tablename, indexname, pg_size_pretty(pg_relation_size(('oltp.' || indexname)::regclass)) AS size
FROM pg_indexes WHERE schemaname = 'oltp' ORDER BY tablename, indexname;
