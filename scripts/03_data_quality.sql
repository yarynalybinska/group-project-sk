-- Учасник 1. Крок 3. Перевірка якості даних: NULL, дублікати, аномалії.
-- Перевіряються і вихідні рядки (raw_transactions), і нормалізовані таблиці.
\set ON_ERROR_STOP on
\pset pager off
SET client_min_messages = warning;

\echo ===== 3.1. Порожні значення у вихідних даних =====
SELECT 'invoice'      AS column_name, count(*) FILTER (WHERE nullif(invoice, '') IS NULL) AS empty, count(*) AS total FROM oltp.raw_transactions
UNION ALL SELECT 'stock_code',   count(*) FILTER (WHERE nullif(stock_code, '') IS NULL),   count(*) FROM oltp.raw_transactions
UNION ALL SELECT 'description',  count(*) FILTER (WHERE nullif(trim(description), '') IS NULL), count(*) FROM oltp.raw_transactions
UNION ALL SELECT 'quantity',     count(*) FILTER (WHERE nullif(quantity, '') IS NULL),     count(*) FROM oltp.raw_transactions
UNION ALL SELECT 'invoice_date', count(*) FILTER (WHERE nullif(invoice_date, '') IS NULL), count(*) FROM oltp.raw_transactions
UNION ALL SELECT 'price',        count(*) FILTER (WHERE nullif(price, '') IS NULL),        count(*) FROM oltp.raw_transactions
UNION ALL SELECT 'customer_id',  count(*) FILTER (WHERE nullif(customer_id, '') IS NULL),  count(*) FROM oltp.raw_transactions
UNION ALL SELECT 'country',      count(*) FILTER (WHERE nullif(country, '') IS NULL),      count(*) FROM oltp.raw_transactions;

\echo --- Частка гостьових рядків (без customer_id) за роками
SELECT left(invoice_date, 4) AS year, count(*) AS rows,
       count(*) FILTER (WHERE customer_id = '' OR customer_id IS NULL) AS guest_rows,
       round(100.0 * count(*) FILTER (WHERE customer_id = '' OR customer_id IS NULL) / count(*), 2) AS guest_pct
FROM oltp.raw_transactions GROUP BY 1 ORDER BY 1;

\echo ===== 3.2. Точні дублікати рядків (усі поля однакові) =====
WITH g AS (
    SELECT invoice, stock_code, description, quantity, invoice_date, price, customer_id, country,
           count(*) AS n, count(DISTINCT source_file) AS files
    FROM oltp.raw_transactions
    GROUP BY invoice, stock_code, description, quantity, invoice_date, price, customer_id, country
    HAVING count(*) > 1)
SELECT CASE WHEN files > 1 THEN 'у двох вивантаженнях (перекриття 01–09.12.2010)'
            ELSE 'в одному вивантаженні' END AS kind,
       count(*) AS duplicated_groups, sum(n - 1) AS extra_rows
FROM g GROUP BY 1 ORDER BY 1;

\echo --- Період перекриття двох файлів
SELECT source_file, min(invoice_date) AS first_row, max(invoice_date) AS last_row, count(*) AS rows
FROM oltp.raw_transactions GROUP BY source_file ORDER BY source_file;

\echo ===== 3.3. Дублікати за ключами нормалізованих таблиць =====
SELECT 'invoices.invoice_no (PK)' AS key, count(*) - count(DISTINCT invoice_no) AS duplicates FROM oltp.invoices
UNION ALL SELECT 'invoice_lines (invoice_no, line_no) (PK)', count(*) - count(DISTINCT (invoice_no, line_no)) FROM oltp.invoice_lines
UNION ALL SELECT 'invoice_lines (invoice_no, stock_code)', count(*) - count(DISTINCT (invoice_no, stock_code)) FROM oltp.invoice_lines
UNION ALL SELECT 'products.stock_code (PK)', count(*) - count(DISTINCT stock_code) FROM oltp.products
UNION ALL SELECT 'products.description', count(*) - count(DISTINCT description) FROM oltp.products;

\echo ===== 3.4. Аномалії та бізнес-особливості =====
SELECT * FROM (VALUES
 ('Рахунки-сторно (номер на C)',              (SELECT count(*) FROM oltp.invoices WHERE invoice_type = 'C')),
 ('Рахунки-коригування боргу (номер на A)',   (SELECT count(*) FROM oltp.invoices WHERE invoice_type = 'A')),
 ('Рядки з від’ємною кількістю',              (SELECT count(*) FROM oltp.invoice_lines WHERE quantity < 0)),
 ('…з них не у сторно (списання, пошкодження)', (SELECT count(*) FROM oltp.invoice_lines l JOIN oltp.invoices i USING (invoice_no)
                                                  WHERE l.quantity < 0 AND i.invoice_type = 'S')),
 ('Рядки з нульовою ціною',                   (SELECT count(*) FROM oltp.invoice_lines WHERE unit_price = 0)),
 ('Рядки з від’ємною ціною',                  (SELECT count(*) FROM oltp.invoice_lines WHERE unit_price < 0)),
 ('Рядки з ціною 0,001',                      (SELECT count(*) FROM oltp.invoice_lines WHERE unit_price = 0.001)),
 ('Нетоварні коди (доставка, збори, ваучери)', (SELECT count(*) FROM oltp.products p JOIN oltp.categories c USING (category_id) WHERE NOT c.is_product)),
 ('Коди товарів з кількома назвами',          (SELECT count(*) FROM oltp.products WHERE description_variants > 1)),
 ('Товари без жодної назви',                  (SELECT count(*) FROM oltp.products WHERE description IS NULL)),
 ('Клієнти, що змінювали країну',             (SELECT count(*) FROM (SELECT customer_id FROM oltp.raw_transactions WHERE customer_id <> ''
                                                  GROUP BY customer_id HAVING count(DISTINCT country) > 1) x)),
 ('Рахунки з рядками в різний час',           (SELECT count(*) FROM (SELECT invoice FROM oltp.raw_transactions
                                                  GROUP BY invoice HAVING count(DISTINCT invoice_date) > 1) x)),
 ('Країна «Unspecified» або «European Community»', (SELECT count(*) FROM oltp.invoices i JOIN oltp.countries c USING (country_id) WHERE c.region = 'Unknown'))
) AS t(check_name, rows_found);

\echo --- Приклад: один код товару з різними назвами
SELECT stock_code, description, count(*) AS rows
FROM oltp.raw_transactions
WHERE stock_code = (SELECT stock_code FROM oltp.products ORDER BY description_variants DESC, stock_code LIMIT 1)
GROUP BY stock_code, description ORDER BY rows DESC LIMIT 8;

\echo ===== 3.5. Покриття класифікації категорій =====
SELECT c.category_name, c.is_product, count(*) AS products
FROM oltp.products p JOIN oltp.categories c USING (category_id)
GROUP BY c.category_name, c.is_product ORDER BY products DESC;
