-- Учасник 1. Крок 5. Аналітичні запити: віконні функції, рекурсивний CTE, CUBE, ROLLUP.
-- Дохід рахується через oltp.v_sales: чистий дохід (продажі мінус повернення), фунти стерлінгів.
-- Кількість рахунків і чек — лише за продажами (NOT is_return).
\set ON_ERROR_STOP on
\pset pager off
SET client_min_messages = warning;

\echo ===== 5.1. Топ-10 товарів за чистим доходом (RANK) =====
SELECT RANK() OVER (ORDER BY sum(s.revenue) DESC) AS rank,
       s.stock_code, p.description,
       sum(s.quantity) AS net_units,
       count(DISTINCT s.invoice_no) FILTER (WHERE NOT s.is_return) AS invoices,
       round(sum(s.revenue) FILTER (WHERE NOT s.is_return), 2) AS gross_sales,
       round(sum(s.revenue), 2) AS revenue
FROM oltp.v_sales s JOIN oltp.products p USING (stock_code)
GROUP BY s.stock_code, p.description
ORDER BY revenue DESC
LIMIT 10;

\echo ===== 5.2. Середній чек по місяцях (AVG ... OVER) =====
WITH invoice_totals AS (
    SELECT invoice_no, month, sum(revenue) AS invoice_total
    FROM oltp.v_sales WHERE NOT is_return GROUP BY invoice_no, month)
SELECT DISTINCT to_char(month, 'YYYY-MM') AS month,
       count(*) OVER (PARTITION BY month) AS invoices,
       round(avg(invoice_total) OVER (PARTITION BY month), 2) AS avg_check
FROM invoice_totals
ORDER BY month;

\echo ===== 5.3. Дохід, кумулятивний дохід і зміна до місяця та року раніше (SUM OVER, LAG) =====
WITH months AS (
    SELECT generate_series(min(month), max(month), interval '1 month')::date AS month FROM oltp.v_sales),
monthly AS (
    SELECT m.month, COALESCE(round(sum(s.revenue), 2), 0) AS revenue
    FROM months m LEFT JOIN oltp.v_sales s ON s.month = m.month GROUP BY m.month)
SELECT to_char(month, 'YYYY-MM') AS month, revenue,
       sum(revenue) OVER (ORDER BY month ROWS UNBOUNDED PRECEDING) AS cumulative_revenue,
       round(100.0 * (revenue - LAG(revenue) OVER (ORDER BY month))
             / NULLIF(LAG(revenue) OVER (ORDER BY month), 0), 2) AS mom_pct,
       round(100.0 * (revenue - LAG(revenue, 12) OVER (ORDER BY month))
             / NULLIF(LAG(revenue, 12) OVER (ORDER BY month), 0), 2) AS yoy_pct
FROM monthly ORDER BY month;

\echo ===== 5.4. Сегменти клієнтів NTILE(4) (без гостей) =====
WITH ct AS (
    SELECT customer_id, sum(revenue) AS spent,
           count(DISTINCT invoice_no) FILTER (WHERE NOT is_return) AS invoices
    FROM oltp.v_sales WHERE customer_id IS NOT NULL GROUP BY customer_id
    HAVING sum(revenue) > 0),          -- клієнти лише з поверненнями не сегментуються
seg AS (SELECT *, NTILE(4) OVER (ORDER BY spent DESC) AS segment FROM ct)
SELECT segment, count(*) AS customers, round(avg(spent), 2) AS avg_spent,
       round(avg(invoices), 2) AS avg_invoices,
       round(100.0 * sum(spent) / sum(sum(spent)) OVER (), 2) AS revenue_share_pct
FROM seg GROUP BY segment ORDER BY segment;

\echo ===== 5.5. Рекурсивний CTE: category_path і рівень вкладеності =====
CREATE OR REPLACE VIEW oltp.v_category_tree AS
WITH RECURSIVE tree AS (
    SELECT category_id, category_name, parent_id, is_product, 1 AS level,
           category_name::text AS category_path,
           ARRAY[category_id]  AS id_path,
           category_name::text AS sort_key
    FROM oltp.categories WHERE parent_id IS NULL
    UNION ALL
    SELECT c.category_id, c.category_name, c.parent_id, c.is_product, t.level + 1,
           c.category_name || '/' || t.category_path,     -- від листа до кореня
           t.id_path || c.category_id,
           t.sort_key || '/' || c.category_name
    FROM oltp.categories c
    JOIN tree t ON c.parent_id = t.category_id
    WHERE c.category_id <> ALL (t.id_path)                -- захист від циклів
)
SELECT category_id, category_name, parent_id, is_product, level, category_path, id_path, sort_key FROM tree;

SELECT level, count(*) AS categories FROM oltp.v_category_tree GROUP BY level ORDER BY level;
SELECT (SELECT count(*) FROM oltp.categories) AS in_table,
       (SELECT count(*) FROM oltp.v_category_tree) AS in_tree;

\echo --- Уся ієрархія
SELECT category_id, level, repeat('    ', level - 1) || category_name AS tree, category_path
FROM oltp.v_category_tree ORDER BY sort_key;

\echo --- Товари з category_path (перші 10)
SELECT p.stock_code, p.description, t.level, t.category_path
FROM oltp.products p JOIN oltp.v_category_tree t USING (category_id)
ORDER BY p.stock_code LIMIT 10;

\echo ===== 5.6. CUBE: дохід за розділами і роками =====
SELECT CASE WHEN GROUPING(root.category_name) = 1 THEN '<ALL>' ELSE root.category_name END AS department,
       CASE WHEN GROUPING(extract(year FROM s.month)) = 1 THEN '<ALL>' ELSE extract(year FROM s.month)::text END AS year,
       GROUPING(root.category_name, extract(year FROM s.month)) AS grouping_level,
       count(DISTINCT s.invoice_no) FILTER (WHERE NOT s.is_return) AS invoices,
       round(sum(s.revenue), 2) AS revenue
FROM oltp.v_sales s
JOIN oltp.v_category_tree t ON t.category_id = s.category_id
JOIN oltp.categories root   ON root.category_id = t.id_path[1]
GROUP BY CUBE (root.category_name, extract(year FROM s.month))
ORDER BY grouping_level DESC, department, year;

\echo ===== 5.7. ROLLUP: регіон → країна, 2011 рік (топ-3 країни регіону + підсумки) =====
WITH r AS (
    SELECT CASE WHEN GROUPING(c.region) = 1 THEN 'РАЗОМ' ELSE c.region END AS region,
           CASE WHEN GROUPING(c.country_name) = 1 THEN 'усі' ELSE c.country_name END AS country,
           GROUPING(c.region, c.country_name) AS grouping_level,
           count(DISTINCT s.invoice_no) FILTER (WHERE NOT s.is_return) AS invoices,
           round(sum(s.revenue), 2) AS revenue
    FROM oltp.v_sales s JOIN oltp.countries c USING (country_id)
    WHERE s.invoice_date >= '2011-01-01' AND s.invoice_date < '2012-01-01'
    GROUP BY ROLLUP (c.region, c.country_name)),
ranked AS (
    SELECT *, RANK() OVER (PARTITION BY region, grouping_level ORDER BY revenue DESC) AS rn FROM r)
SELECT region, country, grouping_level, invoices, revenue
FROM ranked
WHERE grouping_level > 0 OR rn <= 3
ORDER BY grouping_level = 3, max(revenue) FILTER (WHERE grouping_level = 1) OVER (PARTITION BY region) DESC NULLS LAST,
         grouping_level, revenue DESC;
