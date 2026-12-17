
-- Тестування механізму SCD Type 2

BEGIN;

-- 1. Перегляд початкового стану клієнта

SELECT
    customer_key,
    customer_id,
    country_name,
    region,
    valid_from,
    valid_to,
    is_current
FROM dwh.dim_customer
WHERE customer_id = 15838;


-- 2. Тимчасова зміна країни клієнта

UPDATE oltp.customers
SET country_id = (
    SELECT country_id
    FROM oltp.countries
    WHERE country_name = 'France'
)
WHERE customer_id = 15838;


-- 3. Запуск синхронізації SCD Type 2

SELECT * FROM dwh.sync_customers_scd2();


-- 4. Перегляд історії клієнта після зміни

SELECT
    customer_key,
    customer_id,
    country_name,
    region,
    valid_from,
    valid_to,
    is_current
FROM dwh.dim_customer
WHERE customer_id = 15838
ORDER BY valid_from;


-- 5. Повторний запуск без додаткових змін

SELECT * FROM dwh.sync_customers_scd2();


-- 6. Перевірка кількості версій

SELECT
    customer_id,
    COUNT(*) AS total_versions,
    COUNT(*) FILTER (
        WHERE is_current = TRUE
    ) AS current_versions,
    COUNT(*) FILTER (
        WHERE is_current = FALSE
    ) AS historical_versions
FROM dwh.dim_customer
WHERE customer_id = 15838
GROUP BY customer_id;


-- 7. Скасування всіх тестових змін

ROLLBACK;


-- 8. Перевірка відновлення початкового стану

SELECT
    customer_key,
    customer_id,
    country_name,
    valid_from,
    valid_to,
    is_current
FROM dwh.dim_customer
WHERE customer_id = 15838;
