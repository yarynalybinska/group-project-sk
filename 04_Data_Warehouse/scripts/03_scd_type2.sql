
-- Реалізація Slowly Changing Dimension Type 2

CREATE OR REPLACE FUNCTION dwh.sync_customers_scd2(
    p_effective_at TIMESTAMP DEFAULT LOCALTIMESTAMP
)
RETURNS TABLE (
    closed_versions BIGINT,
    inserted_versions BIGINT
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_closed BIGINT;
    v_inserted BIGINT;
BEGIN

    -- 1. Закриття попередніх версій клієнтів, у яких змінилася країна або регіон

    UPDATE dwh.dim_customer dc
    SET
        valid_to = p_effective_at,
        is_current = FALSE
    FROM oltp.customers c
    JOIN oltp.countries co
        ON c.country_id = co.country_id
    WHERE dc.customer_id = c.customer_id
      AND dc.is_current = TRUE
      AND dc.is_guest = FALSE
      AND (
          dc.country_name IS DISTINCT FROM co.country_name
          OR dc.region IS DISTINCT FROM co.region
      );

    GET DIAGNOSTICS v_closed = ROW_COUNT;


    -- 2. Створення нових версій змінених клієнтів та додавання нових клієнтів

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
        p_effective_at,
        'infinity'::TIMESTAMP,
        TRUE
    FROM oltp.customers c
    JOIN oltp.countries co
        ON c.country_id = co.country_id
    WHERE NOT EXISTS (
        SELECT 1
        FROM dwh.dim_customer dc
        WHERE dc.customer_id = c.customer_id
          AND dc.is_current = TRUE
    );

    GET DIAGNOSTICS v_inserted = ROW_COUNT;


    -- 3. Повернення результатів синхронізації

    RETURN QUERY
    SELECT v_closed, v_inserted;

END;
$$;


-- Права доступу до функції

REVOKE ALL ON FUNCTION
    dwh.sync_customers_scd2(TIMESTAMP)
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
    dwh.sync_customers_scd2(TIMESTAMP)
TO admin, etl_user;


