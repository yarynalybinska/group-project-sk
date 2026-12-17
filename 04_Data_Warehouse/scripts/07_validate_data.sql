
-- Валідація та підготовка даних для DWH

CREATE TEMP TABLE stg_validated AS

WITH typed_data AS (
    SELECT
        s.*,
        TO_JSONB(s) AS raw_data,

        COUNT(*) OVER (
            PARTITION BY sales_line_id
        ) AS key_count,

        CASE
            WHEN pg_input_is_valid(line_no, 'smallint')
            THEN line_no::SMALLINT
        END AS v_line_no,

        CASE
            WHEN pg_input_is_valid(customer_id, 'integer')
            THEN customer_id::INTEGER
        END AS v_customer_id,

        CASE
            WHEN pg_input_is_valid(category_id, 'smallint')
            THEN category_id::SMALLINT
        END AS v_category_id,

        CASE
            WHEN pg_input_is_valid(date_key, 'integer')
            THEN date_key::INTEGER
        END AS v_date_key,

        CASE
            WHEN pg_input_is_valid(invoice_ts, 'timestamp')
            THEN invoice_ts::TIMESTAMP
        END AS v_invoice_ts,

        CASE
            WHEN pg_input_is_valid(quantity, 'integer')
            THEN quantity::INTEGER
        END AS v_quantity,

        CASE
            WHEN pg_input_is_valid(unit_price, 'numeric(14,4)')
            THEN unit_price::NUMERIC(14,4)
        END AS v_unit_price,

        CASE
            WHEN pg_input_is_valid(line_amount, 'numeric(20,4)')
            THEN line_amount::NUMERIC(20,4)
        END AS v_line_amount,

        CASE
            WHEN pg_input_is_valid(is_guest, 'boolean')
            THEN is_guest::BOOLEAN
        END AS v_is_guest,

        CASE
            WHEN pg_input_is_valid(is_return, 'boolean')
            THEN is_return::BOOLEAN
        END AS v_is_return

    FROM stg_sales s
),

resolved_data AS (
    SELECT
        t.*,
        dc.customer_key,
        dp.product_key,
        dp.category_id AS dim_category_id,
        dp.is_product AS dim_is_product,
        dd.date_key AS dim_date_key,
        dd.full_date AS dim_full_date

    FROM typed_data t

    LEFT JOIN dwh.dim_customer dc
        ON (
            (
                t.v_is_guest = TRUE
                AND dc.is_guest = TRUE
            )
            OR
            (
                t.v_is_guest = FALSE
                AND dc.customer_id = t.v_customer_id
                AND dc.is_guest = FALSE
            )
        )
        AND t.v_invoice_ts >= dc.valid_from
        AND t.v_invoice_ts < dc.valid_to

    LEFT JOIN dwh.dim_product dp
        ON t.stock_code = dp.stock_code

    LEFT JOIN dwh.dim_date dd
        ON t.v_date_key = dd.date_key
)

SELECT
    r.*,

    CASE
        WHEN NULLIF(TRIM(sales_line_id), '') IS NULL
          OR NULLIF(TRIM(invoice_no), '') IS NULL
          OR NULLIF(TRIM(stock_code), '') IS NULL
          OR NULLIF(TRIM(run_id), '') IS NULL
        THEN 'Missing required fields'

        WHEN v_line_no IS NULL
          OR v_category_id IS NULL
          OR v_date_key IS NULL
          OR v_invoice_ts IS NULL
          OR v_quantity IS NULL
          OR v_unit_price IS NULL
          OR v_line_amount IS NULL
          OR v_is_guest IS NULL
          OR v_is_return IS NULL
        THEN 'Invalid data type'

        WHEN key_count > 1
        THEN 'Duplicate sales_line_id'

        WHEN v_line_no < 1
          OR LENGTH(invoice_no) > 7
          OR sales_line_id <>
             invoice_no || '-' || v_line_no::TEXT
        THEN 'Invalid sales_line_id'

        WHEN v_quantity = 0
        THEN 'Invalid quantity'

        WHEN v_unit_price <= 0
          OR v_unit_price::TEXT IN (
              'NaN', 'Infinity', '-Infinity'
          )
        THEN 'Invalid unit_price'

        WHEN v_line_amount::TEXT IN (
              'NaN', 'Infinity', '-Infinity'
          )
          OR v_line_amount <> v_quantity * v_unit_price
        THEN 'Revenue mismatch'

        WHEN row_class IS NULL
          OR row_class NOT IN ('sale', 'return')
        THEN 'Invalid row_class'

        WHEN NOT (
            (
                row_class = 'sale'
                AND v_quantity > 0
                AND v_is_return = FALSE
                AND UPPER(LEFT(invoice_no, 1))
                    NOT IN ('C', 'A')
            )
            OR
            (
                row_class = 'return'
                AND v_quantity < 0
                AND v_is_return = TRUE
                AND UPPER(LEFT(invoice_no, 1)) = 'C'
            )
        )
        THEN 'Invalid transaction type'

        WHEN (
            v_is_guest = TRUE
            AND NULLIF(TRIM(customer_id), '') IS NOT NULL
        )
        OR (
            v_is_guest = FALSE
            AND v_customer_id IS NULL
        )
        THEN 'Invalid customer data'

        WHEN customer_key IS NULL
        THEN 'Customer not found'

        WHEN product_key IS NULL
        THEN 'Product not found'

        WHEN dim_date_key IS NULL
        THEN 'Date not found'

        WHEN v_invoice_ts::DATE <> dim_full_date
        THEN 'Date mismatch'

        WHEN v_category_id <> dim_category_id
        THEN 'Category mismatch'

        WHEN dim_is_product = FALSE
        THEN 'Non-product code'

        ELSE NULL

    END AS validation_error

FROM resolved_data r;
