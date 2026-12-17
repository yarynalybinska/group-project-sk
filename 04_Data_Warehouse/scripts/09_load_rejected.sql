
-- Participant 4: Data Warehouse
-- 09_load_rejected.sql
-- Завантаження відхилених записів

WITH rejected_data AS (

    -- 1. Записи, відхилені на етапі Spark

    SELECT
        invoice_no || '-' || line_no AS sales_line_id,
        invoice_no,

        CASE
            WHEN pg_input_is_valid(line_no, 'integer')
            THEN line_no::INTEGER
        END AS line_no,

        'SPARK' AS source_stage,
        reject_type,
        reject_reason,
        run_id AS source_run_id,
        TO_JSONB(s) AS raw_data

    FROM stg_spark_rejected s

    UNION ALL

    -- 2. Записи, відхилені під час валідації DWH

    SELECT
        sales_line_id,
        invoice_no,

        CASE
            WHEN pg_input_is_valid(line_no, 'integer')
            THEN line_no::INTEGER
        END,

        'DWH' AS source_stage,
        'INVALID' AS reject_type,
        validation_error AS reject_reason,
        run_id AS source_run_id,
        raw_data

    FROM stg_validated
    WHERE validation_error IS NOT NULL

),

keyed_data AS (

    -- 3. Формування стабільного ключа відхилення

    SELECT
        *,
        JSONB_BUILD_ARRAY(
            source_stage,
            reject_type,
            reject_reason,
            raw_data - 'run_id'
        )::TEXT AS base_key

    FROM rejected_data

),

numbered_data AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY base_key
            ORDER BY source_run_id
        ) AS occurrence_no

    FROM keyed_data

)

-- 4. Завантаження відхилених записів

INSERT INTO dwh.rejected_rows (
    rejection_key,
    sales_line_id,
    invoice_no,
    line_no,
    source_stage,
    reject_type,
    reject_reason,
    source_run_id,
    run_id,
    raw_data
)
SELECT
    MD5(base_key) || ':' || occurrence_no::TEXT,

    CASE
        WHEN LENGTH(sales_line_id) <= 40
        THEN sales_line_id
    END,

    CASE
        WHEN LENGTH(invoice_no) <= 7
        THEN invoice_no
    END,

    line_no,
    source_stage,
    reject_type,
    reject_reason,
    source_run_id,
    current_setting('dwh.run_id'),
    raw_data

FROM numbered_data

ON CONFLICT (rejection_key)
DO NOTHING;
