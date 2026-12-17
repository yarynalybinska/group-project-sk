
-- Participant 4: Data Warehouse
-- 08_load_facts.sql
-- Завантаження коректних записів у таблицю фактів

INSERT INTO dwh.sales_fact (
    sales_line_id,
    invoice_no,
    line_no,
    customer_key,
    product_key,
    date_key,
    invoice_ts,
    quantity,
    unit_price,
    line_amount,
    row_class,
    is_return,
    run_id
)
SELECT
    sales_line_id,
    invoice_no,
    v_line_no,
    customer_key,
    product_key,
    v_date_key,
    v_invoice_ts,
    v_quantity,
    v_unit_price,
    v_line_amount,
    row_class,
    v_is_return,
    current_setting('dwh.run_id')
FROM stg_validated
WHERE validation_error IS NULL

ON CONFLICT (sales_line_id)
DO NOTHING;

