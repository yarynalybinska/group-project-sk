
-- Створюємо схему, якщо її ще немає
CREATE SCHEMA IF NOT EXISTS dwh;

-- Створюємо журнал запусків ETL
CREATE TABLE IF NOT EXISTS dwh.etl_log (
    log_id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL,
    step_no SMALLINT NOT NULL,
    step_name TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    rows_processed BIGINT,
    error_message TEXT,
    UNIQUE (run_id, step_name)
);
