-- Учасник 1. Крок 7. Автоматична перевірка ролей і доступів.
-- Кожна дія виконується від імені ролі й одразу відкочується, тож база не змінюється.
-- Пробна таблиця dwh._access_probe створюється як майбутня таблиця учасника 4:
-- так перевіряються й права за замовчуванням. Скрипт повертає помилку, якщо хоч один тест FAIL.
\set ON_ERROR_STOP on
\pset pager off
SET client_min_messages = warning;

BEGIN;
CREATE TABLE dwh._access_probe (id INT PRIMARY KEY, val TEXT);
INSERT INTO dwh._access_probe VALUES (1, 'probe');

CREATE TEMP TABLE test_results (
    n INT, role TEXT, action TEXT, expected TEXT, actual TEXT, result TEXT, message TEXT);

DO $$
DECLARE
    t RECORD; got TEXT; msg TEXT; i INT := 0;
BEGIN
    FOR t IN SELECT * FROM (VALUES
      -- роль,      дія,                                                           очікування
      ('admin',    'SELECT count(*) FROM oltp.raw_transactions',                    'allowed'),
      ('admin',    'INSERT INTO oltp.categories VALUES (999, ''Test'', NULL, true)', 'allowed'),
      ('admin',    'CREATE TABLE dwh._admin_test (id INT)',                         'allowed'),
      ('admin',    'DELETE FROM dwh._access_probe',                                 'allowed'),
      ('analyst',  'SELECT count(*) FROM oltp.invoices',                            'allowed'),
      ('analyst',  'SELECT sum(revenue) FROM oltp.v_sales',                         'allowed'),
      ('analyst',  'SELECT * FROM oltp.v_category_tree',                            'allowed'),
      ('analyst',  'SELECT count(*) FROM oltp.raw_transactions',                    'denied'),
      ('analyst',  'SELECT priority, category_id FROM oltp.category_rules',         'allowed'),
      ('analyst',  'SELECT pattern FROM oltp.category_rules',                       'denied'),
      ('analyst',  'INSERT INTO oltp.categories VALUES (998, ''X'', NULL, true)',   'denied'),
      ('analyst',  'UPDATE oltp.products SET description = ''x''',                  'denied'),
      ('analyst',  'DELETE FROM oltp.invoice_lines',                                'denied'),
      ('analyst',  'SELECT * FROM dwh._access_probe',                               'allowed'),
      ('analyst',  'INSERT INTO dwh._access_probe VALUES (2, ''x'')',               'denied'),
      ('analyst',  'CREATE TABLE dwh._analyst_test (id INT)',                       'denied'),
      ('etl_user', 'SELECT count(*) FROM oltp.raw_transactions',                    'allowed'),
      ('etl_user', 'INSERT INTO oltp.categories VALUES (997, ''Y'', NULL, true)',   'denied'),
      ('etl_user', 'INSERT INTO dwh._access_probe VALUES (3, ''etl'')',             'allowed'),
      ('etl_user', 'UPDATE dwh._access_probe SET val = ''upd''',                    'allowed'),
      ('etl_user', 'DELETE FROM dwh._access_probe',                                 'denied'),
      ('etl_user', 'TRUNCATE dwh._access_probe',                                    'denied'),
      ('etl_user', 'DROP TABLE dwh._access_probe',                                  'denied'),
      ('etl_user', 'CREATE TABLE dwh._etl_test (id INT)',                           'denied')
    ) AS v(role, action, expected)
    LOOP
        i := i + 1; msg := NULL;
        BEGIN
            PERFORM set_config('role', t.role, true);
            EXECUTE t.action;
            RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'rollback test';
        EXCEPTION
            WHEN SQLSTATE 'P0001'      THEN got := 'allowed';
            WHEN insufficient_privilege THEN got := 'denied'; msg := SQLERRM;
            WHEN OTHERS                THEN got := 'error';  msg := SQLERRM;
        END;
        -- після відкоту підблоку роль знову postgres
        INSERT INTO test_results VALUES (i, t.role, t.action, t.expected, got,
            CASE WHEN got = t.expected THEN 'PASS' ELSE 'FAIL' END, msg);
    END LOOP;
END $$;

\echo ===== Результати тестів доступу =====
SELECT n, role, action, expected, actual, result, message FROM test_results ORDER BY n;

\echo ===== Підсумок =====
SELECT count(*) AS tests, count(*) FILTER (WHERE result = 'PASS') AS passed,
       count(*) FILTER (WHERE result = 'FAIL') AS failed
FROM test_results;

-- Ненульовий код виходу для оркестратора, якщо є FAIL.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM test_results WHERE result = 'FAIL') THEN
        RAISE EXCEPTION 'Тести доступу не пройдено';
    END IF;
END $$;
ROLLBACK;
