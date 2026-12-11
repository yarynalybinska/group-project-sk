-- Учасник 1. Крок 6. Ролі та права доступу для OLTP (схема oltp) і DWH (схема dwh).
-- Ролі створюються, лише якщо їх ще немає: їх використовують інші учасники.
-- Права для DWH — домовленість з учасником 4 (див. звіт, розділ «Інтерфейси»).
-- Паролі навчальні; у реальному середовищі задайте власні через ALTER ROLE.
\set ON_ERROR_STOP on
SET client_min_messages = warning;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'admin')    THEN CREATE ROLE admin    LOGIN; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyst')  THEN CREATE ROLE analyst  LOGIN; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'etl_user') THEN CREATE ROLE etl_user LOGIN; END IF;
END $$;
ALTER ROLE admin LOGIN NOSUPERUSER NOCREATEROLE;
ALTER ROLE analyst LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT 10;
ALTER ROLE etl_user LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
-- Схема DWH може ще не існувати: учасник 4 створює в ній таблиці пізніше.
CREATE SCHEMA IF NOT EXISTS dwh;

-- ---------- Базове обмеження: нікому нічого «за замовчуванням» ----------
REVOKE ALL ON SCHEMA oltp, dwh FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES    IN SCHEMA oltp FROM PUBLIC, analyst, etl_user;
REVOKE ALL ON ALL TABLES    IN SCHEMA dwh  FROM PUBLIC, analyst, etl_user;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA oltp FROM PUBLIC;   -- функції за замовчуванням доступні всім

-- ---------- admin: повний доступ до обох схем ----------
GRANT CONNECT, CREATE, TEMPORARY ON DATABASE online_shop TO admin;
GRANT ALL ON SCHEMA oltp, dwh TO admin;
GRANT ALL ON ALL TABLES    IN SCHEMA oltp, dwh TO admin;
GRANT ALL ON ALL SEQUENCES IN SCHEMA oltp, dwh TO admin;
GRANT ALL ON ALL FUNCTIONS IN SCHEMA oltp, dwh TO admin;

-- ---------- analyst: лише читання перевірених даних ----------
GRANT CONNECT ON DATABASE online_shop TO analyst;
GRANT USAGE ON SCHEMA oltp, dwh TO analyst;
GRANT SELECT ON oltp.invoices, oltp.invoice_lines, oltp.products, oltp.customers,
                oltp.countries, oltp.categories, oltp.v_sales, oltp.v_category_tree TO analyst;
-- Сирі рядки (raw_transactions) аналітику недоступні: там неперевірені дані з дублікатами.
-- Правила класифікації — службові: аналітик бачить лише номер правила і категорію, не шаблон.
GRANT SELECT (priority, match_type, category_id) ON oltp.category_rules TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA dwh TO analyst;

-- ---------- etl_user: читає OLTP, завантажує DWH без видалення ----------
GRANT CONNECT, TEMPORARY ON DATABASE online_shop TO etl_user;
GRANT USAGE ON SCHEMA oltp, dwh TO etl_user;
GRANT SELECT ON ALL TABLES IN SCHEMA oltp TO etl_user;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA dwh TO etl_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA dwh TO etl_user;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA dwh TO etl_user;

-- ---------- Права на майбутні таблиці DWH ----------
-- Діють для об'єктів, які створюватимуть postgres або admin (так домовлено з учасником 4).
ALTER DEFAULT PRIVILEGES FOR ROLE postgres, admin IN SCHEMA dwh GRANT SELECT ON TABLES TO analyst;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres, admin IN SCHEMA dwh GRANT SELECT, INSERT, UPDATE ON TABLES TO etl_user;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres, admin IN SCHEMA dwh GRANT USAGE, SELECT ON SEQUENCES TO etl_user;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres, admin IN SCHEMA dwh GRANT EXECUTE ON FUNCTIONS TO etl_user;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA dwh GRANT ALL ON TABLES TO admin;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA dwh GRANT ALL ON SEQUENCES TO admin;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres, admin IN SCHEMA dwh REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;

\echo ===== Ролі =====
SELECT rolname, rolcanlogin AS can_login, rolsuper AS superuser, rolcreatedb AS create_db,
       rolconnlimit AS conn_limit
FROM pg_roles WHERE rolname IN ('admin', 'analyst', 'etl_user') ORDER BY rolname;

\echo ===== Матриця прав на таблиці OLTP =====
SELECT r.role, t.table_name,
       has_table_privilege(r.role, 'oltp.' || t.table_name, 'SELECT') AS sel,
       has_table_privilege(r.role, 'oltp.' || t.table_name, 'INSERT') AS ins,
       has_table_privilege(r.role, 'oltp.' || t.table_name, 'UPDATE') AS upd,
       has_table_privilege(r.role, 'oltp.' || t.table_name, 'DELETE') AS del
FROM (VALUES ('admin'), ('analyst'), ('etl_user')) r(role)
CROSS JOIN (VALUES ('raw_transactions'), ('invoices'), ('invoice_lines'), ('v_sales')) t(table_name)
ORDER BY 1, 2;

\echo --- Стовпцеві права analyst на oltp.category_rules
SELECT column_name, has_column_privilege('analyst', 'oltp.category_rules', column_name, 'SELECT') AS analyst_can_read
FROM information_schema.columns WHERE table_schema = 'oltp' AND table_name = 'category_rules'
ORDER BY ordinal_position;

\echo ===== Права за замовчуванням для майбутніх об’єктів DWH =====
SELECT pg_get_userbyid(d.defaclrole) AS creator, d.defaclobjtype AS object_type, d.defaclacl AS acl
FROM pg_default_acl d JOIN pg_namespace n ON n.oid = d.defaclnamespace
WHERE n.nspname = 'dwh' ORDER BY 1, 2;
