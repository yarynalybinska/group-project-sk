-- Учасник 1. Крок 1. Схема OLTP для набору Online Retail II.
-- oltp.raw_transactions — «посадкова» таблиця: рядки CSV як є, усі поля текстові.
-- Решта таблиць — нормалізована операційна модель (рахунки, рядки рахунків, товари, клієнти).
-- Повторний запуск перестворює лише схему oltp; схему dwh інших учасників не зачіпає.
\set ON_ERROR_STOP on
SET client_min_messages = warning;

DROP SCHEMA IF EXISTS oltp CASCADE;
CREATE SCHEMA oltp;
COMMENT ON SCHEMA oltp IS 'Операційні дані онлайн-магазину (джерело для Data Lake і DWH)';

-- Вихідні рядки двох вивантажень (2009–2010 і 2010–2011) без жодних змін
CREATE TABLE oltp.raw_transactions (
    row_id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,   -- порядок рядка у файлі
    source_file  TEXT,
    invoice      TEXT,
    stock_code   TEXT,
    description  TEXT,
    quantity     TEXT,
    invoice_date TEXT,
    price        TEXT,
    customer_id  TEXT,
    country      TEXT
);

CREATE TABLE oltp.countries (
    country_id   SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    country_name VARCHAR(40) NOT NULL UNIQUE,
    region       VARCHAR(30) NOT NULL
);

-- Ієрархія категорій товарів (самопосилання parent_id)
CREATE TABLE oltp.categories (
    category_id   SMALLINT PRIMARY KEY,
    category_name VARCHAR(40) NOT NULL UNIQUE,
    parent_id     SMALLINT REFERENCES oltp.categories (category_id),
    is_product    BOOLEAN NOT NULL,          -- false: послуги (доставка, збори, ваучери)
    CHECK (parent_id <> category_id)
);

-- Правила класифікації: перший збіг за пріоритетом визначає категорію товару
CREATE TABLE oltp.category_rules (
    priority    SMALLINT PRIMARY KEY,
    match_type  VARCHAR(11) NOT NULL CHECK (match_type IN ('code', 'description')),
    pattern     TEXT NOT NULL,
    category_id SMALLINT NOT NULL REFERENCES oltp.categories (category_id)
);

CREATE TABLE oltp.customers (
    customer_id       INTEGER  PRIMARY KEY,
    country_id        SMALLINT NOT NULL REFERENCES oltp.countries (country_id),  -- країна з останнього рахунку
    first_invoice_at  TIMESTAMP NOT NULL,
    last_invoice_at   TIMESTAMP NOT NULL,
    CHECK (first_invoice_at <= last_invoice_at)
);

CREATE TABLE oltp.products (
    stock_code       VARCHAR(20) PRIMARY KEY,
    description      VARCHAR(60),             -- найчастіша назва товару у вихідних даних
    description_variants SMALLINT NOT NULL,   -- скільки різних назв мав код
    category_id      SMALLINT NOT NULL REFERENCES oltp.categories (category_id)
);

CREATE TABLE oltp.invoices (
    invoice_no   VARCHAR(7) PRIMARY KEY,
    invoice_type CHAR(1)    NOT NULL CHECK (invoice_type IN ('S', 'C', 'A')),  -- продаж, сторно, коригування
    customer_id  INTEGER    REFERENCES oltp.customers (customer_id),            -- NULL = гість
    country_id   SMALLINT   NOT NULL REFERENCES oltp.countries (country_id),
    invoice_date TIMESTAMP  NOT NULL,
    CHECK (invoice_no ~ '^[CA]?[0-9]{6}$')
);

CREATE TABLE oltp.invoice_lines (
    invoice_no  VARCHAR(7)    NOT NULL REFERENCES oltp.invoices (invoice_no),
    line_no     SMALLINT      NOT NULL CHECK (line_no >= 1),
    stock_code  VARCHAR(20)   NOT NULL REFERENCES oltp.products (stock_code),
    quantity    INTEGER       NOT NULL CHECK (quantity <> 0),
    unit_price  NUMERIC(10,3) NOT NULL,       -- у даних є ціни 0,001 і від’ємні коригування
    PRIMARY KEY (invoice_no, line_no)
);

-- Узгоджена формула доходу проєкту — ЧИСТИЙ дохід, фунти стерлінгів:
--   продажі (рахунки S, кількість > 0) мінус повернення (рахунки-сторно C, кількість < 0),
--   revenue = quantity × unit_price (для повернень від’ємний);
--   лише ціна > 0 і товарні категорії (без доставки, зборів, ваучерів), без коригувань A;
--   гості (customer_id NULL) входять у дохід.
-- Кількість рахунків і середній чек рахуються лише за продажами (is_return = false).
CREATE VIEW oltp.v_sales AS
SELECT l.invoice_no, i.invoice_type = 'C' AS is_return,
       i.invoice_date, date_trunc('month', i.invoice_date)::date AS month,
       i.customer_id, i.country_id, l.stock_code, p.category_id,
       l.quantity, l.unit_price, l.quantity * l.unit_price AS revenue
FROM oltp.invoice_lines l
JOIN oltp.invoices   i ON i.invoice_no = l.invoice_no
JOIN oltp.products   p ON p.stock_code = l.stock_code
JOIN oltp.categories c ON c.category_id = p.category_id
WHERE l.unit_price > 0 AND c.is_product
  AND ((i.invoice_type = 'S' AND l.quantity > 0) OR (i.invoice_type = 'C' AND l.quantity < 0));

SELECT table_name, table_type FROM information_schema.tables
WHERE table_schema = 'oltp' ORDER BY table_type, table_name;
