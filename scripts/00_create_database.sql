-- Учасник 1. Крок 0. Створення бази даних проєкту.
-- Запускати під postgres, підключившись до службової бази postgres.
-- Базу НЕ видаляємо: у ній працюють і інші учасники (DWH, etl_log).
-- \gexec виконає CREATE DATABASE, лише якщо бази ще немає.
\set ON_ERROR_STOP on
SELECT 'CREATE DATABASE online_shop ENCODING ''UTF8'' TEMPLATE template0'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'online_shop') \gexec
SELECT datname AS database, pg_encoding_to_char(encoding) AS encoding
FROM pg_database WHERE datname = 'online_shop';
