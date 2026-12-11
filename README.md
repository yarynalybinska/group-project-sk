# 01_PostgreSQL_SQL — Учасник 1: PostgreSQL, SQL та безпека

Операційна база (OLTP) онлайн-магазину в PostgreSQL на наборі **Online Retail II**: завантаження,
нормалізація, перевірка якості, індекси, аналітичні запити, ролі й права доступу для OLTP і DWH
з автоматичною перевіркою. Це перший етап конвеєра: з нього читають Data Lake (учасник 2) і DWH (учасник 4).

## Структура

```
01_PostgreSQL_SQL/
├── run_all.cmd / run_all.sh     запуск усіх кроків (Windows / Linux), код виходу для оркестратора
├── instruction_windows.docx     покрокова інструкція
├── report.docx                  звіт (довідка) учасника 1
├── scripts/
│   ├── 00_create_database.sql   база online_shop (створюється, лише якщо її немає)
│   ├── 01_schema.sql            схема oltp: 8 таблиць, ключі, CHECK, представлення v_sales
│   ├── 02_load_data.sql         CSV -> raw_transactions -> нормалізовані таблиці, контрольні значення
│   ├── 03_data_quality.sql      порожні значення, дублікати, аномалії, покриття категорій
│   ├── 04_indexes.sql           індекси + EXPLAIN ANALYZE до/після
│   ├── 05_analytics.sql         віконні функції, рекурсивний CTE, CUBE, ROLLUP
│   ├── 06_security.sql          ролі admin / analyst / etl_user, GRANT / REVOKE для oltp і dwh
│   └── 07_security_tests.sql    24 автоматичні тести доступу (PASS/FAIL)
├── data/
│   ├── online_retail_II_2009_2010.csv   перше вивантаження (525 461 рядок)
│   ├── online_retail_II_2010_2011.csv   друге вивантаження (541 910 рядків)
│   ├── countries.csv            43 країни -> 9 регіонів (власний довідник)
│   ├── categories.csv           ієрархія категорій: 39 вузлів, 3 рівні (власна розробка)
│   └── category_rules.csv       28 правил класифікації товарів за кодом і назвою
├── diagrams/oltp_erd.png        ERD схеми oltp
└── logs/                        результати останнього запуску
```

## Запуск на Windows

Потрібен PostgreSQL 16 (інсталятор EDB: <https://www.enterprisedb.com/downloads/postgres-postgresql-downloads>)
з компонентом *Command Line Tools*. Тека проєкту — у шляху без кирилиці й пробілів.

```
cd /d C:\Group_Project\01_PostgreSQL_SQL
run_all.cmd ваш_пароль_postgres
```

Очікувано: `DONE. All steps succeeded.`, код виходу 0, запуск близько хвилини. Перевірте:

- `logs\02_load_data.log`: net_revenue = **18927330.90**, duplicates_removed = **34335**, sales_invoices = **39516**;
- `logs\07_security_tests.log`: **24 passed, 0 failed**.

Інша тека PostgreSQL: `set PGBIN=C:\шлях\до\bin` перед запуском. Скрипти можна запускати повторно:
база не видаляється, перестворюється лише схема `oltp`; схему `dwh` скрипти не змінюють, лише видають на неї права.

## Домовленості з іншими учасниками

| Що | Значення |
|---|---|
| База, схеми | `online_shop`; OLTP — `oltp`; DWH — `dwh` (таблиці створює учасник 4 від `postgres` або `admin`) |
| Сирі дані | `oltp.raw_transactions` — рядки обох CSV без змін (для перевірок якості в Spark і DWH) |
| Чисті дані | `oltp.invoices`, `oltp.invoice_lines` (без 34 335 точних дублікатів), `products`, `customers`, `countries`, `categories` |
| Формула доходу | **чистий дохід** = Σ quantity × unit_price за продажами (S, qty > 0) мінус повернення (C, qty < 0); ціна > 0; лише товарні категорії; без коригувань A; гості входять. Представлення `oltp.v_sales` |
| Контрольні значення | продажі 19 643 741,87; повернення −716 410,97; **чистий дохід 18 927 330,90 £**; 39 516 рахунків-продажів |
| Клієнт | `customer_id`; 23 % рядків без нього (гості) — у дохід входять, у клієнтську аналітику ні |
| Ролі | `admin` / `Admin_GP1`, `analyst` / `Analyst_GP1`, `etl_user` / `Etl_GP1` (навчальні паролі) |

| Роль | OLTP (`oltp`) | DWH (`dwh`) |
|---|---|---|
| admin | усі права | усі права, CREATE у схемі |
| analyst | SELECT чистих таблиць і представлень; без `raw_transactions`; у `category_rules` без стовпця `pattern` | SELECT |
| etl_user | SELECT усього, включно з `raw_transactions` | SELECT, INSERT, UPDATE; без DELETE, TRUNCATE, DROP, CREATE |

## Дані

Online Retail II, UCI Machine Learning Repository, <https://archive.ics.uci.edu/dataset/502/online+retail+ii>,
автор Daqing Chen, ліцензія CC BY 4.0. Реальні транзакції британського онлайн-магазину подарунків
з 01.12.2009 по 09.12.2011. Вихідний Excel має два аркуші, які перекриваються за 01–09.12.2010;
вони перетворені на два CSV (дати у форматі ISO), вміст рядків не змінено, перекриття збережено.
Копію взято з R-пакета `onlineretail2` (github.com/allanvc/onlineretail2), що містить ті самі 1 067 371 рядок. Довідники `countries.csv`, `categories.csv`, `category_rules.csv` створено в проєкті:
у вихідних даних категорій товарів немає.
