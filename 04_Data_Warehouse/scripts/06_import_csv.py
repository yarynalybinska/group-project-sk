
# Participant 4: Data Warehouse
# Автоматизований ETL-процес завантаження даних у DWH

import uuid
import os
import csv
import getpass
from pathlib import Path

import psycopg2


# 1. Налаштування шляхів

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"

DATA_DIR = Path(
    os.environ.get(
        "DWH_INPUT_DIR",
        str(ROOT / "data" / "dwh_input")
    )
)


# 2. Підключення до PostgreSQL

def connect_db():
    password = os.environ.get("PGPASSWORD")

    if password is None:
        password = getpass.getpass("PostgreSQL password: ")

    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5432"),
        database=os.environ.get("PGDATABASE", "online_shop"),
        user=os.environ.get("PGUSER", "postgres"),
        password=password
    )


# 3. Виконання SQL-файлу

def execute_sql_file(cursor, filename):
    path = SCRIPTS_DIR / filename

    sql = path.read_text(encoding="utf-8-sig")
    cursor.execute(sql)


# 4. Завантаження CSV у staging

def load_csv(cursor, directory, table_name):
    files = sorted(directory.glob("part-*.csv"))

    if not files:
        raise FileNotFoundError(
            f"CSV files not found: {directory}"
        )

    # Отримання очікуваної структури таблиці

    cursor.execute(
        """
        SELECT attname
        FROM pg_attribute
        WHERE attrelid = %s::regclass
          AND attnum > 0
          AND NOT attisdropped
        ORDER BY attnum
        """,
        (f"pg_temp.{table_name}",)
    )

    expected_header = [row[0] for row in cursor.fetchall()]

    # Імпорт CSV-файлів

    for file in files:
        print(f"Importing: {file.name}")

        with file.open(
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as f:

            actual_header = next(csv.reader(f))

            if actual_header != expected_header:
                raise ValueError(
                    f"Unexpected CSV header: {file.name}"
                )

            f.seek(0)

            cursor.copy_expert(
                f"""
                COPY pg_temp.{table_name}
                FROM STDIN
                WITH (
                    FORMAT CSV,
                    HEADER TRUE,
                    DELIMITER ','
                )
                """,
                f
            )

    # Підрахунок завантажених записів

    cursor.execute(
        f"SELECT COUNT(*) FROM pg_temp.{table_name}"
    )

    return cursor.fetchone()[0]


# 5. Основний ETL-процес

def main():
    conn = None

    # Ідентифікатор запуску DWH

    run_id = (
        os.environ.get("PIPELINE_RUN_ID")
        or str(uuid.uuid4())
    )

    try:

        # 5.1. Підключення до бази даних

        print("Connecting to PostgreSQL...")

        conn = connect_db()

        with conn.cursor() as cursor:

            cursor.execute(
                "SELECT set_config('dwh.run_id', %s, true)",
                (run_id,)
            )

            print(f"\nDWH Run ID: {run_id}")

            # 5.2. Оновлення таблиць вимірів

            print("\nUpdating dimensions...")

            execute_sql_file(
                cursor,
                "02_load_dimensions.sql"
            )

            print("Dimensions updated successfully!")

            # 5.3. Синхронізація клієнтів за SCD Type 2

            print("\nSynchronizing customers (SCD Type 2)...")

            cursor.execute("""
                SELECT *
                FROM dwh.sync_customers_scd2()
            """)

            closed_versions, inserted_versions = cursor.fetchone()

            print(f"Closed versions: {closed_versions}")
            print(f"Inserted versions: {inserted_versions}")

            # 5.4. Створення staging-таблиць

            print("\nCreating staging tables...")

            execute_sql_file(
                cursor,
                "05_create_staging.sql"
            )

            # 5.5. Завантаження продажів та повернень

            print("\nLoading sales data...")

            sales_count = load_csv(
                cursor,
                DATA_DIR / "csv",
                "stg_sales"
            )

            # 5.6. Завантаження відхилених записів Spark

            print("\nLoading rejected data...")

            rejected_count = load_csv(
                cursor,
                DATA_DIR / "spark_rejected_csv",
                "stg_spark_rejected"
            )

            # 5.7. Перевірка унікальності ключів

            cursor.execute("""
                SELECT COUNT(DISTINCT sales_line_id)
                FROM stg_sales
            """)

            unique_count = cursor.fetchone()[0]

            print("\n--- IMPORT RESULTS ---")
            print(f"Sales rows: {sales_count}")
            print(f"Rejected rows: {rejected_count}")
            print(f"Unique sales keys: {unique_count}")
            print(f"Total rows: {sales_count + rejected_count}")

            # 5.8. Валідація завантажених даних

            print("\nValidating sales data...")

            execute_sql_file(
                cursor,
                "07_validate_data.sql"
            )

            cursor.execute("""
                SELECT
                    COUNT(*) AS total_rows,

                    COUNT(*) FILTER (
                        WHERE validation_error IS NULL
                    ) AS valid_rows,

                    COUNT(*) FILTER (
                        WHERE validation_error IS NOT NULL
                    ) AS invalid_rows

                FROM stg_validated
            """)

            total, valid, invalid = cursor.fetchone()

            print("\n--- VALIDATION RESULTS ---")
            print(f"Total rows: {total}")
            print(f"Valid rows: {valid}")
            print(f"Invalid rows: {invalid}")

            # Виведення причин відхилення

            if invalid > 0:

                cursor.execute("""
                    SELECT
                        validation_error,
                        COUNT(*)
                    FROM stg_validated
                    WHERE validation_error IS NOT NULL
                    GROUP BY validation_error
                    ORDER BY COUNT(*) DESC
                """)

                print("\nValidation errors:")

                for reason, count in cursor.fetchall():
                    print(f"{reason}: {count}")

            # 5.9. Завантаження таблиці фактів

            print("\nLoading sales_fact...")

            execute_sql_file(
                cursor,
                "08_load_facts.sql"
            )

            inserted_facts = cursor.rowcount

            # 5.10. Завантаження відхилених записів

            print("\nLoading rejected_rows...")

            execute_sql_file(
                cursor,
                "09_load_rejected.sql"
            )

            inserted_rejected = cursor.rowcount

            # 5.11. Перевірка кількості записів у DWH

            cursor.execute("""
                SELECT COUNT(*)
                FROM dwh.sales_fact
            """)

            total_facts = cursor.fetchone()[0]

            cursor.execute("""
                SELECT COUNT(*)
                FROM dwh.rejected_rows
            """)

            total_rejected = cursor.fetchone()[0]

            # 5.12. Виведення результатів завантаження

            print("\n--- DWH LOAD RESULTS ---")
            print(f"Inserted facts: {inserted_facts}")
            print(f"Inserted rejected: {inserted_rejected}")
            print(f"Total facts: {total_facts}")
            print(f"Total rejected: {total_rejected}")

            # 5.13. Збереження транзакції

            conn.commit()

            print("\nCSV import completed successfully!")

        # 5.14. Передача результатів оркестратору

        print("\n--- ORCHESTRATOR STATUS ---")
        print("DWH_STATUS=SUCCESS")
        print(f"DWH_RUN_ID={run_id}")
        print(f"ROWS_INSERTED={inserted_facts}")
        print(f"ROWS_REJECTED={inserted_rejected}")
        print(f"ROWS_PROCESSED={sales_count + rejected_count}")

        return 0

    # 6. Обробка помилок

    except Exception as error:

        if conn is not None:
            conn.rollback()

        print(f"\nERROR: {error}")
        print("DWH_STATUS=FAILED")
        print(f"DWH_RUN_ID={run_id}")

        return 1

    # 7. Закриття підключення

    finally:

        if conn is not None:
            conn.close()

            print("Database connection closed.")


# 8. Запуск ETL-процесу

if __name__ == "__main__":
    raise SystemExit(main())
