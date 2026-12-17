# Participant 4: Data Warehouse
# 11_test_validation.py
# Тестування механізму відхилення некоректних записів

from pathlib import Path
from getpass import getpass

import psycopg2


SCRIPTS_DIR = Path(__file__).resolve().parent
RUN_ID = "test_validation"

EXPECTED_RESULTS = {
    "TEST001-1": "Invalid unit_price",
    "TEST002-1": "Invalid quantity",
    "TEST003-1": "Customer not found",
    "TEST004-1": "Product not found",
    "TEST005-1": "Revenue mismatch",
    "TEST006-1": None,
}


def execute_sql_file(cursor, filename):
    """Виконання SQL-файлу."""
    sql = (SCRIPTS_DIR / filename).read_text(
        encoding="utf-8-sig"
    )
    cursor.execute(sql)
    print(f"Executed: {filename}")


def main():
    connection = None

    try:
        print("Connecting to PostgreSQL...")

        connection = psycopg2.connect(
            host="localhost",
            port=5432,
            database="online_shop",
            user="postgres",
            password=getpass("PostgreSQL password: ")
        )

        connection.autocommit = False

        with connection.cursor() as cursor:

            # 1. Встановлення ідентифікатора запуску
            cursor.execute(
                "SELECT set_config('dwh.run_id', %s, true);",
                (RUN_ID,)
            )

            # Перевірка відсутності старих тестових записів
            cursor.execute("""
                SELECT
                    (SELECT COUNT(*)
                     FROM dwh.sales_fact
                     WHERE run_id = %s
                        OR sales_line_id = ANY(%s))
                    +
                    (SELECT COUNT(*)
                     FROM dwh.rejected_rows
                     WHERE run_id = %s
                        OR sales_line_id = ANY(%s));
            """, (
                RUN_ID, list(EXPECTED_RESULTS),
                RUN_ID, list(EXPECTED_RESULTS)
            ))

            if cursor.fetchone()[0] != 0:
                raise RuntimeError(
                    "Previous test records already exist."
                )

            # 2. Створення проміжних таблиць
            execute_sql_file(
                cursor, "05_create_staging.sql"
            )

            # 3. Додавання тестових записів
            execute_sql_file(
                cursor, "10_test_validation.sql"
            )

            # 4. Валідація тестових записів
            execute_sql_file(
                cursor, "07_validate_data.sql"
            )

            # 5. Перевірка результатів валідації
            cursor.execute("""
                SELECT
                    sales_line_id,
                    validation_error
                FROM stg_validated
                ORDER BY sales_line_id;
            """)

            results = cursor.fetchall()

            print("\n--- VALIDATION RESULTS ---")

            passed = 0

            for sales_id, error in results:
                expected = EXPECTED_RESULTS.get(sales_id)

                success = (
                    sales_id in EXPECTED_RESULTS
                    and error == expected
                )

                status = "PASS" if success else "FAIL"

                if success:
                    passed += 1

                print(
                    f"{sales_id}: "
                    f"{error or 'VALID'} -> {status}"
                )

            # 6. Завантаження коректних записів
            execute_sql_file(
                cursor, "08_load_facts.sql"
            )

            # 7. Завантаження відхилених записів
            execute_sql_file(
                cursor, "09_load_rejected.sql"
            )

            # 8. Перевірка таблиці фактів
            cursor.execute("""
                SELECT sales_line_id
                FROM dwh.sales_fact
                WHERE run_id = %s
                ORDER BY sales_line_id;
            """, (RUN_ID,))

            fact_rows = cursor.fetchall()

            # 9. Перевірка таблиці відхилених записів
            cursor.execute("""
                SELECT
                    sales_line_id,
                    reject_reason
                FROM dwh.rejected_rows
                WHERE run_id = %s
                  AND source_stage = 'DWH'
                  AND reject_type = 'INVALID'
                ORDER BY sales_line_id;
            """, (RUN_ID,))

            rejected_rows = cursor.fetchall()

            print("\n--- REJECTED RECORDS ---")

            for sales_id, reason in rejected_rows:
                print(f"{sales_id}: {reason}")

            print("\n--- TEST SUMMARY ---")
            print(f"Total test rows: {len(results)}")
            print(f"Passed validation tests: {passed}")
            print(f"Inserted into sales_fact: {len(fact_rows)}")
            print(f"Inserted into rejected_rows: {len(rejected_rows)}")

            expected_rejected = sorted(
                (sales_id, reason)
                for sales_id, reason in EXPECTED_RESULTS.items()
                if reason is not None
            )

            # 10. Загальний результат тестування
            if (
                len(results) == 6
                and passed == 6
                and dict(results) == EXPECTED_RESULTS
                and fact_rows == [("TEST006-1",)]
                and rejected_rows == expected_rejected
            ):
                print("\nTEST STATUS: PASSED")
                return 0

            print("\nTEST STATUS: FAILED")
            return 1

    except Exception as error:
        print(f"\nERROR: {error}")
        return 1

    finally:
        if connection is not None:
            # Скасування всіх тестових змін
            connection.rollback()
            print("\nTest changes rolled back.")

            connection.close()
            print("Database connection closed.")


if __name__ == "__main__":
    raise SystemExit(main())