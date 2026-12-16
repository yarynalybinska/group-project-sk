"""
Крок 4. Підготовка даних для DWH (Учасник 4).
Передаємо ДЕТАЛЬНІ рядки продажів з ключами клієнта, товару й дати
(а не місячні агрегати) + окремо відхилені Spark-ом рядки з причинами.
Запуск:  py 03_Spark\\scripts\\04_export_for_dwh.py
"""
from pyspark.sql import functions as F

import spark_common as C


def main():
    spark = C.get_spark("04-export-dwh")
    clean = spark.read.parquet(str(C.CLEAN_PATH))
    rejected = spark.read.parquet(str(C.REJECTED_PATH))

    # Стабільний ключ рядка продажу: invoice_no + line_no (унікальність перевірено в кроці 1).
    # Він потрібен Учаснику 4 для ідемпотентного завантаження (ON CONFLICT).
    fact = (
        clean.withColumn("sales_line_id",
                         F.concat_ws("-", "invoice_no", F.col("line_no").cast("string")))
             .withColumn("run_id", F.lit(C.RUN_ID))
    )
    fact = fact.select(
        "sales_line_id", "invoice_no", "line_no", "customer_id", "is_guest", "stock_code",
        "category_id", "date_key", "invoice_ts", "quantity", "unit_price", "line_amount",
        "row_class", "is_return", "order_month", "run_id")

    C.reset_dir(C.DWH_INPUT_PATH)
    fact.write.mode("overwrite").partitionBy("order_month").parquet(str(C.DWH_INPUT_PATH))

    # CSV для швидкого COPY у PostgreSQL (один файл у папці .../csv)
    csv_dir = C.DWH_INPUT_PATH.parent / "csv"
    C.reset_dir(csv_dir)
    (fact.drop("order_month").coalesce(1)
         .write.mode("overwrite").option("header", True)
         .option("timestampFormat", "yyyy-MM-dd HH:mm:ss").csv(str(csv_dir)))

    # Відхилені Spark-ом рядки — Учасник 4 може додати їх у rejected_rows
    rej_dir = C.DWH_INPUT_PATH.parent / "spark_rejected_csv"
    C.reset_dir(rej_dir)
    (rejected.withColumn("run_id", F.lit(C.RUN_ID)).coalesce(1)
             .write.mode("overwrite").option("header", True)
             .option("timestampFormat", "yyyy-MM-dd HH:mm:ss").csv(str(rej_dir)))

    n_fact = fact.count()
    n_dup_keys = n_fact - fact.select("sales_line_id").distinct().count()
    print(f"Рядків для DWH: {n_fact}; дублікатів sales_line_id: {n_dup_keys}")
    assert n_dup_keys == 0, "sales_line_id має бути унікальним!"

    C.update_manifest("export_dwh", {
        "rows_for_dwh": n_fact, "rows_spark_rejected": rejected.count(),
        "unique_key": "sales_line_id", "parquet": str(C.DWH_INPUT_PATH), "csv_dir": str(csv_dir),
    })
    spark.stop()


if __name__ == "__main__":
    main()
