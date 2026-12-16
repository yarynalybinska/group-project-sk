"""
Крок 1. Batch-обробка: завантаження, класифікація рядків, перевірка якості,
дохід за місяцями та звірка з контрольними значеннями команди.
Запуск:  py 03_Spark\\scripts\\01_batch_processing.py
"""
from decimal import Decimal

from pyspark.sql import functions as F

import spark_common as C

TWO = Decimal("0.01")


def money(x):
    return Decimal(x or 0).quantize(TWO)


def main():
    spark = C.get_spark("01-batch")

    # ---- 1. Завантаження ----------------------------------------------------
    raw = C.load_raw(spark)
    print("Схема після підготовки:")
    raw.printSchema()

    flagged = C.add_quality_flags(raw).cache()      # cache: використовуємо кілька разів
    rows_in = flagged.count()

    # ---- 2. Перевірки якості -------------------------------------------------
    # 2a. унікальність ключа (invoice_no, line_no)
    dup_keys = rows_in - flagged.select("invoice_no", "line_no").distinct().count()
    # 2b. збіг власного розрахунку з доходом із SQL (стовпець revenue)
    mismatch = flagged.filter(
        F.abs(F.col("line_amount") - F.col("source_revenue").cast("decimal(18,4)")) > 0.005).count()
    # 2c. гості (інформація, не помилка)
    guests = flagged.filter(F.col("is_guest")).count()

    # ---- 3. Розділення на «йдуть у DWH» і «відхилені / виключені» -------------
    clean = flagged.filter(F.col("reject_type").isNull())
    rejected = flagged.filter(F.col("reject_type").isNotNull())
    rows_clean = clean.count()
    rows_rejected = rows_in - rows_clean
    reasons = {f'{r["reject_type"]}: {r["reject_reason"]}': r["count"]
               for r in rejected.groupBy("reject_type", "reject_reason").count().collect()}

    print(f"Рядків на вході:          {rows_in}")
    print(f"Йдуть у DWH (sale/return): {rows_clean}")
    print(f"Не йдуть у DWH:            {rows_rejected}")
    for k, v in sorted(reasons.items()):
        print(f"    {k}: {v}")
    print(f"Дублікатів ключа (invoice_no, line_no): {dup_keys}")
    print(f"Розбіжностей line_amount і revenue з SQL: {mismatch}")
    print(f"Рядків-гостей (customer_id NULL): {guests} (входять у дохід)")

    # ---- 4. Дохід за місяцями ------------------------------------------------
    is_sale = F.col("row_class") == "sale"
    is_ret = F.col("row_class") == "return"
    monthly = (
        clean.groupBy("order_month")
        .agg(
            F.round(F.sum("line_amount"), 2).alias("net_revenue"),
            F.round(F.sum(F.when(is_sale, F.col("line_amount"))), 2).alias("sales_gross"),
            F.round(F.sum(F.when(is_ret, F.col("line_amount"))), 2).alias("returns"),
            F.countDistinct(F.when(is_sale, F.col("invoice_no"))).alias("sales_invoices"),
            F.countDistinct(F.when(is_sale, F.col("customer_id"))).alias("customers"),
            F.count("*").alias("lines"),
        )
        .orderBy("order_month")
    )
    monthly.show(40, truncate=False)

    tot = clean.agg(
        F.sum("line_amount").alias("net"),
        F.sum(F.when(is_sale, F.col("line_amount"))).alias("sales"),
        F.sum(F.when(is_ret, F.col("line_amount"))).alias("returns"),
        F.countDistinct(F.when(is_sale, F.col("invoice_no"))).alias("inv"),
        F.countDistinct(F.when(is_sale, F.col("customer_id"))).alias("cust"),
    ).first()
    totals = {"net_revenue": money(tot["net"]), "sales": money(tot["sales"]),
              "returns": money(tot["returns"]), "sales_invoices": tot["inv"],
              "customers_sales": tot["cust"]}
    print("Підсумки:", totals)

    # ---- 5. Звірка з контрольними значеннями Учасника 1 ---------------------
    control_check, diffs = "SKIPPED", {}
    if C.CHECK_AGAINST_CONTROL:
        diffs = {k: (str(totals[k]), str(C.CONTROL[k])) for k in totals
                 if totals[k] != C.CONTROL[k]}
        if rows_in != C.CONTROL["rows_in"]:
            diffs["rows_in"] = (rows_in, C.CONTROL["rows_in"])
        control_check = "OK" if not diffs else "MISMATCH"
        print(f"Звірка з контрольними значеннями команди: {control_check} {diffs or ''}")

    # ---- 6. Збереження ------------------------------------------------------
    for p in (C.CLEAN_PATH, C.REJECTED_PATH, C.MONTHLY_PATH):
        C.reset_dir(p)
    clean.write.mode("overwrite").partitionBy("order_month").parquet(str(C.CLEAN_PATH))
    rejected.write.mode("overwrite").parquet(str(C.REJECTED_PATH))
    monthly.write.mode("overwrite").parquet(str(C.MONTHLY_PATH))
    (C.OUT_DIR / "batch").mkdir(parents=True, exist_ok=True)
    monthly.toPandas().to_csv(C.OUT_DIR / "batch" / "monthly_revenue.csv", index=False)

    C.update_manifest("batch", {
        "rows_in": rows_in, "rows_to_dwh": rows_clean, "rows_not_to_dwh": rows_rejected,
        "reasons": reasons, "duplicate_keys": dup_keys, "revenue_mismatch_rows": mismatch,
        "guest_rows": guests, "totals": totals,
        "control_check": control_check, "control_diffs": diffs,
        "months": monthly.count(),
    })
    spark.stop()
    if control_check == "MISMATCH" or dup_keys or mismatch:
        raise SystemExit("Перевірка якості не пройдена — див. вивід вище")


if __name__ == "__main__":
    main()
