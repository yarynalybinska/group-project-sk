"""
Крок 3. Spark Structured Streaming: tumbling window + watermark.
Запуск:  py 03_Spark\\scripts\\03_structured_streaming.py
"""
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

import spark_common as C

# У потоковому режимі схему треба вказувати ЯВНО (Spark не вгадує її сам).
SCHEMA = StructType([
    StructField("invoice_no", StringType()),
    StructField("stock_code", StringType()),
    StructField("customer_id", LongType()),
    StructField("quantity", LongType()),
    StructField("unit_price", DoubleType()),
    StructField("invoice_ts", StringType()),
])


def main():
    spark = C.get_spark("03-streaming")

    # повторний запуск = чистий старт
    C.reset_dir(C.STREAM_CKPT)
    C.reset_dir(C.STREAM_UPDATES)

    # ---- джерело: папка з JSON-файлами; 1 файл = 1 micro-batch ---------------
    events = (
        spark.readStream.schema(SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .json(str(C.STREAM_IN))
        .withColumn("event_time", F.to_timestamp("invoice_ts"))
        .withColumn("line_amount", F.col("quantity") * F.col("unit_price"))
    )

    # ---- tumbling window + watermark ----------------------------------------
    windowed = (
        events
        .withWatermark("event_time", C.WATERMARK_DELAY)
        .groupBy(F.window("event_time", C.WINDOW_DURATION))     # без slide = tumbling
        .agg(
            F.round(F.sum("line_amount"), 2).alias("revenue"),
            # countDistinct у streaming заборонений -> наближений підрахунок
            F.approx_count_distinct("invoice_no").alias("orders"),
            F.count("*").alias("lines"),
        )
        .select(F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "revenue", "orders", "lines")
    )

    # ---- приймач: у кожному micro-batch дописуємо оновлені вікна -------------
    def save_batch(batch_df, batch_id):
        n = batch_df.count()
        print(f"--- micro-batch {batch_id}: оновлено вікон: {n}")
        batch_df.orderBy("window_start").show(truncate=False)
        (batch_df.withColumn("batch_id", F.lit(batch_id))
                 .write.mode("append").parquet(str(C.STREAM_UPDATES)))

    query = (
        windowed.writeStream
        .outputMode("update")                       # віддаємо лише змінені вікна
        .foreachBatch(save_batch)
        .option("checkpointLocation", str(C.STREAM_CKPT))
        .trigger(availableNow=True)                 # обробити все наявне і завершитись
        .start()
    )
    query.awaitTermination()
    spark.stop()

    # ---- підсумок: останнє значення кожного вікна ---------------------------
    upd = pd.read_parquet(C.STREAM_UPDATES)
    final = (upd.sort_values("batch_id").groupby("window_start", as_index=False).last()
             .sort_values("window_start"))
    final.to_csv(C.STREAM_RESULT, index=False)
    print("Підсумок за вікнами:\n", final.to_string(index=False))

    # ---- контроль: що показали б усі рядки без watermark? -------------------
    src = pd.concat([pd.read_json(p, lines=True) for p in sorted(C.STREAM_IN.glob("*.json"))])
    src["event_time"] = pd.to_datetime(src["invoice_ts"])
    src["amount"] = src["quantity"] * src["unit_price"]
    expected = src["amount"].sum()
    streamed = final["revenue"].sum()
    dropped_late = round(expected - streamed, 2)
    print(f"Сума всіх вхідних подій: {expected:.2f}; у вікнах: {streamed:.2f}; "
          f"відкинуто як запізнілі: {dropped_late:.2f}")

    C.update_manifest("streaming", {
        "window": C.WINDOW_DURATION, "watermark": C.WATERMARK_DELAY,
        "windows_final": int(len(final)), "revenue_in_windows": round(float(streamed), 2),
        "revenue_dropped_as_late": dropped_late,
    })


if __name__ == "__main__":
    main()
