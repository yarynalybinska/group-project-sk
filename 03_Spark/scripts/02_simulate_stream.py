"""
Крок 2. Імітація потоку нових замовлень.
Беремо останні STREAM_ORDERS замовлень з якісних даних і «викладаємо» їх у папку
stream/input як кілька JSON-файлів (пачок). Додатково підмішуємо кілька
ЗАПІЗНІЛИХ подій, щоб побачити роботу watermark.
Запуск:  py 03_Spark\\scripts\\02_simulate_stream.py [--delay 0]
"""
import argparse
import time

import pandas as pd
from pyspark.sql import functions as F

import spark_common as C


def main(delay: float):
    spark = C.get_spark("02-simulate-stream")
    clean = spark.read.parquet(str(C.CLEAN_PATH))

    # останні N замовлень за часом першого рядка
    last_orders = (
        clean.groupBy("invoice_no").agg(F.min("invoice_ts").alias("t"))
        .orderBy(F.col("t").desc()).limit(C.STREAM_ORDERS)
    )
    cols = ["invoice_no", "stock_code", "customer_id", "quantity", "unit_price", "invoice_ts"]
    sample = (
        clean.join(last_orders.select("invoice_no"), "invoice_no")
        .select(*cols)
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("invoice_ts", F.date_format("invoice_ts", "yyyy-MM-dd HH:mm:ss"))
        .toPandas()
    )
    spark.stop()

    sample = sample.sort_values("invoice_ts").reset_index(drop=True)
    sample["customer_id"] = sample["customer_id"].astype("Int64")   # гості -> null, без ".0"

    # --- запізнілі події: копії перших рядків, але «зі старою» датою ---------
    late = sample.head(C.STREAM_LATE_ROWS).copy()
    late["invoice_ts"] = (pd.to_datetime(late["invoice_ts"]) - pd.Timedelta(days=5)) \
        .dt.strftime("%Y-%m-%d %H:%M:%S")
    late["invoice_no"] = "LATE-" + late["invoice_no"].astype(str)

    # --- нарізка на пачки, запізнілі — в останню -----------------------------
    C.reset_dir(C.STREAM_IN)
    C.STREAM_IN.mkdir(parents=True, exist_ok=True)
    chunk = -(-len(sample) // C.STREAM_FILES)         # ділення з округленням вгору
    n_files = 0
    for i in range(C.STREAM_FILES):
        part = sample.iloc[i * chunk:(i + 1) * chunk]
        if i == C.STREAM_FILES - 1:
            part = pd.concat([part, late], ignore_index=True)
        if part.empty:
            continue
        part.to_json(C.STREAM_IN / f"batch_{i + 1:04d}.json", orient="records", lines=True)
        n_files += 1
        print(f"Записано batch_{i + 1:04d}.json: {len(part)} рядків")
        if delay:
            time.sleep(delay)         # імітація «живого» надходження

    C.update_manifest("stream_simulation", {
        "files": n_files, "rows_regular": len(sample), "rows_late": len(late),
    })


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--delay", type=float, default=0, help="пауза між файлами, сек")
    main(ap.parse_args().delay)
