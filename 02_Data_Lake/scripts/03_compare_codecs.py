
import os
import time
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Шлях до CSV
input_file = "02_Data_Lake/data/raw/sales_detail.csv"

# Читаємо дані
df = pd.read_csv(
    input_file,
    dtype={
        "invoice_no": "string",
        "stock_code": "string"
    },
    parse_dates=["invoice_date"]
)

# Перетворюємо DataFrame у таблицю PyArrow
table = pa.Table.from_pandas(df, preserve_index=False)

# Папка для тестових Parquet-файлів
output_dir = "02_Data_Lake/data/codec_test"
os.makedirs(output_dir, exist_ok=True)

# Розмір початкового CSV у МБ
csv_mb = os.path.getsize(input_file) / 1_000_000

# Кодеки для порівняння
codecs = {
    "none": None,
    "snappy": "snappy",
    "gzip": "gzip",
    "zstd": "zstd",
    "brotli": "brotli"
}

print("codec;size_mb;ratio_vs_csv;write_s;read_all_s;read_2cols_s")

for name, compression in codecs.items():
    path = os.path.join(output_dir, f"{name}.parquet")

    # Вимірюємо час запису
    start = time.perf_counter()
    pq.write_table(table, path, compression=compression)
    write_time = time.perf_counter() - start

    # Вимірюємо час читання всієї таблиці
    start = time.perf_counter()
    pq.read_table(path)
    read_all_time = time.perf_counter() - start

    # Вимірюємо час читання двох колонок
    start = time.perf_counter()
    pq.read_table(path, columns=["invoice_date", "quantity"])
    read_2cols_time = time.perf_counter() - start

    # Розмір Parquet
    size_mb = os.path.getsize(path) / 1_000_000

    # Коефіцієнт стиснення
    ratio = csv_mb / size_mb

    print(
        f"{name};{size_mb:.2f};{ratio:.2f};"
        f"{write_time:.2f};{read_all_time:.2f};"
        f"{read_2cols_time:.2f}"
    )
