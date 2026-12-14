
import os
import shutil
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

input_file = "02_Data_Lake/data/raw/sales_detail.csv"

df = pd.read_csv(
    input_file,
    dtype={
        "invoice_no": "string",
        "stock_code": "string"
    },
    parse_dates=["invoice_date"]
)

df["order_month"] = df["invoice_date"].dt.strftime("%Y-%m")

output_dir = "02_Data_Lake/data/lake/sales_detail"

# Remove previous Parquet data to prevent duplicates
if os.path.exists(output_dir):
    shutil.rmtree(output_dir)

os.makedirs(output_dir, exist_ok=True)

table = pa.Table.from_pandas(df, preserve_index=False)

pq.write_to_dataset(
    table,
    root_path=output_dir,
    partition_cols=["order_month"],
    compression="zstd"
)

print(f"ROWS={len(df)}")
print(f"Parquet saved to: {output_dir}")
