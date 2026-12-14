
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

data_dir = Path("02_Data_Lake/data")
lake_path = data_dir / "lake/sales_detail"

if not lake_path.exists():
    raise FileNotFoundError(f"Data Lake not found: {lake_path}")

rows = pq.read_table(lake_path).num_rows

# Use the same RUN_ID as the orchestrator
run_id = os.environ.get("PIPELINE_RUN_ID")

if not run_id:
    raise ValueError("PIPELINE_RUN_ID is not set")

manifest = {
    "run_id": run_id,
    "created_at": datetime.now(timezone.utc).isoformat(),
    "codec": "zstd",
    "datasets": [
        {
            "name": "sales_detail",
            "path": "lake/sales_detail",
            "rows": rows,
            "partition": "order_month"
        }
    ]
}

manifest_path = data_dir / "manifest.json"

with open(manifest_path, "w", encoding="utf-8") as file:
    json.dump(manifest, file, ensure_ascii=False, indent=4)

print("Manifest created successfully!")
print(f"Rows: {rows}")
print(f"File: {manifest_path}")
print(f"Run ID: {run_id}")
