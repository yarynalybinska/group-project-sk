
import subprocess
import uuid
import time
import os
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
PYTHON = "py"

PGBIN = os.environ.get(
    "PGBIN",
    r"C:\Program Files\PostgreSQL\17\bin"
)
DATABASE = os.environ.get("PGDATABASE", "online_shop")

RUN_ID = str(uuid.uuid4())

STEPS = [
        {
        "name": "export_to_csv",
        "script": "02_Data_Lake/scripts/01_export_to_csv.py",
        "type": "python"
    },
    {
        "name": "csv_to_parquet",
        "script": "02_Data_Lake/scripts/02_to_parquet.py",
        "type": "python"
    },
    {
        "name": "create_manifest",
        "script": "02_Data_Lake/scripts/04_create_manifest.py",
        "type": "python"
    }
]


def db(sql):
    subprocess.run(
        [
            str(Path(PGBIN) / "psql.exe"),
            "-h", os.environ.get("PGHOST", "localhost"),
            "-p", os.environ.get("PGPORT", "5432"),
            "-U", os.environ.get("PGUSER", "etl_user"),
            "-d", DATABASE,
            "-v", "ON_ERROR_STOP=1",
            "-c", sql
        ],
        cwd=ROOT,
        check=True
    )


def log_start(name, number):
    sql = f"""
    INSERT INTO dwh.etl_log
        (run_id, step_no, step_name, status)
    VALUES
        ('{RUN_ID}', {number}, '{name}', 'RUNNING');
    """
    db(sql)


def log_finish(name, status, rows=None, error=None):
    rows_sql = str(rows) if rows is not None else "NULL"

    if error:
        error = str(error).replace("'", "''")
        error_sql = f"'{error}'"
    else:
        error_sql = "NULL"

    sql = f"""
    UPDATE dwh.etl_log
    SET finished_at = now(),
        status = '{status}',
        rows_processed = {rows_sql},
        error_message = {error_sql}
    WHERE run_id = '{RUN_ID}'
      AND step_name = '{name}';
    """
    db(sql)


def get_csv_rows():
    path = ROOT / "02_Data_Lake/data/raw/sales_detail.csv"
    return len(pd.read_csv(
        path,
        usecols=["invoice_no"],
        dtype={"invoice_no": "string"}
    ))


def get_sales_rows():
    path = ROOT / "02_Data_Lake/data/lake/sales_detail"
    return pq.read_table(path).num_rows


def get_manifest_rows():
    import json

    path = ROOT / "02_Data_Lake/data/manifest.json"

    with open(path, "r", encoding="utf-8") as file:
        manifest = json.load(file)

    return manifest["datasets"][0]["rows"]


def run_step(step, env):
    script_path = ROOT / step["script"]

    if step["type"] == "cmd":
        subprocess.run(
            ["cmd", "/c", str(script_path)],
            cwd=ROOT,
            env=env,
            check=True
        )
    else:
        subprocess.run(
            [PYTHON, str(script_path)],
            cwd=ROOT,
            env=env,
            check=True
        )


def main():
    print(f"Pipeline run: {RUN_ID}")

    env = os.environ.copy()
    env["PIPELINE_RUN_ID"] = RUN_ID
    env["PGBIN"] = PGBIN
    env["PGDATABASE"] = DATABASE
    env["PGUSER"] = "etl_user"

    for number, step in enumerate(STEPS, start=1):
        name = step["name"]
        print(f"\nStarting: {name}")

        start_time = time.time()
        log_start(name, number)

        try:
            run_step(step, env)

            if name == "export_to_csv":
                rows = get_csv_rows()
            elif name == "csv_to_parquet":
                rows = get_sales_rows()
            elif name == "create_manifest":
                rows = get_manifest_rows()
            else:
                rows = None

            log_finish(name, "SUCCESS", rows=rows)

            print(
                f"Completed: {name}; "
                f"rows={rows}; "
                f"duration={time.time() - start_time:.2f}s"
            )

        except Exception as exc:
            log_finish(name, "FAILED", error=str(exc))
            print(f"Pipeline stopped: {name} failed.")
            raise

    print("\nPipeline completed successfully!")
    print(f"RUN_ID: {RUN_ID}")


if __name__ == "__main__":
    main()
