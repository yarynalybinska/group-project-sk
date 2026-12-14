
import os
import subprocess
from pathlib import Path

PGBIN = os.environ.get(
    "PGBIN",
    r"C:\Program Files\PostgreSQL\17\bin"
)

DATABASE = os.environ.get("PGDATABASE", "online_shop")

RAW_DIR = Path("02_Data_Lake/data/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)

exports = {
    "customers": "SELECT * FROM oltp.customers",
    "products": "SELECT * FROM oltp.products",
    "invoices": "SELECT * FROM oltp.invoices",
    "invoice_lines": "SELECT * FROM oltp.invoice_lines",
    "sales_detail": """
        SELECT
            i.invoice_no,
            i.customer_id,
            i.invoice_date,
            il.line_no,
            il.stock_code,
            il.quantity,
            il.unit_price,
            (il.quantity * il.unit_price) AS revenue
        FROM oltp.invoices i
        JOIN oltp.invoice_lines il
            ON i.invoice_no = il.invoice_no
        ORDER BY i.invoice_no, il.line_no
    """
}

for name, query in exports.items():
    output_file = RAW_DIR / f"{name}.csv"

    command = [
        str(Path(PGBIN) / "psql.exe"),
        "-h", os.environ.get("PGHOST", "localhost"),
        "-p", os.environ.get("PGPORT", "5432"),
        "-U", os.environ.get("PGUSER", "etl_user"),
        "-d", DATABASE,
        "-c",
        f"\\copy ({query}) TO '{output_file.as_posix()}' "
        "WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')"
    ]

    print(f"Exporting {name}...")

    subprocess.run(command, check=True)

    print(f"Saved: {output_file}")

print("All CSV exports completed successfully.")