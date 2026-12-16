"""
spark_common.py — спільні налаштування й функції для частини Учасника 3 (Apache Spark).

ВСІ параметри, які можуть відрізнятися від домовленостей команди
(назви стовпців, шляхи, контрольна сума доходу, вікно й watermark),
зібрані ТУТ, у верхній частині файлу. Решту коду чіпати не треба.
"""
import json
import os
import shutil
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

# ============================================================================
# 1. ШЛЯХИ
# ============================================================================
# ROOT — коренева папка репозиторію (group-project-sk).
# Якщо запускаєте не з репозиторію (наприклад, у Google Colab) — задайте
# змінну середовища PROJECT_ROOT.
if "PROJECT_ROOT" in os.environ:
    ROOT = Path(os.environ["PROJECT_ROOT"])
else:
    _here = Path(__file__).resolve()
    ROOT = _here.parents[2] if len(_here.parents) > 2 else _here.parent

# Parquet-набір Учасника 2 (партиції order_month, кодек ZSTD)
LAKE_PATH = Path(os.environ.get(
    "LAKE_PATH", ROOT / "02_Data_Lake" / "data" / "lake" / "sales_detail"))

# Довідники (малі CSV): потрібні, щоб знати, які коди є товарами (is_product)
PRODUCTS_CSV = Path(os.environ.get(
    "PRODUCTS_CSV", ROOT / "02_Data_Lake" / "data" / "raw" / "products.csv"))
CATEGORIES_CSV = Path(os.environ.get(
    "CATEGORIES_CSV", ROOT / "data" / "categories.csv"))

# Куди Spark записує свої результати
OUT_DIR = Path(os.environ.get("SPARK_OUT", ROOT / "03_Spark" / "data"))
CLEAN_PATH = OUT_DIR / "clean" / "sales_clean"             # якісні рядки (Parquet)
REJECTED_PATH = OUT_DIR / "rejected" / "spark_rejected"    # відхилені Spark-ом
MONTHLY_PATH = OUT_DIR / "batch" / "monthly_revenue"       # дохід за місяцями
DWH_INPUT_PATH = OUT_DIR / "dwh_input" / "sales_detail_for_dwh"
STREAM_IN = OUT_DIR / "stream" / "input"                   # «нові замовлення» (JSON)
STREAM_CKPT = OUT_DIR / "stream" / "checkpoint"            # службова папка Spark
STREAM_UPDATES = OUT_DIR / "stream" / "window_updates"     # журнал оновлень вікон
STREAM_RESULT = OUT_DIR / "stream" / "stream_window_revenue.csv"
MANIFEST_PATH = OUT_DIR / "spark_manifest.json"            # підсумок для оркестратора

# ============================================================================
# 2. НАЗВИ СТОВПЦІВ
# ============================================================================
# ліворуч — ВНУТРІШНЯ назва (її використовує код),
# праворуч — РЕАЛЬНА назва у sales_detail (Parquet Учасника 2).
# Після df.printSchema() виправте праві частини, якщо вони відрізняються.
SOURCE_COLS = {
    "invoice_no":     "invoice_no",     # номер рахунку (C... = повернення, A... = коригування)
    "line_no":        "line_no",        # номер рядка в рахунку
    "stock_code":     "stock_code",     # код товару  -> ключ dim_product
    "customer_id":    "customer_id",    # код клієнта -> dim_customer (NULL = гість)
    "quantity":       "quantity",       # кількість (від'ємна = повернення)
    "unit_price":     "unit_price",     # ціна за одиницю
    "invoice_ts":     "invoice_date",   # дата й час рахунку
    "source_revenue": "revenue",        # дохід, порахований в SQL (для звірки)
}

# ============================================================================
# 3. ПОГОДЖЕНА З КОМАНДОЮ ФОРМУЛА ДОХОДУ ТА КОНТРОЛЬНІ ЗНАЧЕННЯ
# ============================================================================
# ПОГОДЖЕНА ФОРМУЛА (README репозиторію, Учасник 1):
#   чистий дохід = Σ quantity × unit_price за продажами (рахунок не C/A, quantity > 0)
#                  мінус повернення (рахунок C, quantity < 0);
#   лише unit_price > 0; лише товарні категорії (is_product = true); гості входять.
CONTROL = {
    "rows_in":         1_033_036,
    "sales":           Decimal("19643741.87"),
    "returns":         Decimal("-716410.97"),
    "net_revenue":     Decimal("18927330.90"),
    "sales_invoices":  39_516,
    "customers_sales": 5_852,
}
CHECK_AGAINST_CONTROL = os.environ.get("CHECK_AGAINST_CONTROL", "1") == "1"

# ============================================================================
# 4. STREAMING
# ============================================================================
WINDOW_DURATION = "1 day"      # tumbling window: вікна не перетинаються
WATERMARK_DELAY = "1 day"      # як довго чекаємо на «запізнілі» події
STREAM_ORDERS = 300            # скільки замовлень імітуємо
STREAM_FILES = 8               # на скільки «пачок» ділимо потік
STREAM_LATE_ROWS = 5           # скільки навмисно запізнілих рядків додати

# ============================================================================
# 5. RUN_ID
# ============================================================================
# Оркестратор Учасника 2 передає ідентифікатор через PIPELINE_RUN_ID.
# Коли запускаємо вручну — створюємо власний.
RUN_ID = (os.environ.get("PIPELINE_RUN_ID") or os.environ.get("RUN_ID")
          or datetime.now().strftime("manual_%Y%m%d_%H%M%S"))


# ============================================================================
# ФУНКЦІЇ
# ============================================================================
def get_spark(app_name: str) -> SparkSession:
    """Створює локальну Spark-сесію (працює і на ПК, і в Google Colab)."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")   # однаковий час усюди
        .config("spark.sql.shuffle.partitions", "8")   # для локальних даних 200 — забагато
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_raw(spark: SparkSession):
    """
    Читає Parquet Data Lake, перейменовує стовпці на внутрішні назви,
    приводить типи, додає категорію/ознаку товару та похідні поля.
    """
    df = spark.read.parquet(str(LAKE_PATH))

    # 1) перейменування: реальна назва -> внутрішня
    for internal, source in SOURCE_COLS.items():
        if source in df.columns and source != internal:
            df = df.withColumnRenamed(source, internal)
    missing = [c for c in SOURCE_COLS if c not in df.columns]
    if missing:
        raise ValueError(
            f"У Parquet немає стовпців {missing}. Перевірте SOURCE_COLS у spark_common.py. "
            f"Реальні стовпці: {df.columns}")

    # 2) типи
    df = (
        df.withColumn("invoice_no", F.col("invoice_no").cast("string"))
          .withColumn("line_no", F.col("line_no").cast("int"))
          .withColumn("stock_code", F.col("stock_code").cast("string"))
          .withColumn("customer_id", F.col("customer_id").cast("long"))   # double -> long
          .withColumn("quantity", F.col("quantity").cast("int"))
          .withColumn("unit_price", F.col("unit_price").cast("decimal(18,4)"))
          .withColumn("invoice_ts", F.col("invoice_ts").cast("timestamp"))
    )

    # 3) довідники: category_id та is_product для кожного коду товару
    products = (spark.read.option("header", True).csv(str(PRODUCTS_CSV))
                .select(F.col("stock_code").cast("string").alias("stock_code"),
                        F.col("category_id").cast("int").alias("category_id")))
    categories = (spark.read.option("header", True).csv(str(CATEGORIES_CSV))
                  .select(F.col("category_id").cast("int").alias("category_id"),
                          (F.lower(F.col("is_product")) == "true").alias("is_product")))
    prod_dim = products.join(categories, "category_id", "left")
    df = df.join(F.broadcast(prod_dim), "stock_code", "left")
    df = df.withColumn("is_product", F.coalesce(F.col("is_product"), F.lit(False)))

    # 4) похідні поля
    df = (
        df.withColumn("line_amount",
                      (F.col("quantity") * F.col("unit_price")).cast("decimal(18,4)"))
          .withColumn("order_month", F.date_format("invoice_ts", "yyyy-MM"))
          .withColumn("date_key", F.date_format("invoice_ts", "yyyyMMdd").cast("int"))
          .withColumn("invoice_prefix", F.substring("invoice_no", 1, 1))
          .withColumn("is_guest", F.col("customer_id").isNull())
    )
    return df


def add_quality_flags(df):
    """
    Класифікує кожен рядок. Додає стовпці:
      reject_type   : 'INVALID' (помилка даних) | 'EXCLUDED' (не входить у дохід за
                      погодженою формулою) | NULL (рядок іде у DWH)
      reject_reason : текст причини
      row_class     : 'sale' | 'return' | NULL
    Спрацьовує ПЕРША підходяща умова. Гості (customer_id IS NULL) — НЕ помилка.
    """
    pre, q, price = F.col("invoice_prefix"), F.col("quantity"), F.col("unit_price")

    invalid = (
        F.when(F.col("invoice_no").isNull(), "invoice_no is NULL")
         .when(F.col("line_no").isNull(), "line_no is NULL")
         .when(F.col("stock_code").isNull(), "stock_code is NULL")
         .when(F.col("invoice_ts").isNull(), "invoice_ts is NULL or invalid")
         .when(q.isNull() | (q == 0), "quantity is NULL or 0")
         .when(price.isNull(), "unit_price is NULL")
    )
    excluded = (
        F.when(pre == "A", "adjustment invoice (A): bad debt")
         .when(price <= 0, "unit_price <= 0 (write-off / adjustment)")
         .when(~F.col("is_product"), "non-product code (services, fees, postage)")
         .when((q < 0) & (pre != "C"), "negative quantity outside return invoice")
         .when((q > 0) & (pre == "C"), "positive quantity in return invoice")
    )
    df = (
        df.withColumn("_invalid", invalid)
          .withColumn("_excluded", excluded)
          .withColumn("reject_type",
                      F.when(F.col("_invalid").isNotNull(), "INVALID")
                       .when(F.col("_excluded").isNotNull(), "EXCLUDED"))
          .withColumn("reject_reason", F.coalesce("_invalid", "_excluded"))
          .withColumn("row_class",
                      F.when(F.col("reject_type").isNotNull(), F.lit(None).cast("string"))
                       .when(q > 0, "sale").otherwise("return"))
          .withColumn("is_return", F.col("row_class") == "return")
          .drop("_invalid", "_excluded")
    )
    return df


def write_json(path: Path, data: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2, default=str)


def update_manifest(step: str, info: dict):
    """Дописує інформацію про крок у spark_manifest.json."""
    data = {"run_id": RUN_ID, "steps": {}}
    if MANIFEST_PATH.exists():
        with open(MANIFEST_PATH, encoding="utf-8") as f:
            old = json.load(f)
        if old.get("run_id") == RUN_ID:      # той самий запуск — доповнюємо
            data = old
    data["steps"][step] = info
    data["updated_at"] = datetime.now().isoformat(timespec="seconds")
    write_json(MANIFEST_PATH, data)


def reset_dir(path: Path):
    """Видаляє папку (якщо є) — щоб повторний запуск був ідемпотентним."""
    if path.exists():
        shutil.rmtree(path)
