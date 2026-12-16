# 03_Spark — Apache Spark та обробка даних (Учасник 3)

## Що робить ця частина
| Крок | Скрипт | Результат |
|---|---|---|
| 1 | `01_batch_processing.py` | завантаження Parquet, класифікація рядків, перевірка якості, дохід за місяцями, звірка з контрольними значеннями |
| 2 | `02_simulate_stream.py` | імітація потоку нових замовлень (JSON-файли) |
| 3 | `03_structured_streaming.py` | Structured Streaming: tumbling window + watermark |
| 4 | `04_export_for_dwh.py` | детальні рядки продажів для DWH + рядки, що не пішли в DWH |
| — | `run_spark_pipeline.py` | запуск усіх кроків однією командою (для оркестратора) |

Усі налаштування (шляхи, назви стовпців, вікно, watermark, контрольні значення) — у `scripts/spark_common.py`.

## Вхід
* `02_Data_Lake/data/lake/sales_detail` (Parquet, партиції `order_month`): `invoice_no, customer_id, invoice_date, line_no, stock_code, quantity, unit_price, revenue`.
* Довідники: `02_Data_Lake/data/raw/products.csv` (код товару → `category_id`) і `data/categories.csv` (`is_product`).

## Формула доходу (погоджена, Учасник 1)
Чистий дохід = продажі (рахунок не C/A, `quantity > 0`) + повернення (рахунок C, `quantity < 0`), де `line_amount = quantity * unit_price`,
`unit_price > 0`, код належить товарній категорії (`is_product = true`). Гості (`customer_id IS NULL`) входять у дохід.

Рядки, що не відповідають формулі, не губляться, а потрапляють у `rejected` з типом і причиною:
| reject_type | reject_reason | Рядків |
|---|---|---|
| EXCLUDED | adjustment invoice (A) | 6 |
| EXCLUDED | non-product code (services, fees, postage) | 5 780 |
| EXCLUDED | unit_price <= 0 | 6 014 |
| INVALID | NULL у ключових полях, quantity = 0 | 0 |

Результат на справжніх даних: 1 033 036 → 1 021 236 рядків у DWH; продажі 19 643 741.87; повернення −716 410.97;
**чистий дохід 18 927 330.90**; 39 516 рахунків-продажів; 5 852 клієнти — збігається з контрольними значеннями.

## Вихід (`03_Spark/data/`)
* `batch/monthly_revenue.csv` — дохід за місяцями;
* `clean/sales_clean`, `rejected/spark_rejected` — Parquet;
* `dwh_input/csv` і `dwh_input/sales_detail_for_dwh` — рядки для Учасника 4;
* `dwh_input/spark_rejected_csv` — рядки, що не пішли в DWH, з `reject_type`, `reject_reason`, `run_id`;
* `stream/stream_window_revenue.csv` — результат streaming;
* `spark_manifest.json` — підсумок запуску (кількості, перевірки, `run_id`).
Приклади результатів лежать у `data/results_sample/`.

## Інтерфейс для DWH (Учасник 4)
Поля `sales_detail_for_dwh`: `sales_line_id` (унікальний ключ `invoice_no-line_no` для `ON CONFLICT`), `invoice_no`, `line_no`,
`customer_id` (NULL для гостей) і `is_guest`, `stock_code`, `category_id`, `date_key` (yyyymmdd), `invoice_ts`, `quantity`,
`unit_price`, `line_amount`, `row_class` (`sale`/`return`), `is_return`, `run_id`.
Для гостей у `dim_customer` потрібен окремий член виміру «Гість».

## Запуск
Вимоги: Python 3.10+, Java 17 (JDK), `py -m pip install -r 03_Spark\requirements.txt`.

    py 03_Spark\scripts\run_spark_pipeline.py

Код завершення 0 — успіх, 1 — помилка. Останній рядок виводу: `ROWS_PROCESSED=<N>`.
Ідентифікатор запуску береться зі змінної `PIPELINE_RUN_ID` (її задає оркестратор Учасника 2).
Google Colab: `notebooks/spark_batch_streaming.ipynb`.

## Підключення до оркестратора (пропозиція для Учасника 2)
У `Orchestration/run_pipeline.py`: додати крок і підрахунок рядків.

    {"name": "spark_processing", "script": "03_Spark/scripts/run_spark_pipeline.py", "type": "python"},

    def get_spark_rows():
        path = ROOT / "03_Spark/data/spark_manifest.json"
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)["steps"]["export_dwh"]["rows_for_dwh"]

    # у run_pipeline.main():  elif name == "spark_processing": rows = get_spark_rows()

## .gitignore (рекомендація)
`03_Spark/data/clean/`, `03_Spark/data/dwh_input/`, `03_Spark/data/stream/checkpoint/`, `03_Spark/data/stream/window_updates/`, `__pycache__/`
