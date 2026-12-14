\# Data Lake



\## 1. Призначення



Компонент Data Lake реалізує експорт даних із PostgreSQL у CSV, перетворення даних у Parquet, місячне партиціювання та створення маніфесту набору даних.



Компонент розроблений у межах групового проєкту з дисципліни «Сховища, канали передачі та обробки даних».



\## 2. Структура



```text

02\_Data\_Lake/

├── data/

│   ├── raw/

│   │   ├── customers.csv

│   │   ├── products.csv

│   │   ├── invoices.csv

│   │   ├── invoice\_lines.csv

│   │   └── sales\_detail.csv

│   ├── lake/

│   │   └── sales\_detail/

│   │       └── order\_month=YYYY-MM/

│   ├── codec\_test/

│   │   ├── none.parquet

│   │   ├── snappy.parquet

│   │   ├── gzip.parquet

│   │   ├── zstd.parquet

│   │   └── brotli.parquet

│   └── manifest.json

└── scripts/

&#x20;   ├── 01\_export\_to\_csv.py

&#x20;   ├── 02\_to\_parquet.py

&#x20;   ├── 03\_compare\_codecs.py

&#x20;   └── 04\_create\_manifest.py

```



\## 3. Опис скриптів



\- `01\_export\_to\_csv.py` — експортує дані з PostgreSQL у CSV.

\- `02\_to\_parquet.py` — перетворює `sales\_detail.csv` у Parquet із місячним партиціюванням.

\- `03\_compare\_codecs.py` — порівнює алгоритми стиснення Parquet.

\- `04\_create\_manifest.py` — створює `manifest.json` з інформацією про набір даних і запуск pipeline.



\## 4. Формат і партиціювання



Основний набір даних — `sales\_detail`.



Формат зберігання: Apache Parquet.



Партиціювання виконується за полем `order\_month` у форматі `YYYY-MM`.



Для стиснення використовується ZSTD.



\## 5. Порівняння стиснення



Було протестовано п'ять варіантів:



\- NONE

\- SNAPPY

\- GZIP

\- ZSTD

\- BROTLI



ZSTD обрано як компроміс між розміром файлів і швидкістю запису та читання.



\## 6. Результати



За результатами перевірки:



\- Кількість рядків `sales\_detail`: 1 033 036.

\- Кількість місячних партицій: 25.

\- Період даних: грудень 2009 — грудень 2011.

\- Формат зберігання: Parquet.

\- Алгоритм стиснення: ZSTD.



\## 7. Запуск



Із кореневої папки проєкту:



```cmd

py 02\_Data\_Lake\\scripts\\01\_export\_to\_csv.py

py 02\_Data\_Lake\\scripts\\02\_to\_parquet.py

py 02\_Data\_Lake\\scripts\\03\_compare\_codecs.py

py 02\_Data\_Lake\\scripts\\04\_create\_manifest.py

```



Для створення маніфесту під час окремого запуску потрібно задати `PIPELINE\_RUN\_ID`.



У загальному процесі ці кроки запускаються через `Orchestration/run\_pipeline.py`.



\## 8. Залежності



Python-бібліотеки:



\- pandas

\- pyarrow

\- psycopg2



Також потрібне підключення до PostgreSQL та налаштований доступ користувача `etl\_user`.
