"""
Автоматизований запуск усієї Spark-частини однією командою (для оркестратора Учасника 2).

    py 03_Spark\\scripts\\run_spark_pipeline.py

RUN_ID береться зі змінної середовища (її передає оркестратор) або створюється сам.
Код завершення: 0 — усе добре; 1 — помилка (оркестратор має зупинити залежні кроки).
Останній рядок виводу — ROWS_PROCESSED=<кількість> для запису в dwh.etl_log.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import spark_common as C   # noqa: E402

STEPS = [
    ("batch", "01_batch_processing.py"),
    ("stream_simulation", "02_simulate_stream.py"),
    ("streaming", "03_structured_streaming.py"),
    ("export_dwh", "04_export_for_dwh.py"),
]


def main() -> int:
    print(f"=== Spark pipeline, RUN_ID={C.RUN_ID} ===")
    if C.MANIFEST_PATH.exists():
        C.MANIFEST_PATH.unlink()          # свіжий маніфест для цього запуску
    env_run_id = C.RUN_ID

    for name, script in STEPS:
        t0 = time.time()
        print(f"\n>>> {name}: {script}")
        result = subprocess.run([sys.executable, str(HERE / script)],
                                env={**os.environ, "RUN_ID": env_run_id})
        dt = time.time() - t0
        if result.returncode != 0:
            print(f"!!! Крок {name} ЗАВЕРШИВСЯ ПОМИЛКОЮ (код {result.returncode}, {dt:.0f} с)")
            return 1
        print(f"<<< {name}: OK ({dt:.0f} с)")

    with open(C.MANIFEST_PATH, encoding="utf-8") as f:
        manifest = json.load(f)
    rows = manifest["steps"]["export_dwh"]["rows_for_dwh"]
    print("\nSpark pipeline DONE. All steps succeeded.")
    print(f"ROWS_PROCESSED={rows}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
