#!/usr/bin/env bash
# Учасник 1. Те саме, що run_all.cmd, для Linux/macOS (або Git Bash).
set -euo pipefail
cd "$(dirname "$0")"
PSQL=(psql -h "${PGHOST:-localhost}" -p "${PGPORT:-5432}" -U "${PGUSER:-postgres}" -v ON_ERROR_STOP=1 -X)
mkdir -p logs
"${PSQL[@]}" -d postgres -f scripts/00_create_database.sql > logs/00_create_database.log 2>&1
for s in 01_schema 02_load_data 03_data_quality 04_indexes 05_analytics 06_security 07_security_tests; do
  echo "[$s]"
  "${PSQL[@]}" -d online_shop -f "scripts/$s.sql" > "logs/$s.log" 2>&1 || { echo "ПОМИЛКА: $s (logs/$s.log)"; exit 1; }
done
echo "Готово"
