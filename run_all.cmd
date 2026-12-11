@echo off
REM Participant 1 (PostgreSQL, SQL, security): run all steps on Windows.
REM Usage:  run_all.cmd [postgres_password]
REM Optional environment variables: PGBIN, PGHOST, PGPORT.
REM Exit code 0 = success, otherwise a step failed (see the logs folder).
setlocal
chcp 65001 > nul
cd /d "%~dp0"
if "%PGBIN%"=="" set "PGBIN=C:\Program Files\PostgreSQL\16\bin"
if "%PGHOST%"=="" set "PGHOST=localhost"
if "%PGPORT%"=="" set "PGPORT=5432"
if not "%~1"=="" set "PGPASSWORD=%~1"
if not exist "%PGBIN%\psql.exe" (
    echo psql.exe not found in "%PGBIN%". Set PGBIN to your PostgreSQL bin folder.
    exit /b 2
)
if not exist logs mkdir logs

echo [00_create_database]
"%PGBIN%\psql.exe" -h %PGHOST% -p %PGPORT% -U postgres -X -v ON_ERROR_STOP=1 -d postgres -f scripts\00_create_database.sql > logs\00_create_database.log 2>&1
if errorlevel 1 (
    echo FAILED: 00_create_database. See logs\00_create_database.log
    exit /b 1
)
for %%S in (01_schema 02_load_data 03_data_quality 04_indexes 05_analytics 06_security 07_security_tests) do (
    echo [%%S]
    "%PGBIN%\psql.exe" -h %PGHOST% -p %PGPORT% -U postgres -X -v ON_ERROR_STOP=1 -d online_shop -f scripts\%%S.sql > logs\%%S.log 2>&1
    if errorlevel 1 (
        echo FAILED: %%S. See logs\%%S.log
        exit /b 1
    )
)
echo DONE. All steps succeeded. Results are in the logs folder.
exit /b 0
