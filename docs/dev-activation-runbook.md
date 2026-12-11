# Development activation runbook

This runbook takes the pipeline from tested code to its first load in `autorizacoes_dev`. Steps 1–4 write nothing to PostgreSQL. Steps 5 and 6 write to `autorizacoes_dev` only, and run only after the owner authorizes them. The first load is a single test reference date. The 2025 annual load waits for a separate authorization after this check.

## What the migration creates

`sql/migrations/001_bronze_and_audit.sql`, applied by `migrate.py`:

| Object | Purpose |
|---|---|
| `public.schema_migrations` | Created by `migrate.py`. One row per applied migration. |
| Schema `audit` | Pipeline run metadata. |
| `audit.batch_loads` | One row per load attempt: batch, Airflow run, code revision, hashes, declared and loaded totals, status, error, and timing. |
| Schema `bronze` | Landed batches as typed rows. |
| `bronze.authorization_records` | One row per record of the landed JSON, keyed by `(batch_id, record_number)`, linked to the audit row that wrote it. |

The migration only uses `CREATE ... IF NOT EXISTS` and `COMMENT`. It does not alter or drop anything, and it does not touch `public` tables other than `schema_migrations`. Publication statuses for the quality stage, such as pending review, will come in a later migration.

## 1. Airflow environment (no database writes)

In Ubuntu (WSL):

```bash
~/.venvs/airflow/bin/pip install "psycopg[binary]==3.3.10"
export AIRFLOW_HOME="$HOME/.local/share/autorizacoes-airflow"
ln -s /mnt/c/Projetos/Pipeline/dags "$AIRFLOW_HOME/dags"
```

The configured `dags_folder` is `$AIRFLOW_HOME/dags`, so the link exposes this repository's DAGs. Start Airflow with the landing directory it should read:

```bash
export AUTH_LANDING_DIR=/mnt/c/Projetos/Pipeline/landing
airflow standalone
```

## 2. Database connection (no database writes)

The owner creates the Airflow connection, so the password never appears in a command history shared with others or in Git:

| Field | Value |
|---|---|
| Connection ID | `authorization_pipeline_dev` |
| Type | Postgres |
| Host / port | `127.0.0.1` / `5432` |
| Schema | `autorizacoes_dev` |
| Login / password | Entered by the owner |

## 3. API trigger settings (no database writes)

In the PowerShell window that runs the API, before starting it:

```powershell
$env:AUTH_LANDING_DIR = 'C:\Projetos\Pipeline\landing'
$env:AIRFLOW_API_URL = 'http://127.0.0.1:8080'
$env:AIRFLOW_API_USERNAME = 'admin'
$env:AIRFLOW_API_PASSWORD = '<from simple_auth_manager_passwords.json.generated>'
& .\.venv\Scripts\python.exe -m uvicorn ingestion_api:app --host 127.0.0.1 --port 8000
```

## 4. Pre-flight checks (read-only)

- The DAG `authorization_batch_bronze` appears in the Airflow UI without import errors.
- `SELECT current_database();` through the connection returns `autorizacoes_dev`.
- `SELECT schema_name FROM information_schema.schemata WHERE schema_name IN ('audit', 'bronze');` returns nothing in both `autorizacoes_dev` and `autorizacoes_prod`.

## 5. Apply the migration (writes to `autorizacoes_dev`, needs authorization)

In PowerShell at the repository root, with the password in `$env:PGPASSWORD` or a pgpass file set by the owner:

```powershell
& .\.venv\Scripts\python.exe migrate.py --database-url 'postgresql://<user>@127.0.0.1:5432/autorizacoes_dev' --expect-database autorizacoes_dev
```

`migrate.py` stops before any DDL if the connection points at another database. Expected output: `Applied: 001_bronze_and_audit`.

## 6. Load one test reference date (writes to `autorizacoes_dev`, needs authorization)

Use **2025-01-02**, a regular Thursday inside the 2025 history. The annual load will later reload it in place, which also exercises reprocessing.

```powershell
$out = Join-Path $env:TEMP ('pipeline-input-' + [guid]::NewGuid())
& .\.venv\Scripts\python.exe generator.py --start 2025-01-02 --output $out
$file = Join-Path $out 'authorizations-2025-01-02.json'
curl.exe -s -H 'Content-Type: application/json' --data-binary "@$file" 'http://127.0.0.1:8000/batches'
```

Expected receipt: `"status": "landed"` and `"pipeline_trigger": "triggered"`.

## 7. Verify the first run

| Check | Expected |
|---|---|
| Airflow run `authorizations-2025-01-02__<hash prefix>` | Success, with one task `load_bronze`. |
| `SELECT status, content_sha256, declared_row_count, loaded_row_count, declared_authorization_count, loaded_authorization_count, code_revision FROM audit.batch_loads;` | One row, `loaded`, hash equal to the receipt, declared totals equal to loaded totals, revision equal to the deployed commit. |
| `SELECT count(*), sum(authorization_count), sum(authorized_amount_cents), count(DISTINCT load_id) FROM bronze.authorization_records WHERE batch_id = 'authorizations-2025-01-02';` | Row count and authorization total equal to the manifest, the amount equal to the file's sum, one load. |
| `SELECT count(*) - count(DISTINCT (hour, brand, response_code)) FROM bronze.authorization_records WHERE batch_id = 'authorizations-2025-01-02';` | `0`: the declared grain is unique. |
| Send the same file again | HTTP 200, `already_landed`, `already_triggered`. No new Airflow run and no new audit row. |
| Trigger the DAG manually in the UI with the same `batch_id` | A second `loaded` audit row. Bronze still has the same row count, now linked to the new load. |
| Read-only check in `autorizacoes_prod` | Still no `audit` or `bronze` schema. |

## Rollback (development only)

```sql
DROP SCHEMA bronze CASCADE;
DROP SCHEMA audit CASCADE;
DELETE FROM public.schema_migrations WHERE version = '001_bronze_and_audit';
```
