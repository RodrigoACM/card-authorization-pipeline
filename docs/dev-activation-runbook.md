# Development activation runbook

This runbook takes the pipeline from tested code to its first load in `autorizacoes_dev`. Steps 1–4 write nothing to PostgreSQL. Steps 5 and 6 write to `autorizacoes_dev` only, and run only after the owner authorizes them. The first load is a single test reference date. The 2026 annual load waits for a separate authorization after this check.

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

## 0. Command-line tools (no database writes)

The verification queries in this runbook use `psql`. Install the PostgreSQL client in Ubuntu (WSL) once:

```bash
sudo apt update && sudo apt install -y postgresql-client
psql --version
```

It reads the same `~/.pgpass` as dbt, so `psql -h 127.0.0.1 -U postgres -d autorizacoes_dev` needs no password prompt.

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
export AIRFLOW__CORE__LOAD_EXAMPLES=False   # hide Airflow's example and tutorial DAGs
airflow standalone
```

With `AIRFLOW__CORE__LOAD_EXAMPLES=False`, the UI lists only this project's DAGs. Example DAGs registered by an earlier start stay in the metadata database until they are deleted:

```bash
for dag in $(airflow dags list -o plain 2>/dev/null | awk 'NR>1 {print $1}' | grep -v '^authorization_'); do
  airflow dags delete "$dag" -y
done
```

This deletes only the run history of those example DAGs; the project's DAGs all start with `authorization_`.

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

Use **2026-01-02**, a regular Friday inside the 2026 history. The annual load will later reload it in place, which also exercises reprocessing.

```powershell
$out = Join-Path $env:TEMP ('pipeline-input-' + [guid]::NewGuid())
& .\.venv\Scripts\python.exe generator.py --start 2026-01-02 --output $out
$file = Join-Path $out 'authorizations-2026-01-02.json'
curl.exe -s -H 'Content-Type: application/json' --data-binary "@$file" 'http://127.0.0.1:8000/batches'
```

Expected receipt: `"status": "landed"` and `"pipeline_trigger": "triggered"`.

## 7. Verify the first run

| Check | Expected |
|---|---|
| Airflow run `authorizations-2026-01-02__<hash prefix>` | Success, with one task `load_bronze`. |
| `SELECT status, content_sha256, declared_row_count, loaded_row_count, declared_authorization_count, loaded_authorization_count, code_revision FROM audit.batch_loads;` | One row, `loaded`, hash equal to the receipt, declared totals equal to loaded totals, revision equal to the deployed commit. |
| `SELECT count(*), sum(authorization_count), sum(requested_amount_cents), count(DISTINCT load_id) FROM bronze.authorization_records WHERE batch_id = 'authorizations-2026-01-02';` | Row count and authorization total equal to the manifest, the amount equal to the file's sum, one load. |
| `SELECT count(*) - count(DISTINCT (hour, brand, response_code)) FROM bronze.authorization_records WHERE batch_id = 'authorizations-2026-01-02';` | `0`: the declared grain is unique. |
| Send the same file again | HTTP 200, `already_landed`, `already_triggered`. No new Airflow run and no new audit row. |
| Trigger the DAG manually in the UI with the same `batch_id` | A second `loaded` audit row. Bronze still has the same row count, now linked to the new load. |
| Read-only check in `autorizacoes_prod` | Still no `audit` or `bronze` schema. |

## Rollback (development only)

```sql
DROP SCHEMA bronze CASCADE;
DROP SCHEMA audit CASCADE;
DELETE FROM public.schema_migrations WHERE version = '001_bronze_and_audit';
```

# Stored credentials

`migrate.py`, `backfill_quality.py`, and dbt connect through libpq, which reads passwords from `~/.pgpass`. Create it once in WSL, so no command asks for the password. The file stays in your home directory, outside the repository, and only your user can read it:

```bash
cat > ~/.pgpass <<'PGPASS'
127.0.0.1:5432:autorizacoes_dev:postgres:<password>
PGPASS
chmod 600 ~/.pgpass
```

Replace `<password>` with the real one. libpq ignores the file unless its mode is `600`. Each line is `host:port:database:user:password`. Add a line for `autorizacoes_prod` only when promoting to production. Airflow keeps its own copy of the password in the `authorization_pipeline_dev` connection.

# Quality and Silver activation

These steps add the Silver stage to the development environment. Steps Q1–Q3 write nothing to PostgreSQL. Steps Q4 and Q5 write to `autorizacoes_dev` only, and run only after the owner authorizes them.

## Q1. dbt environment (no database writes)

dbt 1.11 does not run on Python 3.14, which recent Ubuntu releases ship. [uv](https://docs.astral.sh/uv/) creates the environment on Python 3.13 without touching the system Python:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
source ~/.local/bin/env
uv venv --python 3.13 ~/.venvs/dbt
uv pip install --python ~/.venvs/dbt/bin/python -r /mnt/c/Projetos/Pipeline/requirements-dbt.txt
~/.venvs/dbt/bin/dbt --version
```

## Q2. Test SMTP inbox (no database writes)

Install [Mailpit](https://mailpit.axllent.org/docs/install/) in WSL and start it in its own terminal, bound to the IPv4 loopback:

```bash
mailpit --listen 127.0.0.1:8025 --smtp 127.0.0.1:1025
```

SMTP listens on `127.0.0.1:1025` and the inbox opens at `http://127.0.0.1:8025`, from WSL and from the Windows browser. Keep the terminal open: the inbox exists only while Mailpit runs, and emails sent while it is down are lost (the quality decision is still recorded).

Give the addresses explicitly. Mailpit is written in Go, where the default bind and `0.0.0.0` open an IPv6 dual-stack socket (`*:8025` in `ss -ltn`). With WSL mirrored networking, connections to `127.0.0.1` do not reach that socket, so both the browser and the pipeline's SMTP client get "connection refused". Check with `ss -ltn | grep -E '8025|1025'`: both lines must show `127.0.0.1`.

## Q3. Airflow settings (no database writes)

In the shell that starts Airflow, in addition to `AUTH_LANDING_DIR`:

```bash
export AUTH_DBT_BIN="$HOME/.venvs/dbt/bin/dbt"
export AUTH_SMTP_HOST=127.0.0.1 AUTH_SMTP_PORT=1025
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

Check that `authorization_batch_bronze` shows four tasks and `authorization_arrival_check` appears, both without import errors. Pause `authorization_arrival_check` until step Q5 is verified.

## Q4. Apply migration 003 (writes to `autorizacoes_dev`, needs authorization)

```powershell
& .\.venv\Scripts\python.exe migrate.py --database-url 'postgresql://<user>@127.0.0.1:5432/autorizacoes_dev' --expect-database autorizacoes_dev
```

Expected output: `Applied: 003_quality_and_arrival_audit`. It creates the `silver` and `reference` schemas and the tables `audit.batch_quality_results` and `audit.arrival_checks`. It changes no existing table.

## Q5. First Silver build (writes to `autorizacoes_dev`, needs authorization)

Run one manual build over the 2026 history already in Bronze. With [stored credentials](#stored-credentials), no variable is needed:

```bash
~/.venvs/dbt/bin/dbt build --project-dir /mnt/c/Projetos/Pipeline/dbt --profiles-dir /mnt/c/Projetos/Pipeline/dbt
```

| Check | Expected |
|---|---|
| dbt summary | `ERROR=0`. A `WARN` from `batch_quality_has_all_24_hours` lists batches with missing hours. |
| `SELECT quality_status, count(*) FROM silver.batch_quality GROUP BY 1;` | 365 batches, all `valid`, unless a failure scenario was loaded on purpose. |
| `SELECT count(*), sum(authorization_count) FROM silver.authorizations;` | Equal to Bronze for the valid batches. |
| `SELECT reference_date, holiday_name, comparison_group FROM silver.calendar_days WHERE is_holiday AND calendar_year = 2026;` | Ten rows, including Good Friday on 2026-04-03. |
| Trigger `authorization_batch_bronze` for one date in the UI | Four successful tasks (after migration 004, the two review tasks show as skipped) and one `accepted` row in `audit.batch_quality_results`. |
| Trigger `authorization_arrival_check` with `reference_date` 2026-12-31 | One `complete` row in `audit.arrival_checks` and no email. |

## Q6. Record quality decisions for the existing history (writes to `autorizacoes_dev`, needs authorization)

Batches loaded before this stage have no row in `audit.batch_quality_results`, so the arrival check would report them as `not_loaded`. After step Q5, `backfill_quality.py` records the decision that `silver.batch_quality` holds for each of them, with the DAG ID `quality_backfill`. It changes nothing else, refuses any database other than `--expect-database`, and skips loads that already have a decision. Without `--apply` it only counts.

```bash
~/.venvs/airflow/bin/python backfill_quality.py --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" --expect-database autorizacoes_dev
~/.venvs/airflow/bin/python backfill_quality.py --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" --expect-database autorizacoes_dev --apply
```

Expected: `Dry run: 365 loads have no quality decision`, then `Recorded 365 accepted, 0 rejected, and 0 pending review decisions.` A second run records nothing.

### Rollback (development only)

```sql
DROP SCHEMA silver CASCADE;
DROP SCHEMA reference CASCADE;
DROP TABLE audit.arrival_checks, audit.batch_quality_results;
DELETE FROM public.schema_migrations WHERE version = '003_quality_and_arrival_audit';
```

# Low-volume review activation

These steps add the manual review of low-volume batches. Step V1 writes nothing to PostgreSQL. Steps V2 and V3 write to `autorizacoes_dev` only, and run only after the owner authorizes them.

## V1. Airflow version and DAG (no database writes)

The review uses Airflow's human-in-the-loop operator, available from Airflow 3.1. Check the version and that the DAG imports:

```bash
~/.venvs/airflow/bin/airflow version
~/.venvs/airflow/bin/airflow dags list-import-errors
```

`authorization_batch_bronze` now shows six tasks: `load_bronze`, `build_silver`, `evaluate_quality`, `review_low_volume`, `record_review`, and `ready_for_publication`.

## V2. Apply migration 004 (writes to `autorizacoes_dev`, needs authorization)

```bash
~/.venvs/airflow/bin/python migrate.py --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" --expect-database autorizacoes_dev
```

Expected output: `Applied: 004_low_volume_review`. It widens the allowed outcomes of `audit.batch_quality_results` and `audit.arrival_checks` to include `pending_review`, adds five nullable volume columns to `audit.batch_quality_results`, and creates `audit.batch_reviews`. Existing rows are unchanged.

## V3. Verify with one low-volume date (writes to `autorizacoes_dev`, needs authorization)

Use a Monday of the 2027 demo, such as **2027-01-11**, so the 2026 Mondays form its baseline. Generate it with `--scenario low_volume` and send it through the API, as in step 6.

| Check | Expected |
|---|---|
| Airflow run | `evaluate_quality` succeeds, `review_low_volume` shows **Awaiting input**. |
| Mailpit inbox | "Pending review" email with the volume, the expected volume, about 28%, and the review link. |
| `SELECT outcome, rejection_reasons, total_volume, expected_volume, volume_ratio, baseline_days FROM audit.batch_quality_results WHERE batch_id = 'authorizations-2027-01-11' ORDER BY result_id;` | One `pending_review` row with `{low_volume}`, eight comparable days, and a ratio near 0.28. |
| Required Action tab: **Reject**, then trigger the DAG again for the same batch and **Approve** | One `audit.batch_reviews` row per answer. The latest decision is `accepted`, and only the approved run reaches `ready_for_publication`. |

### Rollback (development only)

```sql
DROP TABLE audit.batch_reviews;
DELETE FROM audit.arrival_checks WHERE outcome = 'pending_review';
DELETE FROM audit.batch_quality_results WHERE outcome = 'pending_review';
ALTER TABLE audit.batch_quality_results DROP CONSTRAINT batch_quality_results_outcome_check,
    ADD CONSTRAINT batch_quality_results_outcome_check CHECK (outcome IN ('accepted', 'rejected')),
    DROP COLUMN total_volume, DROP COLUMN expected_volume, DROP COLUMN volume_ratio,
    DROP COLUMN baseline_days, DROP COLUMN comparison_group;
ALTER TABLE audit.arrival_checks DROP CONSTRAINT arrival_checks_outcome_check,
    ADD CONSTRAINT arrival_checks_outcome_check CHECK (outcome IN ('complete', 'missing', 'not_loaded', 'rejected', 'incomplete'));
DELETE FROM public.schema_migrations WHERE version = '004_low_volume_review';
```

# Gold and decline-rate alert activation

These steps publish the 2026 history to Gold and turn on the decline-rate alert. Step G1 writes nothing to PostgreSQL. Steps G2 to G4 write to `autorizacoes_dev` only, and run only after the owner authorizes them. See [Gold data model and decline-rate alert](gold-data-model.md).

## G1. Code and DAG (no database writes)

Update the local clone to the merged `develop`, restart `airflow standalone` with the same settings as step Q3, and check:

```bash
export AIRFLOW_HOME="$HOME/.local/share/autorizacoes-airflow"
~/.venvs/airflow/bin/airflow dags list-import-errors
```

`authorization_batch_bronze` now shows seven tasks; the new one, `publish_gold`, follows `ready_for_publication`.

## G2. Apply migration 005 (writes to `autorizacoes_dev`, needs authorization)

```bash
~/.venvs/airflow/bin/python migrate.py --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" --expect-database autorizacoes_dev
```

Expected output: `Applied: 005_gold_publication`. It creates the `gold` schema and the table `audit.batch_publications`. It changes no existing table.

## G3. First Silver and Gold build (writes to `autorizacoes_dev`, needs authorization)

One full build loads the two new seeds (`card_brands`, `alert_rules`), rebuilds Silver, and publishes the accepted history to Gold:

```bash
~/.venvs/dbt/bin/dbt build --project-dir /mnt/c/Projetos/Pipeline/dbt --profiles-dir /mnt/c/Projetos/Pipeline/dbt
```

| Check | Expected |
|---|---|
| dbt summary | `ERROR=0`. |
| `SELECT count(*), min(reference_date), max(reference_date) FROM gold.fct_daily_authorizations;` | 365 days, 2026-01-01 to 2026-12-31. The rejected 2027-01-11 test batch is not there. |
| `SELECT decline_rule_version, count(*), bool_or(is_decline_alert) FROM gold.fct_daily_authorizations GROUP BY 1;` | `decline_rate_v1`, 365, `false`. |
| `SELECT reference_date, report_title FROM gold.rpt_report_context;` | 2026-12-31, without "Possible authorization issue". |
| `SELECT count(*) FROM gold.rpt_hourly_72h;` | 576: 72 hours × 2 brands × 4 variants. |
| `SELECT calendar_date, total_count, previous_year_total_count, projected_total_count FROM gold.rpt_month_daily ORDER BY 1;` | 31 days of December 2026. No previous year (2025 is not loaded), so no projection yet. |

## G4. Verify one publication through Airflow (writes to `autorizacoes_dev`, needs authorization)

Trigger `authorization_batch_bronze` in the UI with `batch_id` `authorizations-2026-12-31`, a file already in the landing directory. It reloads the same day.

| Check | Expected |
|---|---|
| Airflow run | `publish_gold` succeeds; the review tasks show as skipped. |
| `SELECT batch_id, decline_rule_version, decline_rate_threshold, is_decline_alert, alert_status FROM audit.batch_publications;` | One row: `decline_rate_v1`, `0.7000`, `false`, `not_needed`. |
| Mailpit inbox | No new email. |

The alert email itself appears during the demo, when a February 2027 day with about 65% declines is published (`--scenario high_declines`). A January 2027 day with the same rate is published without an alert.

## G5. Reload Black Friday 2026 (writes to `autorizacoes_dev`, needs authorization)

The generator now gives Black Friday (2026-11-27), its Saturday and Sunday, and Cyber Monday (2026-11-30) their own volume. The four files already landed were generated before that, and the API refuses a different file for the same batch ID (HTTP 409). Move the old files aside, then send the new ones; each reload replaces the day in Bronze, Silver, and Gold.

```bash
cd /mnt/c/Projetos/Pipeline
mkdir -p landing-replaced && mv landing/authorizations-2026-11-2{7,8,9}.json landing/authorizations-2026-11-30.json landing-replaced/
out=$(mktemp -d)
~/.venvs/airflow/bin/python generator.py --start 2026-11-27 --end 2026-11-30 --output "$out"
for f in "$out"/*.json; do curl -s -H 'Content-Type: application/json' --data-binary "@$f" http://127.0.0.1:8000/batches; echo; done
```

Use the landing directory that `AUTH_LANDING_DIR` points to, if it is not `landing/`.

| Check | Expected |
|---|---|
| `SELECT reference_date, calendar_event, total_count FROM gold.rpt_daily_summary WHERE reference_date BETWEEN '2026-11-20' AND '2026-11-30' ORDER BY 1;` | Black Friday about 40% above 2026-11-20, its Saturday above 2026-11-21, Cyber Monday above 2026-11-23. |

### Rollback (development only)

```sql
DROP SCHEMA gold CASCADE;
DROP TABLE audit.batch_publications;
DELETE FROM public.schema_migrations WHERE version = '005_gold_publication';
```
