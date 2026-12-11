# Data quality and Silver

This stage turns each Bronze batch into standardized Silver rows, runs the critical dbt tests, quarantines invalid batches, and decides whether a batch can be published. A separate daily check confirms that the previous day (D−1) arrived complete. All data is fictional.

```text
authorization_batch_bronze (triggered per batch)
  load_bronze ──► build_silver (dbt build) ──► evaluate_quality ──► ready_for_publication
       │                 │                          │                    (Gold, next stage)
       │                 │                          ├─► audit.batch_quality_results
       │                 │                          └─► "Rejected load" email when rejected
       │                 └─► reference.*, silver.*  + critical tests
       └─► audit.batch_loads, bronze.authorization_records

authorization_arrival_check (07:00 São Paulo, daily)
  check_previous_day ──► audit.arrival_checks ──► "Late or incomplete batch" email when not complete
```

## Load quality versus business anomalies

The [business rules](business-rules.md) separate two kinds of problems:

| Problem | Where it is caught | Effect |
|---|---|---|
| File breaks the contract, or its hash differs from the trigger | `load_bronze` | Rejected at once, no retries. Bronze keeps its previous rows. "Rejected load" email. |
| Bronze does not reconcile with the manifest, or a record is invalid (for example an approved group with a zero amount) | `silver.batch_quality` | The whole batch goes to quarantine and is rejected. "Rejected load" email. |
| A critical dbt test fails | `build_silver` | The run stops without retries, nothing is published. "Permanent failure" email. |
| Transient error, such as a lost database connection | Any task | Retried three times with exponential backoff (1, 2, 4 minutes). "Permanent failure" email only after the last attempt. |
| Missing hours in an otherwise valid batch | `silver.batch_quality` and a dbt test with `warn` severity | Accepted and published. Reported as missing data, never as zero volume. |
| Decline spike in valid data | `silver.daily_summary.decline_rate` | Never rejected. The threshold alert comes with the versioned rules in a later stage. |
| D−1 missing, not loaded, rejected, or incomplete | `authorization_arrival_check` | Recorded and emailed. |

## dbt project

The project lives in [`dbt/`](../dbt). It reads `bronze.authorization_records` and `audit.batch_loads` and builds into two schemas:

| Object | Kind | Purpose |
|---|---|---|
| `reference.response_codes` | Seed | Fictional response code, description, and the status it implies. |
| `reference.card_variants` | Seed | Variant and its report label (`BLK/INF` for Black/Infinite). |
| `reference.holidays` | Seed | 2026 holidays, including Good Friday on April 3, and the 2027 demo holidays, including Carnival on February 8 and 9. |
| `silver.calendar_days` | Table | One row per day of 2026 and 2027: weekday, holiday, business day, comparison group (Sundays and holidays together), and calendar events (Christmas Eve, the Saturday before Mother's Day). |
| `silver.authorizations` | Table | Every record of the valid batches, with response description, variant label, authorized, declined, and timeout amounts, average request, and calendar attributes. Grain: date × hour × brand × variant × response code. |
| `silver.authorization_quarantine` | Table | Every record of the invalid batches, with its own reasons, or `batch_rejected` when the record itself is fine. |
| `silver.batch_quality` | Table | One row per batch: declared and loaded totals, Silver and quarantined rows, hours present, missing hours, rejection reasons, and `quality_status` (`valid` or `invalid`). |
| `silver.daily_summary` | Table | Daily totals, approval rate, decline rate, timeout rate, average ticket, and calendar attributes of the valid batches. |

`decline_rate = declined / (approved + declined)`. Timeouts are reported separately in `timeout_rate`.

### Record checks

A record is invalid when any of these holds. One invalid record rejects its batch.

| Reason | Check |
|---|---|
| `unsupported_format_version` | The row came from a file other than contract v2. |
| `reference_date_mismatch` | The batch ID does not match the reference date. |
| `invalid_hour`, `unknown_brand`, `unknown_card_variant`, `unknown_response_code` | The value is outside the reference data. |
| `status_mismatch` | The status differs from the one the response code implies. |
| `non_positive_count`, `invalid_amount` | Missing or negative count or amounts. |
| `approved_zero_amount` | An approved group with a zero requested amount. |
| `inconsistent_max_amount` | The largest request exceeds the group total or falls below its average. |
| `duplicate_grain` | The same date, hour, brand, variant, and response code appear twice in the batch. |

Batch-level reasons: `manifest_mismatch` (Bronze rows, authorizations, or hash differ from the audited manifest), `load_not_recorded`, and `mixed_loads`.

### Critical tests

Every test has `error` severity and the `critical` tag, except the missing-hour check, which warns. The main ones:

- Unique grain and unique `(batch_id, record_number)` in Silver; unique batch in `batch_quality`; unique day in the calendar and summary.
- Not-null keys, accepted values for brand, status, and hour, and relationships to the response code, variant, and calendar reference data.
- Approved amounts above zero, the largest request within the group total, and amounts by status adding up to the requested amount.
- `assert_silver_and_quarantine_reconcile_with_bronze`: every Bronze record is in Silver or in quarantine, never both, never neither.
- `assert_valid_batches_match_manifest`: Silver totals of each valid batch equal the manifest recorded by its load.
- `assert_holiday_calendar`: ten holidays in 2026, Good Friday, and Carnival 2027.

dbt refuses to run unless the target database is `autorizacoes_dev`, `autorizacoes_prod`, or the CI database (`allowed_databases` in `dbt_project.yml`).

## Audit tables

`sql/migrations/003_quality_and_arrival_audit.sql` creates the `silver` and `reference` schemas and two audit tables.

**`audit.batch_quality_results`**: one row per quality decision, linked to the Bronze load. Columns: `load_id`, `batch_id`, `reference_date`, `outcome` (`accepted` or `rejected`), `quarantined_row_count`, `rejection_reasons`, `decline_rate`, `dag_id`, `dag_run_id`, `code_revision`, `checked_at`.

Loads that predate this stage get their decision from `backfill_quality.py`, recorded with the DAG ID `quality_backfill` (runbook step Q6).

**`audit.arrival_checks`**: one row per D−1 check. `outcome` is `complete`, `incomplete`, `rejected`, `not_loaded`, or `missing`, with a `detail` sentence.

## Emails

`notifications.py` sends plain-text emails to a local test SMTP server with a capture inbox, such as [Mailpit](https://mailpit.axllent.org/) (SMTP on port 1025, inbox at `http://127.0.0.1:8025`). Each email states the reference date, the batch ID, the status, and the action taken.

| Setting | Default |
|---|---|
| `AUTH_SMTP_HOST` / `AUTH_SMTP_PORT` | `127.0.0.1` / `1025` |
| `AUTH_ALERT_FROM` | `pipeline@authorizations.test` |
| `AUTH_ALERT_TO` | `operations@authorizations.test` (comma-separated list) |

An email that cannot be sent is logged and never hides the original failure or undoes a quality decision.

## Running dbt

Airflow runs `dbt build` from the `build_silver` task with a PostgreSQL advisory lock, so concurrent batch runs never rebuild Silver at the same time. The connection comes from the same Airflow connection as Bronze. dbt needs its own virtual environment, because its dependencies conflict with Airflow's. dbt 1.11 supports Python up to 3.13, so create it with [uv](https://docs.astral.sh/uv/) on Python 3.13:

```bash
uv venv --python 3.13 ~/.venvs/dbt
uv pip install --python ~/.venvs/dbt/bin/python -r requirements-dbt.txt
export AUTH_DBT_BIN="$HOME/.venvs/dbt/bin/dbt"   # in the shell that starts Airflow
```

To run dbt by hand, store the password once in a [password file](https://www.postgresql.org/docs/current/libpq-pgpass.html), as in [stored credentials](dev-activation-runbook.md#stored-credentials). `dbt/profiles.yml` then needs no variables: it defaults to `autorizacoes_dev` as `postgres` on `127.0.0.1:5432`, and an unset password lets libpq read `~/.pgpass`.

```bash
~/.venvs/dbt/bin/dbt build --project-dir dbt --profiles-dir dbt
```

To target another user, port, or database, set `AUTH_DB_USER`, `AUTH_DB_PORT`, or `AUTH_DB_NAME`. `DBT_ENV_SECRET_AUTH_DB_PASSWORD`, used by Airflow, takes precedence over the password file. dbt masks it in its logs.

## Tests

| Test file | Runs where | Covers |
|---|---|---|
| `test_notifications.py` | Everywhere | Email content, settings, and delivery through a fake SMTP client. |
| `test_quality.py` (unit part) | Everywhere | dbt exit codes (1 is permanent, others retry), the dbt environment, and email content. |
| `test_quality.py` (PostgreSQL part) | `TEST_DATABASE_URL` and dbt available, as in CI | One `dbt build` over six fictional batches: normal, Good Friday, zero amount, decline spike, a missing hour, and Bronze edited after the load. Checks quarantine, rejection reasons, the accepted decline spike, the missing-hour warning, stale loads, and all five arrival outcomes. |
| `test_dag.py` | Where Airflow is installed | Task order, retries, the failure callback, and the 07:00 São Paulo schedule. |

The PostgreSQL tests rebuild the `bronze`, `audit`, `silver`, and `reference` schemas of the test database, so never point `TEST_DATABASE_URL` at a database you keep.
