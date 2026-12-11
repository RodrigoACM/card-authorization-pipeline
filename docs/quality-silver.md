# Data quality and Silver

This stage turns each Bronze batch into standardized Silver rows, runs the critical dbt tests, quarantines invalid batches, and decides whether a batch can be published. A separate daily check confirms that the previous day (D−1) arrived complete. All data is fictional.

```text
authorization_batch_bronze (triggered per batch)
  load_bronze ──► build_silver (dbt build) ──► evaluate_quality ──┬──────────────────────────────► ready_for_publication ──► publish_gold
       │                 │                          │  accepted   │                                  (see gold-data-model.md)
       │                 │                          │             │ pending_review                         ▲
       │                 │                          │             └─► review_low_volume ──► record_review ─┘ approved
       │                 │                          │                 (Airflow UI)          │
       │                 │                          │                                       ├─► audit.batch_reviews
       │                 │                          │                                       └─► "Rejected load" email when rejected
       │                 │                          ├─► audit.batch_quality_results
       │                 │                          └─► "Rejected load" or "Pending review" email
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
| Low volume in an otherwise valid batch: at most 30% of the expected volume | `silver.volume_check` | Held as `pending_review` and not published until a reviewer approves it in the Airflow UI. "Pending review" email. See [low-volume review](#low-volume-review). |
| Missing hours in an otherwise valid batch | `silver.batch_quality` and a dbt test with `warn` severity | Accepted and published. Reported as missing data, never as zero volume. |
| Decline spike in valid data | `gold.fct_daily_authorizations`, against the versioned rule of the reference date | Never rejected. Published with an alert: "Possible authorization issue" in the report title and an "Operational anomaly published" email. See [Gold data model](gold-data-model.md). |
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
| `silver.volume_check` | Table | One row per valid batch: total volume, comparison group, number of comparable days, expected volume, volume ratio, and `is_low_volume`. |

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

**`audit.batch_quality_results`**: one row per quality decision, linked to the Bronze load. Columns: `load_id`, `batch_id`, `reference_date`, `outcome` (`accepted`, `rejected`, or `pending_review`), `quarantined_row_count`, `rejection_reasons`, `decline_rate`, `total_volume`, `expected_volume`, `volume_ratio`, `baseline_days`, `comparison_group`, `dag_id`, `dag_run_id`, `code_revision`, `checked_at`. The latest row of a batch decides whether it may be published. Migration 004 adds `pending_review` and the volume columns.

Loads that predate this stage get their decision from `backfill_quality.py`, recorded with the DAG ID `quality_backfill` (runbook step Q6).

**`audit.arrival_checks`**: one row per D−1 check. `outcome` is `complete`, `incomplete`, `pending_review`, `rejected`, `not_loaded`, or `missing`, with a `detail` sentence.

**`audit.batch_reviews`** (migration 004): one row per reviewer answer. Columns: `load_id`, `batch_id`, `reference_date`, `review_reason` (`low_volume`), `decision` (`approved` or `rejected`), `reviewer`, `reviewer_id`, `comment`, `responded_at`, `dag_id`, `dag_run_id`, `code_revision`, `recorded_at`.

## Low-volume review

A batch that reconciles with its manifest but carries far fewer authorizations than a comparable day is valid data, so it is never rejected automatically. It may also be a partial extract, so it is not published automatically either. A person decides.

**Expected volume.** `silver.volume_check` compares each valid batch with the **median total volume of the most recent previous days in the same comparison group**, up to eight of them. The comparison group comes from `silver.calendar_days`: each weekday is its own group, and Sundays and holidays form one group, because holidays follow the Sunday profile. Choices behind it:

- **Same comparison group**, because volume depends on the weekday: a Saturday is about 40% busier than a Monday, and a holiday looks like a Sunday. Comparing with the previous day would flag every Sunday.
- **Median of up to eight days**, about two months of the same weekday. The median ignores one-off peaks, such as the Saturday before Mother's Day or Christmas Eve, so they do not raise the baseline of the weeks after them.
- **Only publishable days count.** A day whose latest decision is `rejected` or `pending_review` is left out, so one low-volume day never lowers the baseline of the next one. A day approved by a reviewer counts again. Days loaded before quality decisions existed count as accepted.
- **At least four comparable days**, or the check is skipped and the batch is accepted. This covers the start of the history, when there is nothing to compare with.
- **Only earlier days**, so reprocessing an old batch compares it with the same history it had.

A batch is held when `total_volume <= 0.30 × expected_volume`. The threshold and window are dbt variables in `dbt_project.yml`: `low_volume_max_ratio` (0.30), `volume_baseline_days` (8), and `volume_baseline_min_days` (4). The generator's `low_volume` scenario produces 28% of the expected volume, safely under the threshold.

**Review flow.**

1. `evaluate_quality` records `pending_review` with the reason `low_volume`, the volume, the expected volume, and the ratio, and sends a "Pending review" email with a link to the review page.
2. `review_low_volume`, a human-in-the-loop task, waits in the Airflow UI with the state **Awaiting input**. Open the run, select the task, and use the **Required Action** tab, or the link in the email. The page shows the volumes and offers **Approve** and **Reject**, with an optional comment. The task waits as long as needed: it has no timeout and no retries.
3. `record_review` writes the answer to `audit.batch_reviews` with the reviewer's name, and a final decision to `audit.batch_quality_results`: `accepted`, or `rejected` with the reason `low_volume_rejected_by_reviewer`. Approval continues to `ready_for_publication`. Rejection skips it and sends a "Rejected load" email.

If a newer load of the same batch arrives while a review is waiting, the newer run decides, and an answer to the old review is not recorded (`record_review` is skipped). The review needs Airflow 3.1 or later and a running triggerer; `airflow standalone` starts one. Set `AUTH_AIRFLOW_UI_URL` when the UI is not at `http://localhost:8080`.

## Emails

`notifications.py` sends plain-text emails to a local test SMTP server with a capture inbox, such as [Mailpit](https://mailpit.axllent.org/) (SMTP on port 1025, inbox at `http://127.0.0.1:8025`). Each email states the reference date, the batch ID, the status, and the action taken.

| Setting | Default |
|---|---|
| `AUTH_SMTP_HOST` / `AUTH_SMTP_PORT` | `127.0.0.1` / `1025` |
| `AUTH_ALERT_FROM` | `pipeline@authorizations.test` |
| `AUTH_ALERT_TO` | `operations@authorizations.test` (comma-separated list) |

An email that cannot be sent is logged and never hides the original failure or undoes a quality decision.

## Running dbt

Airflow runs `dbt build --exclude tag:gold` from the `build_silver` task with a PostgreSQL advisory lock; Gold is built later by `publish_gold`, only for accepted batches. The lock means concurrent batch runs never rebuild Silver at the same time. The connection comes from the same Airflow connection as Bronze. dbt needs its own virtual environment, because its dependencies conflict with Airflow's. dbt 1.11 supports Python up to 3.13, so create it with [uv](https://docs.astral.sh/uv/) on Python 3.13:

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
| `test_quality.py` (PostgreSQL part) | `TEST_DATABASE_URL` and dbt available, as in CI | One `dbt build` over thirteen fictional batches: normal, Good Friday, zero amount, decline spike, a missing hour, Bronze edited after the load, and a run of Mondays with two low-volume days. Checks quarantine, rejection reasons, the accepted decline spike, the missing-hour warning, stale loads, the arrival outcomes, the expected volume, approval and rejection by a reviewer, and that a rejected day leaves the baseline. |
| `test_dag.py` | Where Airflow is installed | Task order, the review task and its branches, retries, the failure callback, and the 07:00 São Paulo schedule. |

The PostgreSQL tests rebuild the `bronze`, `audit`, `silver`, and `reference` schemas of the test database, so never point `TEST_DATABASE_URL` at a database you keep.
