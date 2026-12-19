# Batch arrival, Bronze, and audit

This stage turns a landed batch into typed rows in PostgreSQL and records every load attempt.

```text
POST /batches ──► landing/<batch_id>.json ──► Airflow REST API ──► authorization_batch_bronze
                   (complete file first)      (batch_id + SHA-256)        │
                                                                         ├─► audit.batch_loads
                                                                         └─► bronze.authorization_records
```

## Triggering on arrival

After `write_once` publishes the complete file, the ingestion API calls the Airflow REST API:

1. `POST /auth/token` with the configured user returns a JWT.
2. `POST /api/v2/dags/authorization_batch_bronze/dagRuns` starts a run with `logical_date: null` and this configuration:

```json
{"batch_id": "authorizations-2026-01-02", "reference_date": "2026-01-02", "content_sha256": "<hash>"}
```

The run ID is `<batch_id>__<first 16 hex characters of the hash>`. A second notification for the same content gets HTTP 409 from Airflow, which the API reports as `already_triggered`. Because of that, replaying an identical batch is a safe way to recover a missed trigger. When that earlier run failed, the API starts the next retry run, `<run ID>__retry-<n>` (up to 5), so resending the batch also recovers a failed run, as a regular run whose alert is emailed unless an earlier run already emailed it for the same bytes. The configuration has no file path, since the API and Airflow can see the landing directory under different paths, as on Windows and WSL.

The receipt's `pipeline_trigger` field reports `triggered`, `already_triggered`, `failed`, or `disabled`. A failed trigger does not undo the landing: the file stays in place, and the HTTP status still describes the landing. The daily arrival check flags a reference date that landed without a loaded Bronze batch.

| API setting | Purpose |
|---|---|
| `AIRFLOW_API_URL` | Airflow base URL, such as `http://127.0.0.1:8080`. When unset, the trigger is `disabled`. |
| `AIRFLOW_API_USERNAME`, `AIRFLOW_API_PASSWORD` | Airflow user for the token endpoint. Keep them in the local environment, never in Git. |
| `AIRFLOW_API_PASSWORD_FILE` | Used when `AIRFLOW_API_PASSWORD` is unset: the JSON file where Airflow's simple auth manager stores generated passwords by user, so the password is never typed or copied. |
| `AIRFLOW_BATCH_DAG_ID` | Defaults to `authorization_batch_bronze`. |

## The DAG

`dags/authorization_batch_bronze.py` has no schedule. Its first task, `load_bronze`, calls `bronze.run_bronze_load`. The tasks that follow build Silver and decide quality, as described in [data quality and Silver](quality-silver.md).

1. Insert an `audit.batch_loads` row with status `running`.
2. Read the landed file, check the announced SHA-256, and validate it against contract v2.
3. In one transaction, with an advisory lock on the batch ID: delete the batch's Bronze rows, insert one row per record, recount the rows and authorizations from the table, and compare them with the manifest.
4. Mark the audit row `loaded` with the declared and loaded totals, or `failed` with the error. The audit row is written outside the Bronze transaction, so a failure is recorded and the previous Bronze rows remain.

Reprocessing a batch replaces its rows and adds an audit row, so Bronze never holds duplicates. The audit keeps the history. Data quality rules, such as zero requested amounts in approved groups, run in Silver: a contract-valid batch lands in Bronze as it is. A file that breaks the contract or its announced hash fails `load_bronze` at once, without retries, and sends a "Rejected load" email.

| Airflow setting | Purpose |
|---|---|
| `AUTH_LANDING_DIR` | The landing directory as Airflow sees it. Defaults to `landing` in this repository, which is where the API writes when started from the repository root. |
| `AUTH_PIPELINE_CONN_ID` | Airflow connection to the target database. Defaults to `authorization_pipeline_dev`. The schema field holds the database name. The `generic` type is enough, because the DAG connects with psycopg and needs no Postgres provider. |

The Airflow environment also needs `psycopg[binary]`, and its DAGs folder must include this repository's `dags` directory. The DAG adds the repository root to `sys.path` to import `bronze` and `contract`.

## Tables

Migrations are applied by `migrate.py` (see [setup](setup.md#3-database)), and automatically by each [deployment](deployment.md). It refuses to run DDL unless `--expect-database` matches the connected database, and it records each applied migration in `public.schema_migrations`.

**`audit.batch_loads`**: one row per load attempt.

| Column | Meaning |
|---|---|
| `load_id` | Identity key. |
| `batch_id`, `reference_date` | Batch identity. |
| `layer` | `bronze`. |
| `status` | `running`, `loaded`, or `failed`. A `loaded` row must reconcile with the manifest. |
| `dag_id`, `dag_run_id` | The Airflow run. |
| `code_revision` | Git revision of the pipeline code. |
| `expected_sha256`, `content_sha256` | Hash announced by the trigger and hash of the file read. |
| `declared_row_count`, `declared_authorization_count` | Manifest totals. |
| `loaded_row_count`, `loaded_authorization_count`, `loaded_requested_amount_cents` | Totals counted in Bronze after the insert. |
| `error_message` | Failure reason. |
| `started_at`, `finished_at` | Run timing. |

**`bronze.authorization_records`**: one row per record of the landed JSON, keyed by `(batch_id, record_number)`.

| Column | Meaning |
|---|---|
| `batch_id`, `record_number` | Batch and one-based position in the file. |
| `reference_date`, `hour`, `brand`, `card_variant`, `response_code`, `status` | The declared grain and status. `card_variant` is null for rows loaded from v1 files. |
| `format_version` | Contract version of the landed file. |
| `authorization_count`, `requested_amount_cents`, `max_requested_amount_cents` | Aggregate count, total requested amount, and largest single request, in BRL cents. |
| `content_sha256` | Hash of the landed file. |
| `load_id` | The audit row of the load that wrote the record. |
| `loaded_at` | Insert time. |

## Tests

`python -m unittest -v` runs the file and trigger tests everywhere. The PostgreSQL tests in `test_bronze.py` run only when `TEST_DATABASE_URL` points at a disposable database: CI starts a PostgreSQL 18 service for them. They create the `bronze` and `audit` schemas and truncate their tables, so never point that variable at a database you keep. `test_dag.py` runs where Airflow is installed.
