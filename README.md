# Card Authorization Pipeline

A local data engineering project for synthetic (fictional, generated) card authorizations. Each input row represents a count of authorizations and an aggregate authorized amount at the **date × hour × card brand × card variant × response code** grain. The portfolio demo will bring together Python, Airflow, PostgreSQL, dbt, and Tableau.

> **Synthetic data, real pipeline.** Every batch is generated, modeled on real card-authorization behavior (calendar, retail events, decline patterns). The ingestion, orchestration, quality gates, models, deployments, and dashboards are real and run end to end on local infrastructure. See the [architecture decisions](docs/adr/README.md) and [security](docs/security.md).

## Run the generator

Use Python 3.12 or 3.14. The generator itself uses the standard library.

```shell
python generator.py --start 2026-01-02
```

Use `--end` to generate an inclusive date range. The batch ID is stable for each date. To simulate a different payload for a date you already generated, use a separate output directory.

```shell
python generator.py --start 2026-01-02 --scenario low_volume --output generated-data/low-volume
```

| Scenario | Expected data behavior |
|---|---|
| `normal` | Baseline approval rate near 85%, with volume varying by calendar date and hour, including Black Friday, its weekend, and Cyber Monday. |
| `low_volume` | About 28% of the expected daily authorization count: valid data below the 30% threshold, held for manual review. |
| `zero_amount` | Approved groups have a zero requested amount, giving the ingestion pipeline a data quality failure to catch. |
| `high_declines` | A valid batch with a decline rate near 65%: published, and flagged with an alert only where the threshold in effect is 60% (from 2027-02-01). |
| `duplicate_key` | Three records repeat another record's key (hour × brand × variant × response code). The file honors the contract, so it lands; Silver quarantines the batch and nothing is published. |
| `unknown_code` | Three records use response code `99`, which is not in the reference table. Quarantined in Silver. |
| `status_mismatch` | Three approved records (code `00`) are marked `declined`. Quarantined in Silver. |
| `extra_column` | Three records carry an undeclared `merchant_id` field. The API refuses the file (HTTP 422); placed straight in the landing directory, the Bronze load refuses it and emails a rejected load. |
| `null_values` | Three records have a null `brand` and a null `requested_amount_cents`. Refused like `extra_column`. |
| `wrong_type` | Three records have `authorization_count` as text and `hour` as `"07h"`. Refused like `extra_column`. |
| `invalid_batch_key` | The file declares `authorizations-YYYYMMDD` instead of the ID its reference date implies. Refused like `extra_column`. |

Repeat `--holiday YYYY-MM-DD` to apply the Sunday profile to specified holidays.

## Start the local ingestion API

Install the API and test dependencies in a project virtual environment:

```shell
python -m pip install -r requirements-dev.txt
python -m unittest -v
python -m uvicorn ingestion_api:app --host 127.0.0.1 --port 8000
```

In a second terminal, submit the JSON created above:

```shell
curl --header "Content-Type: application/json" \
  --data-binary "@generated-data/authorizations-2026-01-02.json" \
  http://127.0.0.1:8000/batches
```

The API writes into `landing/` by default. Set `AUTH_LANDING_DIR` to use a different directory. See the [batch contract](docs/batch-contract.md) for the manifest and replay rules.

## Trigger Airflow and load Bronze

Set `AIRFLOW_API_URL`, `AIRFLOW_API_USERNAME`, and `AIRFLOW_API_PASSWORD` before starting the API, and each newly landed batch triggers the `authorization_batch_bronze` DAG. The DAG loads the file into `bronze.authorization_records` and records the attempt in `audit.batch_loads`. Create those tables with `migrate.py`, which only runs against the database named in `--expect-database`. See [batch arrival, Bronze, and audit](docs/airflow-bronze.md) for the settings, the tables, and the tests.

## Build Silver and check quality

After each Bronze load, the same DAG runs `dbt build` on the [`dbt/`](dbt) project: it standardizes Silver, translates response codes, adds calendar attributes and rates, runs the critical tests, and quarantines invalid batches. The quality decision for each load goes to `audit.batch_quality_results`, and only an accepted batch reaches the publication gate. A valid batch with at most 30% of the expected volume waits in the Airflow UI until a reviewer approves or rejects it, and the answer is audited in `audit.batch_reviews`. A daily DAG checks at 07:00 (São Paulo) that the previous day arrived complete. Failures and rejections send email to a local test SMTP inbox. See [data quality and Silver](docs/quality-silver.md). Each load is also [reconciled](docs/reconciliation.md) layer by layer (manifest, Bronze, Silver plus quarantine, Gold, Tableau extract): a record lost or added between layers stops the publication.

## Publish Gold for Tableau

After a batch is accepted, the DAG's `publish_gold` task builds the Gold star schema and the reporting views that Tableau reads: an authorization fact, a daily fact, date, hour, brand, variant, and response dimensions, and views for the daily report: the last 10 days with a moving average, the month day by day against the previous year with a projection for the rest of the month, the day detail by brand and variant, the 72-hour curve, and the authorization summary (rank in the year, peak hour, month and year to date, year records). The decline-rate threshold is a versioned rule (70% until 2027-01-31, 60% from 2027-02-01) applied on each batch's reference date; a day above it is published with an alert email. See [Gold data model and decline-rate alert](docs/gold-data-model.md), with the entity-relationship diagram.

Tableau Desktop reads a Hyper extract (`tableau/data/card_authorizations.hyper`) that the batch DAG rebuilds from the `gold` views at the end of every run (`refresh_tableau_extract`, or `bash ops/tableau-extract.sh` by hand); it never connects to PostgreSQL. Every build is checked against a schema contract (`contracts/tableau_extract.json`) before it replaces the published file, so a Gold change that would break a dashboard fails the task and Tableau keeps the last good extract (the previous one is also kept as `card_authorizations.previous.hyper`). **Daily Authorizations** follows the daily report: the last 10 days with the year's top-5 days, holidays, and retail events marked, the month against the previous year with the projection, the reference day by brand and product, the 72-hour curve, and the authorization summary, with seasonal themes (banners and colors) chosen by date. **Pipeline Health** shows, for 16 weeks that can be moved back, the status of each day in a GitHub-style grid, the time from file to report, the pipeline events, and the data quality (rejected batches, quarantine, decline alerts). The workbooks stay local; the control panel opens it. See [Tableau dashboards](docs/tableau.md), and [scenarios](docs/scenarios.md) for what each situation does, from the file to the report.

## Run the local services and control panel

In WSL, `bash ops/install.sh` installs Airflow, the ingestion API, dbt docs, Mailpit, and a local control panel as systemd user services that start with WSL and restart on failure. The panel, at http://127.0.0.1:8090, links the portfolio pieces, shows and restarts the services, sends a daily batch for any generator scenario, and versions the decline-rate threshold, always against `autorizacoes_dev`. Its *Trace a batch* page (http://127.0.0.1:8090/trace) follows one day from its manifest to Gold: totals per layer, decisions, rows of each layer, dbt test results, and column lineage. Its *Release, live* page (http://127.0.0.1:8090/release) follows one change from its pull request through CI, both deployments, and the release tag as it happens. Its *How it works* page (http://127.0.0.1:8090/diagram) explains the flow, the Airflow tasks, dbt and its model lineage, and the Git flow in diagrams. It is a removable add-on. See [local services and control panel](docs/local-services.md).

## Run production side by side

`bash ops/prod.sh install` clones `main` into `C:\Projetos\Pipeline-prod` and starts a second Airflow (8180) and ingestion API (8100) on `autorizacoes_prod`; `ops/prod.sh load` applies the migrations and replays development's batches, the 2026 history into Bronze at once (`initial_load.py`) and January 2027 through the production DAG (`replay_batches.py`). Production builds its own Tableau extract with the same name and schema, so a workbook only changes folders. See [local production environment](docs/production.md).

## Continuous deployment

Each merge is deployed by itself: `.github/workflows/deploy.yml` runs `deploy.py` on a self-hosted runner in WSL, which pauses the DAG between runs, fast-forwards the stack's clone, applies migrations (after a backup, in production), restarts the services, checks their health, and records the deployment in `audit.deployments`. A merge into `develop` deploys development; the promotion into `main` deploys production. Each production deployment is tagged as a GitHub release, and **Actions → Rollback** returns an environment to an earlier release when no migration stands in the way. See [continuous deployment](docs/deployment.md) and [releases and rollback](docs/rollback.md).

## Project roadmap

The [business rules](docs/business-rules.md) record the calendar, quality outcomes, decline threshold, and reporting definitions; [scenarios](docs/scenarios.md) lists every situation and where it shows, including failures, retries, and reprocessing old days (`bash ops/reprocess.sh`, a backfill that keeps decline alerts on the report without emailing them again). The [development activation runbook](docs/dev-activation-runbook.md) describes the first load into `autorizacoes_dev`.


The foundation includes the generator, local API, landing zone, the arrival trigger, the Bronze load with its audit, and the Silver layer with its quality checks, and the Gold layer with the versioned decline-rate alert. The [implementation and release plan](docs/implementation-plan.md) maps the follow-up work for Airflow, dbt, PostgreSQL models, lineage, and Tableau.

## Resumo em português

Projeto de portfólio com autorizações de cartão fictícias, geradas sinteticamente, com ingestão incremental, testes de qualidade e rastreabilidade. Cada lote passa por Bronze (Python), Silver e Gold (dbt); lotes inválidos vão para quarentena e não são publicados, enquanto picos de negativas em dados válidos seguem publicados com alerta. O limiar de negativas é versionado por data de vigência (70% até 31/01/2027 e 60% a partir de 01/02/2027). A execução, o banco e o Tableau ficam locais; os serviços rodam no systemd do WSL e um painel local (porta 8090) mostra os links, reinicia os serviços e dispara lotes em `autorizacoes_dev`; a página http://127.0.0.1:8090/diagram explica o fluxo, o dbt, o lineage e o fluxo de Git em diagramas. A produção (`autorizacoes_prod`) roda a `main` numa cópia própria, com Airflow e API separados e um extract do Tableau de mesmo nome e esquema (docs/production.md). Cada merge é implantado sozinho (CD com runner local): develop vai para dev e main para prod; cada deploy de produção vira uma release no GitHub, e o workflow Rollback volta a uma release anterior quando nenhuma migração impede. Cada lote é conciliado entre as camadas (manifesto, Bronze, Silver, Gold e extract) e o extract do Tableau é validado contra um contrato de schema antes de substituir o publicado. Este repositório reúne código, testes e documentação.
