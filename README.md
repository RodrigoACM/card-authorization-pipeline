# Card Authorization Pipeline

[![Pipeline tests](https://github.com/RodrigoACM/card-authorization-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/RodrigoACM/card-authorization-pipeline/actions/workflows/tests.yml)
[![Security checks](https://github.com/RodrigoACM/card-authorization-pipeline/actions/workflows/security.yml/badge.svg)](https://github.com/RodrigoACM/card-authorization-pipeline/actions/workflows/security.yml)

An end-to-end data pipeline for daily card-authorization batches: ingestion API, Airflow orchestration, PostgreSQL, dbt (Bronze → Silver → Gold), data-quality gates, layer-by-layer reconciliation, Tableau dashboards, and continuous deployment to separate development and production stacks.

> **Synthetic data, real pipeline.** Every batch is generated, modeled on real card-authorization behavior (calendar, retail events, decline patterns). Brands and response codes are fictional. The ingestion, orchestration, quality gates, models, deployments, and dashboards are real and run end to end on local infrastructure.

## How it works

```mermaid
flowchart LR
    G[Generator] -->|JSON batch| API[Ingestion API<br/>FastAPI]
    API -->|immutable file| L[(Landing)]
    API -->|trigger| AF[Airflow DAG]
    L --> B[Bronze<br/>Python load + audit]
    AF --> B --> S[Silver<br/>dbt + quality tests]
    S -->|accepted| GO[Gold<br/>star schema + report views]
    S -->|invalid| Q[(Quarantine)]
    S -->|low volume| R{Reviewer<br/>Airflow UI}
    R -->|approved| GO
    GO --> X[Hyper extract<br/>schema contract]
    X --> T[Tableau<br/>Daily report · Pipeline health]
    AF -.->|emails| M[Mailpit]
```

One file a day, one Airflow run per file:

1. **Ingestion.** `POST /batches` validates the [batch contract](docs/batch-contract.md), lands the original bytes once (identical replays are idempotent; conflicting ones are refused), and triggers the DAG with the file's SHA-256.
2. **Bronze.** The file is loaded in one transaction, reconciled with its manifest, and every attempt is audited.
3. **Silver.** dbt standardizes the records and runs the critical tests. An invalid batch is quarantined and never published; a valid batch with unusually low volume waits for a reviewer in the Airflow UI.
4. **Gold.** Accepted days are published to a star schema and report views. A decline spike in valid data is published *with* an alert, against a decline-rate threshold versioned by effective date.
5. **Tableau.** The last task rebuilds a Hyper extract, checked against a schema contract before it replaces the published one.

Every load is [reconciled](docs/reconciliation.md) across layers (manifest, Bronze, Silver plus quarantine, Gold, extract): a record lost or added between layers stops the publication.

## Highlights

- **Invalid data vs. business anomalies.** A broken or inconsistent file blocks only its own day and keeps the previous publication; a decline spike in valid data is published and flagged. See [business rules](docs/business-rules.md) and [scenarios](docs/scenarios.md).
- **Human in the loop.** Low-volume batches (≤ 30% of the median of comparable days) are held for an approve/reject decision in Airflow, audited with the reviewer and comment.
- **Versioned rules.** The decline-rate threshold is a dbt seed with effective dates (70%, then 60% from 2027-02-01); reprocessing a day applies the rule of that day.
- **Idempotent and replayable.** Run IDs derive from the batch ID and content hash; reprocessing is a backfill that republishes without re-sending alerts.
- **Continuous deployment.** A self-hosted runner deploys every merge: `develop` to development, `main` to production, with migrations, a backup, health checks, semantic-version releases, and a guarded rollback.
- **Observability.** A local control panel traces any batch from manifest to Gold (rows, decisions, dbt tests, column lineage) and follows a release live from pull request to production.

## Stack

| Area | Tools |
|---|---|
| Ingestion | Python 3.14, FastAPI, Pydantic |
| Orchestration | Apache Airflow 3.4 (human-in-the-loop operator, REST API trigger) |
| Storage | PostgreSQL (`autorizacoes_dev`, `autorizacoes_prod`) |
| Transformation and tests | dbt Core 1.11 (Silver, Gold, 140+ documented tests) |
| BI | Tableau Desktop over a Hyper extract (Tableau Hyper API) |
| CI/CD | GitHub Actions: tests on Windows and Ubuntu, dbt on a disposable PostgreSQL, Gitleaks, pip-audit, self-hosted deployment runner |
| Operations | systemd user services in WSL, Mailpit test inbox, control panel |

## Quick start

The generator, the API, and the unit tests run anywhere with Python 3.12 or later:

```shell
python -m pip install -r requirements-dev.txt
python -m unittest                       # PostgreSQL and Airflow tests skip without them

python generator.py --start 2027-01-04 --output generated-data
python -m uvicorn ingestion_api:app --host 127.0.0.1 --port 8000
```

In a second terminal:

```shell
curl --header "Content-Type: application/json" \
  --data-binary "@generated-data/authorizations-2027-01-04.json" \
  http://127.0.0.1:8000/batches
```

`--scenario` produces the failure cases: `low_volume`, `high_declines`, `zero_amount`, `duplicate_key`, `unknown_code`, `status_mismatch`, `extra_column`, `null_values`, `wrong_type`, and `invalid_batch_key`. [Scenarios](docs/scenarios.md) shows where each one is caught and what it does to the report.

The full stack (Airflow, PostgreSQL, dbt, services) is described in [setup](docs/setup.md).

## Repository layout

| Path | Contents |
|---|---|
| `generator.py`, `contract.py`, `ingestion_api.py`, `landing.py` | Batch generator, contract, ingestion API, write-once landing |
| `airflow_trigger.py`, `bronze.py`, `quality.py`, `publication.py`, `reconciliation.py`, `notifications.py` | Pipeline steps called by the DAGs |
| `dags/` | Batch DAG and daily arrival check |
| `dbt/` | Seeds, Silver and Gold models, tests, macros |
| `sql/migrations/` | Forward-only schema migrations, applied by `migrate.py` |
| `tableau_extract.py`, `extract_contract.py`, `contracts/` | Hyper extract and its schema contract |
| `deploy.py`, `.github/workflows/` | CI, deployment, release, and rollback |
| `initial_load.py`, `backfill_quality.py`, `replay_batches.py`, `reprocess.py` | History load, replay into another environment, reprocessing |
| `control_panel/`, `ops/` | Local control panel, systemd units, install scripts |
| `tests/` | Unit and integration tests |
| `docs/` | Design and operations documentation |

## Documentation

| Topic | Document |
|---|---|
| Rules and behavior | [Business rules](docs/business-rules.md) · [Scenarios](docs/scenarios.md) · [Batch contract](docs/batch-contract.md) |
| Pipeline layers | [Arrival, Bronze, and audit](docs/airflow-bronze.md) · [Data quality and Silver](docs/quality-silver.md) · [Gold data model and alert](docs/gold-data-model.md) · [Reconciliation](docs/reconciliation.md) |
| BI | [Tableau dashboards](docs/tableau.md) |
| Running it | [Setup](docs/setup.md) · [Local services and control panel](docs/local-services.md) · [Production environment](docs/production.md) |
| Delivery | [Continuous deployment](docs/deployment.md) · [Releases and rollback](docs/rollback.md) · [Release page](docs/release-page.md) |
| Decisions and security | [Architecture decision records](docs/adr/README.md) · [Security](docs/security.md) |

## Development workflow

Every change goes through a pull request into `develop`, with CI on Windows and Ubuntu and the dbt tests on a disposable PostgreSQL. Merging deploys development. A promotion pull request from `develop` to `main` deploys production and becomes a semantic-version release.

## How this was built

Built with [Claude Code](https://claude.com/claude-code) as an AI pair programmer. The architecture, business rules, data-quality and alerting criteria, dashboards, and the review and approval of every pull request are mine; Claude Code wrote most of the code and the pull request descriptions, which is why its branches (`claude/...`) and co-author lines appear in the history.

## Resumo em português

Pipeline de dados de ponta a ponta para lotes diários de autorizações de cartão, com dados sintéticos (bandeiras e códigos de resposta fictícios) e processamento real. Cada lote chega por uma API (FastAPI), dispara uma DAG do Airflow e passa por Bronze (Python), Silver e Gold (dbt), com conciliação entre as camadas. Lotes inválidos vão para quarentena e não são publicados. Lotes com volume baixo esperam aprovação na interface do Airflow. Picos de negativas em dados válidos são publicados com alerta, segundo um limiar versionado por data de vigência (70% e, a partir de 01/02/2027, 60%). O Tableau lê um extract Hyper validado por um contrato de schema. Cada merge é implantado automaticamente por um runner próprio: a develop vai para o ambiente de desenvolvimento e a main para o de produção, com releases versionadas e rollback protegido. O projeto foi construído com o Claude Code como par de programação: a arquitetura, as regras de negócio, os critérios de qualidade e alerta, os dashboards e a revisão de cada PR são meus.
