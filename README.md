# Card Authorization Pipeline

A local data engineering project for synthetic card authorizations. Each input row represents a count of authorizations and an aggregate authorized amount at the **date × hour × card brand × response code** grain. The portfolio demo will bring together Python, Airflow, PostgreSQL, dbt, and Tableau.

## Run the generator

Use Python 3.12 or 3.14. The generator and tests use the standard library.

```shell
python generator.py --start 2026-01-02
python -m unittest -v
```

Use `--end` to generate an inclusive date range. The batch ID is stable for each date. To simulate a different payload for a date you already generated, use a separate output directory.

```shell
python generator.py --start 2026-01-02 --scenario low_volume --output generated-data/low-volume
```

| Scenario | Expected data behavior |
|---|---|
| `normal` | Baseline approval rate near 85%, with volume varying by calendar date and hour. |
| `low_volume` | Approximately 30% of the expected daily authorization count. |
| `zero_amount` | Approved groups have a zero authorized amount, giving the ingestion pipeline a data quality failure to catch. |
| `high_declines` | A valid batch with an unusually high decline rate, giving the dashboard an operational anomaly to surface. |

Repeat `--holiday YYYY-MM-DD` to apply the Sunday profile to specified holidays.

## Project roadmap

The first pull request covers generation and its tests. The [implementation and release plan](docs/implementation-plan.md) maps the follow-up work for the API, landing zone, Airflow, dbt, PostgreSQL models, lineage, and Tableau.

## Resumo em português

Projeto de portfólio com autorizações fictícias, ingestão incremental, testes de qualidade e rastreabilidade. A execução, o banco e o Tableau ficam locais. Este repositório reúne código, testes e documentação.
