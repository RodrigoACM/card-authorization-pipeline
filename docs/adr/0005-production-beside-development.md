# 0005. Production as a second stack beside development

**Decision.** Production runs `main` from its own clone, with its own Airflow, ingestion API, database (`autorizacoes_prod`), landing directory, and extract. Development runs `develop`.

**Why.** A DAG run ID is the batch ID plus its content hash, so one Airflow serving both databases would take a production batch for a replay of the development one. Separate stacks also keep logs and run history apart.

**Trade-offs.** Two Airflow instances use more memory. The 2026 history went into production straight into Bronze, with one dbt build and the quality backfill, as development got it: one DAG run per day would have taken about nine hours.
