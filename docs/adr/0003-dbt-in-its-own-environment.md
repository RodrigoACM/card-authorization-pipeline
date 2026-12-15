# 0003. dbt for Silver and Gold, in its own environment

**Decision.** Python loads Bronze; dbt builds Silver, quarantine, Gold, and the report views, and its tests are the quality gates. dbt runs from its own virtual environment (Python 3.13), called by the DAG through `AUTH_DBT_BIN`.

**Why.** SQL models with tests and lineage are the standard for analytics engineering. dbt and Airflow pin conflicting dependencies, and dbt 1.11 does not run on Python 3.14, which Airflow uses here.

**Trade-offs.** Two environments to keep up to date. Runs of dbt are serialized with an advisory lock so concurrent DAG runs never rebuild the same tables at once.
