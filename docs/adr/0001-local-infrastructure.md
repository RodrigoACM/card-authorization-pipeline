# 0001. Run everything locally

**Decision.** Airflow, the ingestion API, dbt, Mailpit, and the control panel run as systemd user services in WSL; PostgreSQL and Tableau Desktop run on Windows.

**Why.** The project shows a working pipeline end to end on one machine, at no cost. A portable distribution (Docker, Kubernetes, cloud) is not a goal.

**Trade-offs.** Setup steps are specific to this machine (`ops/install.sh`, `ops/prod.sh`). Nobody else can install the whole stack as is; the code, tests, and CI are what others can run.
