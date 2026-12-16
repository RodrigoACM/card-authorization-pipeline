# Architecture decision records

Short records of decisions that shape the project, with their trade-offs. One file per decision, numbered in the order they were taken. All data in this project is synthetic, modeled on real card-authorization behavior; the architecture and processing are real and run end to end on one machine.

| ADR | Decision |
|---|---|
| [0001](0001-local-infrastructure.md) | Run everything locally (WSL, PostgreSQL, Tableau Desktop), no containers or cloud |
| [0002](0002-aggregated-grain.md) | Aggregated input grain, no individual transactions |
| [0003](0003-dbt-in-its-own-environment.md) | dbt for Silver and Gold, in its own virtual environment |
| [0004](0004-tableau-reads-a-hyper-extract.md) | Tableau reads a Hyper extract, never a live connection |
| [0005](0005-production-beside-development.md) | Production as a second stack beside development |
