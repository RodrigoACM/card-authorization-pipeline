# Card authorization pipeline implementation plan

The local demo uses synthetic card authorizations at the **date × hour × card brand × response code** grain. The initial load covers one year. The demonstration then processes daily batches for January and February, one previous business date at a time. PostgreSQL holds the data, and Tableau Desktop reads the reporting views through a local extract.

## Git and release workflow

- **`main`** contains the approved release for the local production database.
- **`develop`** integrates changes for testing against `autorizacoes_dev`.
- **`codex/<change>`** branches off `develop`. Code, SQL, configuration, and documentation changes land through pull requests with evidence for the revision under review.
- **`codex/release-<version>`** points to a tested revision of `develop`. A separate pull request promotes that revision to `main`. Apply the approved migrations and configuration to `autorizacoes_prod` after the merge, and record the revision in the run metadata.
- GitHub CI runs tests with disposable synthetic fixtures. Integration with the local Airflow, PostgreSQL, and Tableau installations is verified in development before promotion.
- GitHub holds the source, SQL, tests, example configuration, and documentation. Credentials, generated batches, quarantined records, Tableau workbooks, and extracts stay local.

## Implementation pull requests

| PR | Deliverable | Evidence required for merge |
|---|---|---|
| 01 · Foundation | Generator, unit tests, usage guide, branch workflow, and initial CI. | Generation is reproducible, batch totals reconcile, and the declared grain is unique. All five unit tests pass. |
| 02 · Contract, API, and landing | JSON contract, manifest, and a local `POST /batches` endpoint that writes the complete file. | A valid file lands, replaying it creates no duplicate, and a conflicting payload is detected. The test uses a temporary landing directory. |
| 03 · Airflow and Bronze | Event-driven DAG invocation, Bronze migration, and batch audit records. | The DAG loads one development batch, reconciles it with the manifest, and reprocesses it without adding duplicate rows. |
| 04 · Quality and Silver | Schema, volume, amount, and response validation, plus quarantine, batch arrival checks, retries, and email. | Walk through an incomplete batch, invalid authorized amounts, late input, and a transient failure. Verify that audit status, recovery, and email match each case. |
| 05 · Gold and data model | Authorization fact, calendar, hour, brand, and response dimensions, SQL views, and an entity-relationship diagram. | Reconcile counts across layers and verify weighted average ticket, calendar alignment, and reporting windows. |
| 06 · Effective dates and observability | Versioned alert rules and freshness, volume, anomaly, rejection, and runtime metrics. | A valid decline spike reaches Gold with an alert. Reprocessing an earlier batch applies the threshold effective on its reference date. |
| 07 · Tableau and final documentation | Daily Authorizations and Pipeline Health dashboards, a data dictionary, end-to-end lineage, and a demo runbook. | Refresh the local extract after a normal batch, a rejected batch, and an incident. Trace the visible changes to the batch and rule version. |

## Design decisions

- **Landing → Bronze → Silver → Gold.** Retain the original file for replay. Publish the Gold partition only after critical checks pass.
- **Data quality and operational anomalies follow different paths.** Manifest discrepancies and invalid amounts can block publication. A decline spike in otherwise valid data publishes with an alert. A structurally valid batch with unexpectedly low volume can be held for review, with an email explaining the reason.
- **Use comparable calendar profiles.** Sundays and configured holidays have a different typical volume and hourly curve. Christmas Eve can hold the busiest hour, while the Saturday before Mother's Day holds the highest daily volume.
- **Evaluate effective dates using the batch reference date.** Record the applied configuration, code revision, and batch ID with each run.
- **Design reporting views around decisions.** Include a complete 72-hour grid, approvals and declines across eight days, month-to-date alignment, historical comparisons, weighted average ticket, and annual rankings. Preserve the distinction between missing data and zero volume.
- **Use lineage and an entity-relationship diagram.** Lineage follows a batch from generator to API, file, DAG, models, and Tableau. The ER diagram records keys, grain, and table relationships. The batch ID ties published data back to its run.
