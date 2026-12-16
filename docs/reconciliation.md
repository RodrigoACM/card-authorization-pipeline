# Reconciliation

Every batch is reconciled from its manifest to the Tableau extract: each layer must account for the rows, authorizations, and amounts of the layer it came from. Tests check rules inside one layer; reconciliation checks that nothing was lost, duplicated, or changed between layers.

| Stage | Source | Compared with | Measures |
|---|---|---|---|
| `manifest` | declared counts in `audit.batch_loads` | — | rows, authorizations |
| `bronze` | `bronze.authorization_records` of the load | manifest | rows, authorizations |
| `silver_and_quarantine` | `silver.authorizations` + `silver.authorization_quarantine` | bronze | rows, authorizations, requested amount |
| `gold` | `gold.fct_authorizations` (published batches only) | Silver alone | rows, authorizations, requested amount |
| `gold_daily` | the batch's row in `gold.fct_daily_authorizations` | gold | authorizations, requested amount |
| `tableau_extract` | every published day of `rpt_daily_report` in the `.hyper` file | `gold_daily`, day by day | days, authorizations, authorized amount |

Amounts are in centavos (BRL). The extract carries the authorized amount in reais; it is compared in centavos.

## When it runs

| Checkpoint | Where | On a mismatch |
|---|---|---|
| `silver` | end of `build_silver` | The task fails and the batch is never published (failure email). Bronze against its manifest is recorded but left to the quality rule `manifest_mismatch`, which already rejects and quarantines the batch with its own email. |
| `gold` | `publish_gold`, before the publication is audited | The task fails (failure email); the publication is not recorded. |
| `tableau_extract` | `refresh_tableau_extract`, inside `build_extract` before the file is moved | The new file is discarded and Tableau keeps the last good extract. |

Each checkpoint writes one row per stage to `audit.batch_reconciliation` (migration 008), with its totals, the stage it was compared with, and the difference when it does not match. The control panel shows a red **not reconciled** next to a batch whose latest check failed (hover for the difference).

## By hand

Read only, for every batch's latest load (manifest to Gold):

```bash
~/.venvs/airflow/bin/python reconciliation.py \
  --database-url postgresql://postgres@127.0.0.1:5432/autorizacoes_dev --expect-database autorizacoes_dev
```

It prints each problem and exits with 1 when there is one. Batches loaded before migration 008 (the initial loads) have no rows in `audit.batch_reconciliation`, but this command checks them too.
