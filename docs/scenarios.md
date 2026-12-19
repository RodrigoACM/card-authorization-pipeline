# Scenarios: what happens in each situation

One page for every situation the pipeline handles, from the file to the report. All data is fictional. The generator (`generator.py --scenario ...`) and the control panel's *Send a daily batch* produce each file scenario on demand; the rules behind them are in [business rules](business-rules.md), [Silver quality](quality-silver.md), and the [Gold data model](gold-data-model.md).

Two principles decide every row below:

- **Invalid data blocks only its own day.** The batch is refused or quarantined, nothing of that day is published, and the previous publication stays in Gold and in Tableau.
- **A business anomaly in valid data is published and reported.** It is never blocked: it shows in the report and sends an email.

## File scenarios

| Scenario | What is wrong | Caught by | Day status | Email | Tableau |
|---|---|---|---|---|---|
| `normal` | Nothing | — | Published | — | The report moves to the new day; the extract is rebuilt at the end of the run. |
| `high_declines` | About 65% declines, valid data | `gold.fct_daily_authorizations`, against the rule in effect on the reference date (70% until 2027-01-31, 60% from 2027-02-01) | Published (with an alert from February 2027) | "Operational anomaly published" when above the threshold | Title ends with "Possible authorization issue"; decline-rate KPI above its limit. In January 2027 the same rate is under the 70% rule: no alert. |
| `low_volume` | About 28% of the expected volume, valid data | `silver.volume_check` (at most 30% of the median of up to 8 comparable publishable days) | Waiting for a reviewer (`pending_review`) | "Pending review", with the link to the review page | Unchanged until a reviewer approves the day in the Airflow UI (Required Actions). Approved: published as usual. Rejected: stays out, "Rejected load" email. |
| `zero_amount` | An approved group with a zero amount | `silver.batch_quality` | Rejected, batch quarantined | "Rejected load" | Unchanged: stays on the last published day. |
| `duplicate_key` | Three records repeat the key of the record before them | `silver.batch_quality` | Rejected, batch quarantined | "Rejected load" | Unchanged. |
| `unknown_code` | Three records with a response code not in the seed | `silver.batch_quality` | Rejected, batch quarantined | "Rejected load" | Unchanged. |
| `status_mismatch` | Three approved codes marked as declined | `silver.batch_quality` | Rejected, batch quarantined | "Rejected load" | Unchanged. |
| `extra_column` | A field outside the contract | Ingestion API (HTTP 422); `load_bronze` when dropped straight in the landing directory | Never landed / load rejected | "Rejected load" (landing route only) | Unchanged. |
| `null_values` | Required fields are null | Same as above | Same as above | Same as above | Unchanged. |
| `wrong_type` | Numbers sent as text | Same as above | Same as above | Same as above | Unchanged. |
| `invalid_batch_key` | The batch ID does not follow `authorizations-YYYY-MM-DD` | Same as above | Same as above | Same as above | Unchanged. |

## Operational situations

| Situation | What happens | Email | Tableau |
|---|---|---|---|
| D−1 did not arrive by 07:00 | `authorization_arrival_check` records `missing` (or `not_loaded`, `rejected`, `pending_review`, `incomplete`) in `audit.arrival_checks` | "Late or incomplete batch" | Unchanged; the day is a gap when a later day is published. |
| A published day with a missing hour | Accepted (the dbt test is a warning); arrival check records `incomplete` | "Late or incomplete batch" | Gap in the 72-hour curve (`is_missing_hour`), never a zero. |
| Transient error (database down, lost connection) | Task retried three times (1, 2, 4 minutes) | "Permanent failure" only after the last attempt | Unchanged. |
| A critical dbt test fails | The run stops, nothing is published | "Permanent failure" | Unchanged. |
| The same file is sent again | The API and the panel replay it idempotently: same hash, same batch | — | Unchanged. |
| A different file for a day already landed | Refused unless *replace the landed file* is ticked; the old file moves to `landing-replaced/` and the day reloads | — | Updated after the reload. |
| The extract cannot be replaced (Tableau holds it open on Windows) | `refresh_tableau_extract` fails; the day is still published in Gold | — | Old extract until the workbook is closed and the task is cleared (or `bash ops/tableau-extract.sh`). |
| A record is lost or added between layers | `build_silver` or `publish_gold` fails on the [reconciliation](reconciliation.md); a mismatch after Silver blocks the publication | "Permanent failure" | Unchanged. |
| A Gold change breaks the extract's contract, or its totals differ from Gold | `refresh_tableau_extract` fails and the new file is discarded | "Permanent failure" | Last good extract (the one before it is `card_authorizations.previous.hyper`). |
| The email server is down when a flagged day is published | The day is published; the alert is audited as `send_failed` | — | Flagged as usual. |
| `publish_gold` is retried after the alert email went out | The retry finds the run's publication in the audit and sends nothing again | One alert | Unchanged. |
| A reviewer answers a low-volume review twice | The second answer is refused (`ReviewNotPending`); the first decision stands | — | Unchanged. |
| A day is reprocessed on purpose (`bash ops/reprocess.sh prod <start> [<end>]`, or `dev`) | A new run with `backfill = true` reloads the landed file, rebuilds, decides, and republishes; days run in order, stopping at the first failure | Decline alert recorded as `suppressed`, not sent; a low-volume day whose bytes a reviewer already answered reuses that answer; new rejections and reviews still email | Updated; the alert stays on the report. |
| A deployment fails | Recorded as `failed` in `audit.deployments`; the DAG stays paused if the code already changed | "Deployment failed" | Unchanged. |
| Decline-rate rule changes | New version in `dbt/seeds/alert_rules.csv` (panel *Add version*), never on or before the latest landed day | — | Each day keeps the rule of its own date; the KPI shows the limit in effect. |

## Calendar situations on the report

| Situation | Report |
|---|---|
| One of the 5 busiest days of the year | `★ #N of the year` above its bar; on the reference day also in the blue section and in the summary. Ranked up to the reference date. |
| Holiday | Holiday name above its bar; the volume check compares it with Sundays and holidays. |
| Black Friday, its Saturday and Sunday, Cyber Monday, Christmas Eve, Mother's Day Saturday | Event name above its bar; the projection compares it with the same event last year. |
| Seasonal window (Valentine's Day, Easter, Mother's Day, Black Friday, Cyber Monday, Christmas) | Theme banners and palette, automatic by date; the `Theme` parameter forces one for a demo. See [seasonal themes](tableau.md#seasonal-themes). |
| Month without data a year earlier (2026 months) | No last-year line and no projection. |
| First days of a month | Month to date and the projection compare the same calendar days of last year, published days only. |

## Demo script (January–February 2027)

January 2027 is loaded clean up to 01-30. During the demo: send 01-31 (`normal`) and watch the month close; then February days with `extra_column` (refused by the API), `zero_amount` (quarantined), `low_volume` (approve or reject it in Airflow), and `high_declines` (published with the alert, because the 60% rule starts on 02-01). After each run, Mailpit shows the email and the control panel's Tableau tile shows the new extract time.
