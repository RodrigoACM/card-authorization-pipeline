# Gold data model and decline-rate alert

Gold is the published layer that Tableau reads. It holds only accepted batches, as a star schema with one authorization fact, one daily fact, five dimensions, and reporting views shaped for the daily report. The decline-rate threshold is a versioned rule with effective dates, applied on each batch's reference date. All data is fictional.

```text
authorization_batch_bronze (triggered per batch)
  ... evaluate_quality ──► ready_for_publication ──► publish_gold
      (or record_review)       (accepted only)          │
                                                        ├─► dbt build --select tag:gold  (fact, dimensions, views, tests)
                                                        ├─► gold.fct_daily_authorizations: decline rate vs rule in effect
                                                        ├─► "Operational anomaly published" email when above the threshold
                                                        └─► audit.batch_publications
```

## Publication gate

Silver and Gold are built in two steps:

1. `build_silver` runs `dbt build --exclude tag:gold`: seeds, Silver, and their critical tests.
2. After the quality decision, `publish_gold` runs `dbt build --select tag:gold`: the Gold tables, the reporting views, and their tests.

Gold reads a batch only when it is valid in Silver **and** its latest decision in `audit.batch_quality_results` is `accepted` for the same load (`published_batches`). A rejected batch, a batch waiting for review, or a load without a decision stays out, so the previous published output remains available and the report's reference date stays on the last published day. The Gold tables are rebuilt as a whole each time, so a reprocessed batch replaces its earlier version.

## Entity-relationship diagram

```mermaid
erDiagram
    dim_date ||--o{ fct_authorizations : "reference_date"
    dim_hour ||--o{ fct_authorizations : "hour"
    dim_brand ||--o{ fct_authorizations : "brand"
    dim_card_variant ||--o{ fct_authorizations : "card_variant"
    dim_response ||--o{ fct_authorizations : "response_code"
    dim_date ||--o| fct_daily_authorizations : "reference_date"
    fct_daily_authorizations ||--|{ fct_authorizations : "batch_id"
    alert_rules ||--o{ fct_daily_authorizations : "decline_rule_version"
    batch_loads ||--o{ fct_daily_authorizations : "load_id"
    batch_loads ||--o{ batch_publications : "load_id"

    fct_authorizations {
        date reference_date PK
        smallint hour PK
        text brand PK
        text card_variant PK
        text response_code PK
        text status
        bigint authorization_count
        bigint approved_count
        bigint declined_count
        bigint timeout_count
        bigint requested_amount_cents
        bigint authorized_amount_cents
        bigint declined_amount_cents
        bigint timeout_amount_cents
        bigint max_requested_amount_cents
        text batch_id FK
        bigint load_id FK
    }
    fct_daily_authorizations {
        date reference_date PK
        text batch_id UK
        bigint load_id FK
        bigint total_count
        bigint approved_count
        bigint declined_count
        numeric decline_rate
        numeric average_ticket_brl
        numeric decline_rate_threshold
        text decline_rule_version FK
        boolean is_decline_alert
        smallint_array missing_hours
        timestamptz accepted_at
        text decision_dag_run_id
    }
    dim_date {
        date calendar_date PK
        smallint calendar_year
        smallint calendar_month
        text weekday_name
        boolean is_holiday
        text comparison_group
        text calendar_event
        date same_date_previous_year
    }
    dim_hour {
        smallint hour PK
        text hour_label
        text day_period
    }
    dim_brand {
        text brand PK
        smallint brand_rank
    }
    dim_card_variant {
        text card_variant PK
        text card_variant_label
        smallint variant_rank
    }
    dim_response {
        text response_code PK
        text response_description
        text status
    }
    alert_rules {
        text rule_version PK
        text metric
        date effective_from
        date effective_to
        numeric threshold
    }
    batch_loads {
        bigint load_id PK
        text batch_id
        text status
    }
    batch_publications {
        bigint publication_id PK
        bigint load_id FK
        text batch_id
        text decline_rule_version
        numeric decline_rate_threshold
        boolean is_decline_alert
        text alert_status
    }
```

`alert_rules` is a dbt seed in the `reference` schema. `batch_loads` and `batch_publications` are audit tables written by Airflow. Keys are natural keys (date, hour, brand, variant, response code), which keeps the model readable in Tableau; the dbt tests enforce their uniqueness and every relationship drawn above.

## Tables

| Object | Grain | Purpose |
|---|---|---|
| `gold.fct_authorizations` | date × hour × brand × variant × response code | Published authorization groups, with counts and amounts split by status. |
| `gold.fct_daily_authorizations` | One row per published day | Totals, approval, decline, and timeout rates, weighted average ticket, missing hours, the decline-rate rule applied (threshold and version), `is_decline_alert`, and the decision that allowed publication. |
| `gold.dim_date` | Day | Calendar with holidays, comparison group, calendar events, and the same date one year earlier. |
| `gold.dim_hour` | Hour, 0–23 | Label (`07:00`) and day period. |
| `gold.dim_brand` | Brand | Viva and Blaster Card, with display order. |
| `gold.dim_card_variant` | Variant | International, Gold, Platinum, Black/Infinite, with the `BLK/INF` label. |
| `gold.dim_response` | Response code | Description and implied status. |

**Weighted rates.** Sum the counts first, then divide. The average ticket is `sum(authorized_amount) / sum(approved_count)`, never an average of daily averages. `decline_rate = declined / (approved + declined)`; timeouts stay out of it.

## Reporting views for Tableau

The views follow the layout of a daily management report. Every view is anchored on `rpt_report_context.reference_date`, the latest published day. Amounts are in BRL with two decimals. Window sizes are dbt variables: `recent_days_window` (10), `moving_average_days` (7), and `comparison_days` (3).

| View | Grain | For |
|---|---|---|
| `gold.rpt_report_context` | One row | Authorization summary: total of the day and its rank in the year so far, peak hour (`17h-18h`) and its volume, month to date, year to date, the year's busiest day and busiest hour, decline check, and `report_title`. |
| `gold.rpt_recent_days` | Day, last 10 days | Approved and declined chart with the 7-day moving average and the same weekday one week earlier. The last 3 days are flagged (`is_comparison_day`) to compare them with the same 3 weekdays of the previous week. An unpublished day has null counts. |
| `gold.rpt_month_daily` | Day of the reference month | The month day by day against the same calendar day of the previous year, plus the projection for the rest of the month (dashed line). |
| `gold.rpt_month_summary` | One row | Month header: month to date against the same days last year, last year's full month, the growth factor, and the projected month total. |
| `gold.rpt_day_detail` | Published day × brand × variant | Day detail: counts, authorized and declined amounts, and weighted average ticket. Shows the reference date by default; any published day can be opened. |
| `gold.rpt_hourly_72h` | Hour × brand × variant, 72 hours | Hourly curve ending at 23:00 of the reference date. A missing hour has `is_missing_hour = true` and null counts, never zero. |
| `gold.rpt_day_ranking` | Day of the reference year | Rank by total volume and by authorized amount, up to the reference date. |
| `gold.rpt_daily_summary` | Published day | History with calendar attributes and the rule applied, for trends and pipeline health. |
| `gold.rpt_daily_report` | Day, from January 1 of the previous year to the end of the reference month | The wide view Tableau reads: the views above combined, with a flag per chart and ready-made labels. |
| `gold.rpt_daily_report_hours` | Hour × brand × variant, 72 hours | Hourly companion of `rpt_daily_report`, related on `calendar_date = hour_date`. |

### Pipeline-health views

Live views over the audit tables for the Pipeline Health dashboard. They read `audit` with their owner's privileges, so Tableau sees them without access to `audit`, and a rejected or held batch shows up without a new publication. Their dbt tests warn instead of failing, so a monitoring view never blocks the publication of valid data.

| View | Grain | For |
|---|---|---|
| `gold.rpt_pipeline_days` | Calendar day, from the first to the last day the pipeline has seen | Latest load, quality decision, review, publication, and arrival check of each day, with `pipeline_status` and `status_group` (Published, Published with alert, Waiting, Blocked, No data). |
| `gold.rpt_pipeline_events` | Audit event | Bronze loads, quality decisions, reviews, publications, and arrival checks, with severity `ok`, `warning`, or `error`. |
| `gold.rpt_pipeline_quarantine` | Batch × quarantine reason | Quarantined records of the batches that are invalid in the current Silver build. |

Tableau reads these views through the Hyper extract. `tableau_reader` (migration 006) is a read-only role on `gold` for ad hoc SQL. See [Tableau dashboards](tableau.md) for the dashboards and their fields.

Brands appear together and side by side: filter or group on `brand` and `card_variant_label`. There are no acquirer or business-segment dimensions.

### Month view and projection

The month view is aligned by **calendar day**, not by weekday, on purpose: the shift of Saturdays, Sundays, and holidays between the two years stays visible.

The projection is aligned by **weekday**, because volume follows the weekly curve: a month with five Saturdays projects five Saturday volumes. For each remaining day, `projected = baseline × growth_factor`:

1. **Calendar event** (Black Friday, its Saturday and Sunday, Cyber Monday, Christmas Eve, the Saturday before Mother's Day): the same event last year.
2. **Regular day**: the day 364 days earlier, the same weekday, when it is in the same comparison group and is not an event day.
3. **Otherwise**, for example a holiday this year that was a weekday last year: the median of last year's same-month non-event days in the same comparison group, so a holiday is projected like last year's Sundays and holidays.

`growth_factor` is the actual volume divided by the baseline over the elapsed published days of the month: marginal growth against last year. The reference day repeats its actual value so the dashed line starts there. Campaigns and other one-off events are not projected. `baseline_method` and `baseline_date` say which rule each day used.

## Versioned decline-rate rule

The threshold lives in [`dbt/seeds/alert_rules.csv`](../dbt/seeds/alert_rules.csv), loaded into `reference.alert_rules`:

| rule_version | effective_from | effective_to | threshold |
|---|---|---|---:|
| `decline_rate_v1` | 2026-01-01 | 2027-01-31 | 0.70 |
| `decline_rate_v2` | 2027-02-01 | (open) | 0.60 |

- The rule whose period contains the batch's **reference date** applies, not the run date. Reprocessing a 2026 day in 2027 still applies v1.
- A day is flagged when `decline_rate > threshold`. A flagged day is valid data: it is published, its report title reads `Daily authorizations <date> · Possible authorization issue`, and an "Operational anomaly published" email goes to the test inbox with the rate, threshold, and rule version.
- To change the rule, close the current row with `effective_to` and add a new version. Never edit a past version. dbt tests reject overlapping periods, thresholds outside (0, 1), and a published day without a rule.

The generator's `high_declines` scenario produces about 65% declines, so the same spike alerts in February 2027 and not before.

## Publication audit

`audit.batch_publications` (migration 005) has one row per Gold publication: `load_id`, `batch_id`, `reference_date`, `total_volume`, `decline_rate`, `decline_rate_threshold`, `decline_rule_version`, `is_decline_alert`, `alert_status` (`not_needed`, `sent`, `send_failed`, or `suppressed`), `is_backfill` (migration 009), `dag_id`, `dag_run_id`, `code_revision`, `published_at`. A flagged day must have `sent`, `send_failed`, or `suppressed`: a backfill, or any later run of bytes whose alert an earlier run already emailed, records it as suppressed (migration 011), so an alert goes out once per content. An email that fails never undoes the publication.

## Tests

dbt (`tag:gold`, severity `error`): unique grain and relationships to every dimension, counts and amounts by status adding up, the weighted ticket, one rule per published day, `assert_gold_reconciles_with_silver`, `assert_gold_publishes_only_accepted_loads`, `assert_reporting_grids_are_complete` (10 days, 72 hours for every brand and variant, every day of the month), and `assert_pipeline_health_matches_gold` (warn), and `assert_report_summary_figures`: month and year to date equal the sum of the days, the peak hour holds the day's largest hour, the reference day's rank matches the ranking, the year's busiest day is the ranking's maximum, and the projected month equals the month to date plus the projections. The month view also checks that a projection appears only after the reference date.

`test_gold.py` (PostgreSQL part, as in CI) loads all of February 2026 and February 1–10, 2027, with a 65% spike on 2026-05-09, 2027-01-31, and 2027-02-10, a rejected day, and a day without a decision. It checks that only accepted loads are published, that v1 applies through 2027-01-31 and v2 from 2027-02-01, the report title, the moving average and previous-week comparison, the month view and its projection (same weekday, and Carnival projected from last year's Sundays), the day detail, the summary figures, the 72-hour curve, the ranking, the publication audit, and that reprocessing 2026-05-09 keeps v1.
