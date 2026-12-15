# Tableau dashboards

Two Tableau Desktop dashboards read the `gold` schema of `autorizacoes_dev` through a **Hyper extract** that the pipeline rebuilds at the end of every batch run. Tableau never connects to PostgreSQL:

- **Daily Authorizations** follows the daily report ("Diário"): the authorization summary, the last 10 days with the moving average, the month day by day against the same month last year with the dashed projection, the day detail by brand and variant, and the 72-hour curve.
- **Pipeline Health** shows where each day stands in the pipeline: batches, quarantine, reviews, and publications, with the decline-rate alerts.

All data is fictional. The workbook (`.twb`, `.twbx`), extracts (`.hyper`), and exported data sources stay on the local machine and out of Git (`.gitignore`). This document is the specification and the build guide; the workbook is rebuilt from it.

## Contents

1. [Read-only login](#read-only-login)
2. [Activation in autorizacoes_dev](#activation-in-autorizacoes_dev) (owner, with authorization)
3. [The Hyper extract](#the-hyper-extract)
4. [Data sources and fields](#data-sources-and-fields)
5. [Calculated fields](#calculated-fields)
6. [Daily Authorizations dashboard](#daily-authorizations-dashboard)
7. [Seasonal themes](#seasonal-themes)
8. [Pipeline Health dashboard](#pipeline-health-dashboard)
9. [Checking the numbers against the database](#checking-the-numbers-against-the-database)

## Read-only login

Migration `006_tableau_reader.sql` creates the `tableau_reader` login:

| Setting | Value |
|---|---|
| Privileges | `CONNECT` on the database where the migration runs, `USAGE` on `gold`, `SELECT` on every Gold table and view. Nothing on `bronze`, `silver`, `audit`, `reference`, or `public` tables. |
| Session defaults in that database | `default_transaction_read_only = on`, `search_path = gold`, `timezone = America/Sao_Paulo`, `statement_timeout = 60s`. |
| Connection limit | 5. |
| Password | None in the migration. The owner sets it with `\password tableau_reader`, so it never appears in Git or in shell history. |

dbt grants `SELECT` to `tableau_reader` on every Gold model it rebuilds (`+grants` in `dbt_project.yml`), so access survives each publication. The pipeline-health views read the audit tables with their owner's privileges, so Tableau sees the pipeline status without reading `audit` itself.

PostgreSQL lets every role connect to every database by default (`CONNECT` is granted to `PUBLIC`). `tableau_reader` has no privilege on the objects of other databases, such as `personalos`, but the optional `pg_hba.conf` step below also refuses the connection itself.

## Activation in autorizacoes_dev

These steps write to `autorizacoes_dev` and run only with the owner's authorization. Run them in Ubuntu (WSL) when no batch run is in progress in Airflow. They use the `postgres` entry of `~/.pgpass`, so no password is typed except the new one for `tableau_reader`.

**Shortcut.** `bash ops/tableau-setup.sh` runs steps B to F without prompts: it applies the pending migrations, gives `tableau_reader` a random password stored in `~/.pgpass` (or keeps the stored one when it works), runs the dbt build, checks the login, and prints the Tableau connection settings. It is safe to run again. The manual steps follow.

**A. Update the code.**

```bash
cd /mnt/c/Projetos/Pipeline
git switch develop && git pull
```

**B. Check before changing anything.** Pending migrations and whether the role exists:

```bash
psql -P pager=off -h 127.0.0.1 -U postgres -d autorizacoes_dev -c "SELECT version FROM public.schema_migrations ORDER BY version" -c "SELECT rolname FROM pg_roles WHERE rolname = 'tableau_reader'"
```

Expected: versions `001` to `005`, and no `tableau_reader` row.

**C. Apply migration 006.**

```bash
~/.venvs/airflow/bin/python migrate.py --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" --expect-database autorizacoes_dev
```

Expected output: `Applied: 006_tableau_reader`.

**D. Set the password** (psql asks for it twice and stores only its hash):

```bash
psql -P pager=off -h 127.0.0.1 -U postgres -d autorizacoes_dev -c '\password tableau_reader'
```

Add it to `~/.pgpass`, so the checks below need no prompt (replace `<password>`; the editor keeps it out of shell history):

```bash
nano ~/.pgpass    # add the line: 127.0.0.1:5432:autorizacoes_dev:tableau_reader:<password>
chmod 600 ~/.pgpass
```

**E. Build the new views.** `dbt build --select tag:gold` rebuilds Gold, the reporting views, and the new pipeline-health views, runs their tests, and grants `SELECT` to `tableau_reader`:

```bash
~/.venvs/dbt/bin/dbt build --select tag:gold --project-dir /mnt/c/Projetos/Pipeline/dbt --profiles-dir /mnt/c/Projetos/Pipeline/dbt
```

Expected: `ERROR=0` and `WARN=0` on the last line.

**F. Check the login.** It reads Gold and nothing else:

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT reference_date, report_title FROM rpt_report_context" -c "SELECT pipeline_status, count(*) FROM rpt_pipeline_days GROUP BY 1 ORDER BY 1" -c "SELECT count(*) FROM silver.authorizations"
```

Expected: the reference date and title, the day count by status, then `ERROR: permission denied for schema silver`.

**G. Optional: refuse tableau_reader on other databases.** In `pg_hba.conf` (`psql -h 127.0.0.1 -U postgres -c 'SHOW hba_file'` prints its path), add these two lines **above** the existing `host` lines, then reload:

```text
host  autorizacoes_dev,autorizacoes_prod  tableau_reader  127.0.0.1/32  scram-sha-256
host  all                                 tableau_reader  all           reject
```

```bash
sudo systemctl reload postgresql
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d personalos -c "SELECT 1"   # expected: rejected by pg_hba.conf
```

## The Hyper extract

Tableau reads one file, `C:\Projetos\Pipeline\tableau\data\card_authorizations.hyper` (`tableau/data/` in the repository, ignored by Git), instead of a live connection. No database password goes into Tableau, and opening a dashboard opens no connection to PostgreSQL.

| What | How |
|---|---|
| Content | Schema `Extract`: `rpt_daily_report`, `rpt_daily_report_hours`, `rpt_pipeline_days`, `rpt_pipeline_events`, `rpt_pipeline_quarantine`, copied as they are from `gold`. Columns of a related table that repeat a name of its data source get a prefix (`event_batch_id`, `quarantine_reference_date`, ...). |
| Built by | `tableau_extract.py` (Tableau Hyper API), with the pipeline's own connection. It writes a temporary file and moves it over the old one, so a failed build never leaves a half-written extract. |
| Refreshed | Automatically by the batch DAG's last task, `refresh_tableau_extract`, after every run (published, rejected, or waiting for review), and by hand with `bash ops/tableau-extract.sh`. |
| Seen in Tableau | Reopen the workbook, or **Data → Refresh** with it open. |
| Location | `AUTH_TABLEAU_EXTRACT` overrides the default path. |

On Windows an extract that Tableau holds open cannot be replaced: if `refresh_tableau_extract` fails with a permission error, close the workbook and clear the task in Airflow (or run the script).

`ops/install.sh` installs `tableauhyperapi` into the Airflow environment; `ops/tableau-extract.sh` installs it too when it is missing.

The read-only login above is no longer needed by the dashboards. It stays for ad-hoc checks from other tools.

## Data sources and fields

The workbook uses **two data sources**, each built from wide views related in Tableau's logical layer (relationships, not joins, so no row is duplicated):

| Data source | Views and relationship | Feeds |
|---|---|---|
| `Daily report` | `rpt_daily_report` (one row per day, January 1 of the previous year to the end of the reference month) related to `rpt_daily_report_hours` (hour × brand × variant, 72 hours) on `calendar_date = hour_date` | The whole daily report: last 10 days, month vs last year with the projection, day detail, 72-hour curve, summary |
| `Pipeline health` | `rpt_pipeline_days` related to `rpt_pipeline_events` and `rpt_pipeline_quarantine` on `calendar_date = reference_date` | Status tiles and calendar, decline rate vs the rule, quarantine, latest events |

`rpt_daily_report` carries a flag per chart (`is_recent_day`, `is_comparison_day`, `is_reference_month`, `is_reference_year`, `is_reference_date`), so each sheet filters one table instead of reading a view of its own, and repeats the one-row summary in its `report_` columns (read them with `MAX()`). `rpt_daily_report_hours` has no column name in common with it, so Tableau keeps every field name as is. Days that were not published have null counts, never zeros.

The per-chart views below (`rpt_recent_days`, `rpt_month_daily`, ...) stay as the building blocks of these two and for checking numbers in SQL.

Amounts are in BRL (`_brl`), counts are authorizations, and rates are fractions between 0 and 1 (format them as percentages). In Tableau, set `brand` and `card_variant_label` as dimensions, dates as discrete or continuous as noted, and the `_rank` columns as dimensions used only for sorting.

### Daily Authorizations

| View | Grain | Fields used |
|---|---|---|
| `rpt_report_context` | One row | `report_title`, `reference_date`, `is_decline_alert`, `total_count`, `year_to_date_volume_rank`, `approved_count`, `declined_count`, `authorized_amount_brl`, `average_ticket_brl`, `peak_hour_label`, `peak_hour_count`, `month_to_date_count`, `year_to_date_count`, `year_busiest_day`, `year_busiest_day_count`, `year_busiest_hour_start`, `year_busiest_hour_count`, `decline_rate`, `decline_rate_threshold`, `decline_rule_version` |
| `rpt_recent_days` | Day, last 10 | `calendar_date`, `day_label`, `weekday_name`, `is_holiday`, `holiday_name`, `is_published`, `is_comparison_day`, `approved_count`, `declined_count`, `total_count`, `moving_average_total_count`, `moving_average_days`, `previous_week_date`, `previous_week_total_count`, `change_vs_previous_week`, `is_decline_alert` |
| `rpt_month_daily` | Day of the reference month | `calendar_date`, `day_of_month`, `weekday_name`, `is_holiday`, `holiday_name`, `calendar_event`, `is_reference_date`, `is_projection`, `total_count`, `previous_year_date`, `previous_year_weekday_name`, `previous_year_calendar_event`, `previous_year_total_count`, `projected_total_count`, `baseline_method`, `baseline_date` |
| `rpt_month_summary` | One row | `month_label`, `cut_off_day`, `month_to_date_count`, `previous_year_month_to_date_count`, `month_to_date_change`, `previous_year_month_count`, `projected_month_count`, `growth_factor`, `unpublished_elapsed_days` |
| `rpt_day_detail` | Published day × brand × variant | `reference_date`, `is_reference_date`, `brand`, `brand_rank`, `card_variant_label`, `variant_rank`, `total_count`, `approved_count`, `declined_count`, `authorized_amount_brl`, `declined_amount_brl`, `average_ticket_brl` (row level only; see `Average ticket`) |
| `rpt_hourly_72h` | Hour × brand × variant, 72 hours | `hour_start`, `calendar_date`, `hour`, `brand`, `card_variant_label`, `is_missing_hour`, `total_count`, `approved_count`, `declined_count` |
| `rpt_day_ranking` | Day of the reference year | `reference_date`, `weekday_name`, `calendar_event`, `holiday_name`, `total_count`, `volume_rank`, `authorized_amount_brl`, `authorized_amount_rank`, `is_reference_date` |

### Pipeline Health

| View | Grain | Fields used |
|---|---|---|
| `rpt_pipeline_days` | Calendar day, from the first to the last day the pipeline has seen | `calendar_date`, `weekday_name`, `holiday_name`, `pipeline_status`, `status_group`, `status_sort`, `batch_id`, `load_attempts`, `failed_load_attempts`, `load_status`, `load_duration_seconds`, `load_error_message`, `quality_outcome`, `rejection_reasons`, `quarantined_row_count`, `total_volume`, `expected_volume`, `volume_ratio`, `review_decision`, `reviewer`, `review_comment`, `reviewed_at`, `is_published`, `is_decline_alert`, `decline_rate`, `decline_rate_threshold`, `decline_rule_version`, `alert_status`, `minutes_load_to_publication`, `arrival_outcome`, `arrival_detail` |
| `rpt_pipeline_events` | One audit event | `event_at`, `reference_date`, `batch_id`, `load_id`, `event_label`, `outcome`, `severity`, `detail`, `dag_run_id` |
| `rpt_pipeline_quarantine` | Batch × quarantine reason | `batch_id`, `reference_date`, `quarantine_reason`, `row_count`, `authorization_count`, `batch_quarantined_row_count`, `batch_rejection_reasons` |
| `rpt_daily_summary` | Published day | `reference_date`, `decline_rate`, `decline_rate_threshold`, `decline_rule_version`, `is_decline_alert`, `total_count`, `hours_present`, `missing_hours_label` |

`pipeline_status` values and their group:

| `pipeline_status` | `status_group` | Meaning |
|---|---|---|
| `published` | Published | In Gold. |
| `published_with_alert` | Published with alert | In Gold, decline rate above the rule in effect. Valid data: published and emailed, never blocked. |
| `pending_review` | Waiting | Low volume, waiting for a reviewer in the Airflow UI. |
| `awaiting_decision` | Waiting | Loaded, no quality decision for this load yet. |
| `accepted_not_published` | Waiting | Accepted, Gold not rebuilt yet. |
| `loading` | Waiting | Bronze load in progress. |
| `rejected` | Blocked | Invalid data or rejected by a reviewer. The previous publication stays. |
| `load_failed` | Blocked | The latest Bronze load failed. |
| `missing` | Blocked | No batch, and the 07:00 arrival check ran for the day. |
| `no_batch` | No data | No batch and no arrival check, for example a gap in the demo history. |

Arrays are flattened to text for Tableau (`rejection_reasons`, `batch_rejection_reasons`, `missing_hours_label`): Tableau does not read PostgreSQL arrays, so leave `missing_hours` out.

## Calculated fields

Create these in the data source named in brackets. Weighted figures sum first and divide after, as in Gold: never average a daily rate or ticket.

| Name | Data source | Formula |
|---|---|---|
| `Average ticket` | Day detail | `SUM([authorized_amount_brl]) / SUM([approved_count])` |
| `Decline rate` | Day detail | `SUM([declined_count]) / (SUM([approved_count]) + SUM([declined_count]))` |
| `Actual` | Month daily | `IF NOT [is_projection] THEN [total_count] END` |
| `Projection` | Month daily | `[projected_total_count]` |
| `Last year` | Month daily | `[previous_year_total_count]` |
| `Day tooltip` | Month daily | `[weekday_name] + IFNULL(" · " + [calendar_event], "") + IFNULL(" · " + [holiday_name], "")` |
| `Last year tooltip` | Month daily | `STR([previous_year_date]) + " " + [previous_year_weekday_name] + IFNULL(" · " + [previous_year_calendar_event], "")` |
| `Change vs previous week` | Recent days | `[change_vs_previous_week]` formatted as percentage, colored by sign |
| `Comparison period` | Recent days | `IF [is_comparison_day] THEN "Last 3 days" ELSE "Earlier" END` |
| `Last 30 days` | Pipeline days | `[calendar_date] > {MAX([calendar_date])} - 30` |
| `Days` | Pipeline days | `COUNTD([calendar_date])` |
| `Threshold exceeded` | Daily summary | `[decline_rate] > [decline_rate_threshold]` |

Colors follow the control panel: blue for data and healthy states, orange for alerts and actions, red for blocked days, gray for no data. Status colors in Pipeline Health: Published `#2F7BF5`, Published with alert `#F58A2F`, Waiting `#F5C02F`, Blocked `#D94040`, No data `#9AA3AE`. Use green and red only for up and down changes.

## Daily Authorizations dashboard

Size: **Fixed, 1600 × 1000** (Dashboard → Size). Title: the `report_title` field, so a day above the decline threshold reads `Daily authorizations <date> · Possible authorization issue`.

### Sheet 1 · Summary

Data source `Report context`. A text table of tiles:

1. Drag `Measure Names` to Columns and `Measure Values` to Text. Keep only: `total_count`, `month_to_date_count`, `year_to_date_count`, `peak_hour_count`, `average_ticket_brl`, `decline_rate`.
2. Add to Tooltip and Text: `year_to_date_volume_rank` ("#3 of the year"), `peak_hour_label`, `decline_rate_threshold`, `decline_rule_version`.
3. A second row with the year records: `year_busiest_day` and `year_busiest_day_count`, `year_busiest_hour_start` and `year_busiest_hour_count`.
4. Color the decline tile orange when `is_decline_alert` is true.

Labels: **Day total** (with "Rank in year: N"), **Month to date**, **Year to date**, **Peak hour** (`17h-18h · N`), **Average ticket (BRL)**, **Decline rate** (with "threshold 60% · decline_rate_v2"), **Busiest day of the year**, **Busiest hour of the year**.

### Sheet 2 · Last 10 days

Data source `Recent days`.

1. Columns: `calendar_date` as exact date, discrete; label with `day_label`. Rows: `Measure Values` with `approved_count` and `declined_count`; mark type **Bar**, stacked, color by `Measure Names` (approved blue, declined orange).
2. Add `moving_average_total_count` as a second axis, mark **Line**, synchronized (right-click the axis → Synchronize Axis), then hide the right axis.
3. Add `previous_week_total_count` on the same line axis as a **Circle** mark (same weekday one week earlier).
4. Shade the last 3 days: add `Comparison period` to Color on the bars with a lighter tone for `Earlier`, or add a reference band on `is_comparison_day`.
5. Tooltip: `weekday_name`, `holiday_name`, `total_count`, `moving_average_days`-day average, `previous_week_date`, `previous_week_total_count`, `change_vs_previous_week`.
6. A day that was not published has null counts and shows as a gap, never as zero.

Labels: title **Last 10 days · approved and declined**, legend **Approved**, **Declined**, **7-day average**, **Same weekday last week**.

### Sheet 3 · Last 3 days vs previous week

Data source `Recent days`, filter `is_comparison_day` = true. Rows `day_label`; a bar for `total_count` and a tick for `previous_week_total_count`; label `Change vs previous week` as a percentage (green up, red down). Title **Last 3 days vs the same weekdays last week**.

### Sheet 4 · Month vs last year (the main view)

Data source `Month daily`.

1. Columns: `day_of_month` (dimension, continuous). Rows: `Measure Values` with `Actual`, `Last year`, and `Projection`. Mark type **Line**.
2. Color: `Actual` blue, `Last year` gray, `Projection` blue.
3. Make the projection dashed: on the Marks card choose **Path → Line pattern → dashed** for `Projection` only (put `Measure Names` on Path or edit the line pattern per measure in the legend). The projection starts at the reference day, which repeats its actual value, so the dashed line continues the solid one.
4. Days are aligned by **calendar day**, not by weekday, on purpose: Saturdays, Sundays, and holidays shift between the years and the shift stays visible.
5. Tooltip: `Day tooltip`, `Actual`, `Last year tooltip`, `Last year`, and for projected days `Projection`, `baseline_method`, `baseline_date`.
6. Label the points of `calendar_event` days (Black Friday, its Saturday and Sunday, Cyber Monday) with `calendar_event`.
7. A header above the chart uses `Month summary`: `month_label`, `month_to_date_count` against `previous_year_month_to_date_count` (`month_to_date_change` as a percentage), `projected_month_count` against `previous_year_month_count`.

Title **<month_label> · day by day vs last year, with projection**. Legend **This year**, **Last year**, **Projection**.

When the reference month has no data a year earlier (for example December 2026, since the history starts in January 2026), `Last year` is empty and there is no projection: the chart shows the actual line only.

### Sheet 5 · Day detail

Data source `Day detail`.

1. Filter `is_reference_date` = true by default. To open another day, replace it with a single-value filter on `reference_date` (shown as a dropdown).
2. Rows: `brand` (sorted by `brand_rank`), then `card_variant_label` (sorted by `variant_rank`). Columns: `Measure Names`; Text: `total_count`, `approved_count`, `declined_count`, `authorized_amount_brl`, `Average ticket`.
3. Analysis → Totals → Show Row Grand Totals and subtotals per brand. `Average ticket` stays weighted in the totals because it divides the sums.

Labels: **Brand**, **Variant**, **Authorizations**, **Approved**, **Declined**, **Authorized (BRL)**, **Average ticket (BRL)**.

### Sheet 6 · 72-hour curve

Data source `Hourly 72h`.

1. Columns: `hour_start` as exact date and time, continuous. Rows: `SUM(total_count)`. Mark **Line**; Color: `brand` (optional; without it, the line is the total of both brands).
2. Missing hours have null counts: Format → Pane → Special Values → **Hide (connect lines)** off, so a missing hour shows as a gap, not as a drop to zero.
3. Add day boundaries: reference lines at the start of each `calendar_date`.

Title **Last 72 hours**.

### Sheet 7 · Busiest days of the year

Data source `Day ranking`, filter `volume_rank` ≤ 10. Rows: `reference_date` sorted by `volume_rank`; bars `total_count`; highlight `is_reference_date` in orange; label `calendar_event`. Title **Busiest days of the year**.

### Layout

| Row | Content |
|---|---|
| Top | Title (`report_title`) and Sheet 1 |
| Middle, wide | Sheet 4 (month vs last year), the largest area |
| Middle, right | Sheet 2 and Sheet 3 |
| Bottom | Sheet 5, Sheet 6, Sheet 7 |

## Seasonal themes

The report changes its banner pair and its chart colors for the retail events.
`silver.calendar_days.seasonal_theme` (also in `gold.dim_date`) holds the theme
of each day, and `gold.rpt_daily_report.report_theme` repeats the theme of the
reference date on every row, so the extract carries it to Tableau.

| Theme | Window |
|---|---|
| `valentinesday` | February 7 to 14 |
| `easter` | Palm Sunday to Easter Sunday (computed, no seed) |
| `mothersday` | 7 days before the second Sunday of May, through that Sunday |
| `blackfriday` | 7 days before Black Friday, through the Sunday after it |
| `cybermonday` | the Monday after Black Friday |
| `christmas` | December 18 to 25 |
| `normal` | every other day |

`dbt/tests/assert_seasonal_theme_windows.sql` checks the window edges on 2026
dates.

In the workbook, the `Theme` parameter (Auto, normal, christmas, blackfriday,
cybermonday, mothersday, easter, valentinesday) picks the theme: Auto follows
`report_theme`, any other value forces that theme for a demonstration. The
banner files are `tableau/banners/CAP_banner_{top,bottom}[_<theme>].png`
(outside Git), and each theme has its own chart palette:

| Theme | Main series | Comparison | Accent |
|---|---|---|---|
| normal | `#1b3f66` | `#9aa3ae` | `#ee8a2a` |
| christmas | `#12366b` | `#9fb6d4` | `#3f8fd8` |
| blackfriday | `#1c1e22` | `#9aa1ab` | `#1fae62` |
| cybermonday | `#1f6fb2` | `#a9cbe6` | `#1aa3d9` |
| mothersday | `#4a2386` | `#c3b4dc` | `#9b6ae0` |
| easter | `#7a5c0c` | `#d8cfa6` | `#d9a514` |
| valentinesday | `#8e1c52` | `#e2b3c9` | `#e0457f` |

## Pipeline Health dashboard

Size: **Fixed, 1600 × 1000**. Title **Pipeline health**.

### Sheet 8 · Status tiles

Data source `Pipeline days`, filter `Last 30 days` = true. Columns `status_group`, Text `Days`, Color `status_group` with the status colors. Title **Last 30 days**.

### Sheet 9 · Status calendar

Data source `Pipeline days`.

1. Columns: `WEEK(calendar_date)` (discrete, labeled by month); Rows: `WEEKDAY(calendar_date)`. Mark **Square**, Color `status_group`.
2. Filter by `YEAR(calendar_date)` or a date range.
3. Tooltip: `calendar_date`, `pipeline_status`, `batch_id`, `rejection_reasons`, `review_decision` and `reviewer`, `decline_rate` against `decline_rate_threshold` (`decline_rule_version`), `alert_status`, `arrival_detail`.

Title **Day by day**.

### Sheet 10 · Quarantine

Data source `Pipeline quarantine`. Rows `quarantine_reason`, Columns `SUM(row_count)`, Color `batch_id`. Tooltip `batch_quarantined_row_count`, `batch_rejection_reasons`, `authorization_count`. A record can carry several reasons, so the bars of one batch may add up to more than `batch_quarantined_row_count`; state this in the caption. Title **Quarantined records by reason**.

### Sheet 11 · Reviews

Data source `Pipeline days`, filter `review_decision` is not null. Text table: `calendar_date`, `review_reason`, `total_volume`, `expected_volume`, `volume_ratio` (percentage), `review_decision`, `reviewer`, `review_comment`, `reviewed_at`. Title **Manual reviews**.

### Sheet 12 · Decline rate and alerts

Data source `Daily summary`. Columns `reference_date` (continuous day); Rows `decline_rate` (line, blue) and `decline_rate_threshold` (line, gray, step: Marks → Path → Step) on a dual synchronized axis. Color the `decline_rate` marks orange where `Threshold exceeded`. Tooltip `decline_rule_version`. The step from 70% to 60% on 2027-02-01 is the rule change. Title **Decline rate vs the rule in effect**.

### Sheet 13 · Events

Data source `Pipeline events`. Text table sorted by `event_at` descending: `event_at`, `reference_date`, `event_label`, `outcome`, `detail`, `dag_run_id`; Color by `severity` (ok blue, warning orange, error red). Filter `event_at` relative date "Last 7 days" (anchored on today; use "Last 30 days" during the demo). Title **Pipeline events**.

### Sheet 14 · Processing time (optional)

Data source `Pipeline days`. Columns `calendar_date`, Rows `load_duration_seconds` and `minutes_load_to_publication`. Title **Load and publication time**.

### Layout

| Row | Content |
|---|---|
| Top | Title and Sheet 8 |
| Middle | Sheet 9 (wide) and Sheet 12 |
| Bottom | Sheet 10, Sheet 11, Sheet 13 |

## Checking the numbers against the database

After building the dashboards, compare these figures with the database. Each command reads only Gold as `tableau_reader`.

**Summary of the reference day** (Sheet 1):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT reference_date, total_count, year_to_date_volume_rank, peak_hour_label, peak_hour_count, month_to_date_count, year_to_date_count, year_busiest_day, year_busiest_day_count, round(decline_rate * 100, 1) AS decline_pct, decline_rule_version FROM rpt_report_context"
```

**Black Friday 2026** (2026-11-27) and its weekend, Cyber Monday (Sheet 4 for November, Sheet 7):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT reference_date, weekday_name, calendar_event, total_count, volume_rank, authorized_amount_brl FROM rpt_day_ranking WHERE calendar_event IS NOT NULL ORDER BY reference_date"
```

**Month to date and projection** (Sheet 4 header):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT * FROM rpt_month_summary"
```

**Day detail totals** (Sheet 5 grand total):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT brand, sum(total_count) AS total, sum(authorized_amount_brl) AS authorized_brl, round(sum(authorized_amount_brl) / nullif(sum(approved_count), 0), 2) AS average_ticket FROM rpt_day_detail WHERE is_reference_date GROUP BY ROLLUP (brand) ORDER BY brand"
```

**Pipeline status** (Sheet 8 and Sheet 9):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT status_group, pipeline_status, count(*) FROM rpt_pipeline_days GROUP BY 1, 2 ORDER BY 1, 2"
```

A difference between a dashboard and these queries usually means an average of averages (use the calculated fields above), a filter left on, or a stale extract.
