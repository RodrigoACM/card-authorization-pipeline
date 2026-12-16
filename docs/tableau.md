# Tableau dashboards

Tableau Desktop reads the `gold` schema of `autorizacoes_dev` through a **Hyper extract** that the pipeline rebuilds at the end of every batch run. Tableau never connects to PostgreSQL:

- **Daily Authorizations** (built) follows the daily report ("Diário"): the last 10 days with the day highlights, the month day by day against the same month last year with the dashed projection, the reference day by brand and product, the 72-hour curve, and the authorization summary, in seasonal themes.
- **Pipeline Health** (built) shows, at a glance, whether each day's file arrived, passed the checks, and was published, and how healthy the data is: status by day, freshness, pipeline events, quarantine, and decline-rate alerts.

All data is fictional. The workbook (`.twb`, `.twbx`), extracts (`.hyper`), and exported data sources stay on the local machine and out of Git (`.gitignore`). The control panel's Tableau tile opens the workbook and shows when the extract was last rebuilt.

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

### Schema contract

`contracts/tableau_extract.json` is the extract's contract: every table, every column with its Hyper type and nullability, in order, plus a few rules (key columns that cannot repeat, required columns, a minimum row count). The workbooks depend on these names and types, so a change in the Gold views that would break them is caught before Tableau sees it.

| Where | What happens |
|---|---|
| Every build | `tableau_extract.py` checks the new file against the contract before moving it over the published one. A file that breaks it is discarded, the task fails with the list of problems, and Tableau keeps the last good extract. |
| Published file | Before it is replaced, the current extract is copied to `card_authorizations.previous.hyper` in the same folder, so the last good version is always one copy away. |
| CI | `test_extract_contract.py` tests the checker, and `test_gold.py` builds a real extract from the CI database and checks it against the contract. |
| By hand | `python extract_contract.py --check tableau/data/card_authorizations.hyper` checks any file. |

A deliberate change to the Gold views (a new column for a dashboard) updates the contract in the same pull request: build the extract, then `python extract_contract.py --write tableau/data/card_authorizations.hyper --version 1.1`, and review the diff, one line per column.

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

The daily report needs few calculations, because its labels come from SQL:

| Name | Formula | Use |
|---|---|---|
| `Average ticket BRL` | `SUM([hour_authorized_amount_brl]) / SUM([hour_approved_count])` | Average ticket by variant. Weighted: never average a daily ticket. |
| `Active theme` | `{ FIXED : MAX(IF [Theme] = "Auto" THEN [report_theme] ELSE [Theme] END) }` | The theme in use (see Seasonal themes). |
| `Show <theme>` (one per theme) | `[Active theme] = "<theme>"` | Dynamic zone visibility of each theme's banner and copies. |
| `<series> · <theme>` (one per series and theme) | `IF MIN([Active theme]) = "<theme>" THEN <series> END` | Chart series colored per theme through `Measure Names`. |

For checks in SQL, weighted figures always divide sums, as in Gold: `decline_rate = SUM(declined) / (SUM(approved) + SUM(declined))`.

Status colors of Pipeline Health: Published `#22C55E` (green), Published with alert `#F59E0B`, Waiting `#FACC15`, Blocked `#EF4444`, No data `#4B5567`.

## Daily Authorizations dashboard

The workbook is `tableau/card-authorizations-daily-themes.twb` (outside Git). It has one dashboard, **Daily report**, and one data source, **Daily report**: `rpt_daily_report` related to `rpt_daily_report_hours` on `calendar_date = hour_date`, read from the Hyper extract. Every text in it comes ready-made from SQL (the `_label` columns), so Tableau only places and colors it, and a change in wording is a change in dbt, tested in CI. Every column is described in the dbt docs (`dbt/models/gold/_gold.yml`).

From top to bottom:

| Block | What it shows | Fields |
|---|---|---|
| Banner and header | Theme banner (top and bottom), month and "Updated through" date | `report_month_label`, `report_reference_date_label` |
| **Authorizations by day** | The last 10 days as stacked bars, approved (main color) and declined + timeout (accent), with the day total above, the day's highlight, and the change vs the same weekday last week on the last 3 days | `is_recent_day`, `day_label`, `day_highlight_label`, `total_label`, `approved_count`, `not_approved_count`, `change_vs_previous_week_label` |
| **Day view vs same month last year** | The month day by day against the same calendar days last year, with the dashed projection from the reference day to the end of the month; on the right, "Up to day N" and the month block in three lines (month to date vs last year, projected month vs last year), the change in green `#00B050` or red `#C00000` | `is_reference_month`, `day_of_month`, `total_count`, `previous_year_total_count`, `projected_total_count`, `report_cut_off_day`, `report_month_*_label` |
| **Volume by brand and product** (blue section) | Reference day by brand and product, in thousands; "Detail: Sat - 30/01" with the ★ note of a top-5 day in the corner | `is_reference_date_hour`, `brand_display_label`, `brand_variant_product_label`, `hour_total_count`, `report_reference_day_label`, `report_top_volume_note` |
| **Share by variant and brand** | Two pies with white borders and white labels: variant (Black/Infinite together) and brand | `card_variant_label`, `brand_display_label`, `hour_total_count` |
| **Average ticket by variant** and KPIs | Weighted average ticket per variant (`SUM(amount) / SUM(approved)`), authorized amount, average ticket, decline rate against the limit in effect | `hour_authorized_amount_brl`, `hour_approved_count`, `report_authorized_amount_label`, `report_average_ticket_label`, `report_decline_rate_label`, `report_decline_limit_label` |
| **72-hour curve** | Authorizations per hour over the last three days, one panel per day with its total and peak hour | `hour_day_label`, `hour_day_total_label`, `hour_day_peak_label`, `hour_of_day`, `hour_total_count` |
| **Authorization summary** | Six tiles: day summary (total and rank in the year), peak hour, month to date, year to date, year records (busiest day), busiest hour | `report_total_label`, `report_year_rank_label`, `report_peak_hour_*`, `report_month_to_date_label`, `report_year_to_date_label`, `report_year_busiest_*` |

Number formats: thousands with a lowercase `k` (`907k`), millions with an uppercase `M` (`21.06M`), money as `R$ 182.54`, rates as `15.0%`. Brand names: **Blastercard** (one word) and **Viva**; the top tier is **Black** for Blastercard and **Infinite** for Viva, and **Black/Infinite** where the two are together.

### Day highlights

The 10-day chart celebrates a day, as the original report did. `day_highlight_label` joins, with ` · `:

- `★ #N of the year` when the day is among the 5 busiest of its year, ranked up to the reference date (so a later record does not rewrite history);
- the holiday name (`holidays` seed);
- the retail event: Christmas Eve, Mother's Day Saturday, Black Friday, its Saturday and Sunday, Cyber Monday.

The reference day repeats its ★ note in the blue section (`report_top_volume_note`) and in the summary (`report_year_rank_label`).

### Scenarios on the report

| Situation | What the report shows |
|---|---|
| Normal day | Everything filled; the reference date is the last published day. |
| A top-5 day, holiday, or retail event | The day's label above its bar (see above). |
| Decline rate above the rule in effect | `report_title` ends with "Possible authorization issue"; the decline-rate KPI shows the value against the limit (70%, 60% from 2027-02-01). The data is published; the alert email goes out. |
| Day not published (rejected, waiting for review, missing) | The report stays on the last published day. A day inside the window without data shows a gap, never a zero; the 72-hour curve shows "Not published" for that day. |
| Missing hour in a published day | A gap in the 72-hour curve (`is_missing_hour`). |
| Month without data a year earlier (2026 months) | No last-year line, no projection, empty month block values. |
| Seasonal window | The banner and colors of the theme (next section). |

### Refreshing and changing the data source

The workbook reads the extract by path. A refresh replaces the same file, so nothing in the workbook changes: reopen it or use **Data → Refresh**. To point it at another environment's extract (for example production, `C:\Projetos\Pipeline-prod\tableau\data`; see [production](production.md)), keep the same file name and schema and change only the folder (Data → Edit data source → the `.hyper` file); the fields, formats, and colors stay because the columns keep their names.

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

| Theme | Main series | Accent | Comparison | Gray text |
|---|---|---|---|---|
| normal | `#1b3f66` | `#ee8a2a` | `#9aa3ae` | `#5b6672` |
| christmas | `#12366b` | `#3f8fd8` | `#a9bdd6` | `#5d7392` |
| blackfriday | `#1c1e22` | `#1fae62` | `#a3a9b1` | `#5d636b` |
| cybermonday | `#1f6fb2` | `#17a6d6` | `#b3cde3` | `#5b7891` |
| mothersday | `#4a2386` | `#9b6ae0` | `#c3b4dc` | `#6c5a86` |
| easter | `#7a5c0c` | `#d9a514` | `#d8cfa6` | `#7f7560` |
| valentinesday | `#8e1c52` | `#e0457f` | `#e2b3c9` | `#7f5a6c` |

The accent replaces the normal theme's orange everywhere: declined bars, the ★ highlights, the KPI values, the projection, and the column headers. Green `#00B050` and red `#C00000` mark up and down changes in every theme.

### How the workbook switches themes

Tableau cannot color a title, a header, or a fixed mark from a parameter, so the workbook holds one copy per theme of every block with theme colors (text zones and sheets named `<sheet> <theme>`, such as `Header christmas`), all in the same position. Dynamic zone visibility shows only the copies of the active theme (`Show <theme>` fields); chart series follow the theme through per-theme measures on `Measure Names`.

**Edit only the normal theme.** The copies are regenerated from the normal blocks by a helper script kept with the workbook (outside Git, like the workbook): it copies the text, fonts, position, and size, swaps the palette colors, gives the theme banners the normal banners' size, and repeats the pie-label positions for each theme. Close Tableau before running it and keep a backup of the workbook.

## Pipeline Health dashboard

The workbook is `tableau/card-authorizations-health.twb` (outside Git), separate from the daily report. It has one dashboard, **Pipeline Health**, and one data source, **Pipeline health**: `rpt_pipeline_days` related to `rpt_pipeline_events` and `rpt_pipeline_quarantine` on `calendar_date = reference_date`, read from the same Hyper extract. It shows real data only: on a normal day almost everything is green, and failures appear when a scenario is run (see [scenarios](scenarios.md)).

Layout: dark mode, **1920 × 1900**, font Myriad Pro. A left column holds the logo, the title, a short explanation, and two small charts over a background picture (`tableau/banners/CAP_health_bg.png`); the rest are solid cards. Time always reads from the oldest (left or top) to the newest. Tooltips use a bold light-blue label with a colon and a white value.

**Weeks back** (parameter, 0–52) moves the 16-week period back in time; 0 ends it on the latest day. Every sheet filters the same period, built on calendar weeks (`weeks_before_last`).

| Block | What it shows | Fields |
|---|---|---|
| Header | Latest day, its status, and the last publication | `days_before_last`, `status_group`, `last_published_at_label` |
| **Pipeline** tiles | Days per status in the 16 weeks, and **File to report**: the median time from the Bronze load to the publication over the last 7 days, as h:mm:ss | `status_group`, `seconds_load_to_publication` |
| **Day by day** | A GitHub-style grid: columns Week 1 (oldest) to Week 16, rows Monday to Sunday, the day of the month in each square, colored by status | `weeks_before_last`, `weekday_short`, `weekday_number`, `day_of_month`, `status_group` |
| **Pipeline events** | Audit events of the last week of the period, oldest first, with a severity dot (ok, warning, error) | `event_at_label`, `reference_date_label`, `event_label`, `outcome`, `detail`, `severity`, `event_days_before_last` |
| **Data quality** tiles | Data freshness (up to date, or how many days behind), batches checked, rejected batches, records quarantined, quarantine rate, decline alerts | `is_published`, `quality_outcome`, `quarantined_row_count`, `loaded_row_count`, `is_decline_alert` |
| **Decline rate** | Daily decline rate against the rule in effect (axis fixed 0–100%); the step from 70% to 60% on 2027-02-01 is the rule change | `decline_rate`, `decline_rate_threshold` |
| **Quarantine** | Quarantined records by batch: invalid records in red, valid records held with a rejected batch in gray | `quarantine_batch_label`, `quarantine_reason_label`, `row_count`, `quarantine_days_before_last` |
| Left column | Days by status per month (last 6 months) and the minutes from file to report per day | `month_label`, `months_before_last`, `minutes_load_to_publication` |

Each status is a measure (`IF MIN([status_group]) = '<status>' THEN 0 END`) on a `Measure Values` axis colored by `Measure Names`, because Tableau ignores a palette written for a dimension in the workbook XML. Labels such as week, batch, and reason come ready-made from SQL, so a change in wording is a change in dbt.

## Checking the numbers against the database

After building the dashboards, compare these figures with the database. Each command reads only Gold as `tableau_reader`.

**Summary of the reference day** (Authorization summary):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT reference_date, total_count, year_to_date_volume_rank, peak_hour_label, peak_hour_count, month_to_date_count, year_to_date_count, year_busiest_day, year_busiest_day_count, round(decline_rate * 100, 1) AS decline_pct, decline_rule_version FROM rpt_report_context"
```

**Black Friday 2026** (2026-11-27) and its weekend, Cyber Monday (day highlights; set the reference date in November to see them in the month view):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT reference_date, weekday_name, calendar_event, total_count, volume_rank, authorized_amount_brl FROM rpt_day_ranking WHERE calendar_event IS NOT NULL ORDER BY reference_date"
```

**Month to date and projection** (month block):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT * FROM rpt_month_summary"
```

**Day detail totals** (blue section and KPIs):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT brand, sum(total_count) AS total, sum(authorized_amount_brl) AS authorized_brl, round(sum(authorized_amount_brl) / nullif(sum(approved_count), 0), 2) AS average_ticket FROM rpt_day_detail WHERE is_reference_date GROUP BY ROLLUP (brand) ORDER BY brand"
```

**Pipeline status** (Pipeline Health tiles and Day by day):

```bash
psql -P pager=off -h 127.0.0.1 -U tableau_reader -d autorizacoes_dev -c "SELECT status_group, pipeline_status, count(*) FROM rpt_pipeline_days GROUP BY 1, 2 ORDER BY 1, 2"
```

A difference between a dashboard and these queries usually means an average of averages (use the calculated fields above), a filter left on, or a stale extract.
