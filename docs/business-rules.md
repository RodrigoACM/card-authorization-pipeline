# Business rules

All data in this project is fictional: synthetic card authorizations produced by the generator, with invented brands and response codes. These rules guide the quality, Silver, Gold, and reporting stages. They were agreed before the first database load and are versioned here, so later pull requests can cite them.

## Calendar and load window

| Period | Purpose |
|---|---|
| 2026-01-01 to 2026-12-31 | Initial historical load. |
| 2027-01-01 to 2027-02-28 | Demonstration, one reference date per pipeline run. |

Holidays use the Sunday volume profile in the simulation and the Sunday comparison group in quality checks.

| Year | Holidays |
|---|---|
| 2026 | 01-01, 04-03, 04-21, 05-01, 09-07, 10-12, 11-02, 11-15, 11-20, 12-25 |
| 2027 (demo) | 01-01, plus 02-08 and 02-09 for Carnival |

Two calendar events have their own profile and are not treated as holidays:

- **December 24** holds the busiest hour of the year.
- **The Saturday before Mother's Day** holds the busiest day of the year.

## Brands, variants, and amounts

Two fictional brands, **Viva** and **Blaster Card**, each offer the same four variants. The generator uses this mix and these average tickets:

| Variant | Share of authorizations | Average ticket |
|---|---:|---:|
| International | 50% | about R$ 105 |
| Gold | 28% | about R$ 155 |
| Platinum | 16% | about R$ 280 |
| Black/Infinite (BLK/INF) | 6% | about R$ 700 |

The overall average ticket of approved authorizations is close to R$ 182. Every record carries the requested amount, whatever its status: the authorized amount is the requested amount of approved records, and the declined amount shows the value left on the table. Requests declined for insufficient funds (code 51) are larger on average, and a few are extreme, up to R$ 50,000 for Black/Infinite. The largest request of each group is kept, so these outliers stay visible after aggregation.

Reports show both brands together, with a breakdown by brand and by variant.

## Load quality and business anomalies

Load quality decides whether a batch can be published. Business anomalies describe valid data and never block it.

| Case | Detection | Outcome | Email |
|---|---|---|---|
| Invalid load | The file does not reconcile with its manifest, for example a different record count or authorization total, or an approved group has a zero requested amount. | Rejected. The previous published output remains available. | Rejected load |
| Low volume | The manifest reconciles, but the total volume is at most 30% of the expected volume: the median of up to eight previous publishable days in the same comparison group (same weekday, with Sundays and holidays compared together). | Pending review. A reviewer approves or rejects it in the Airflow UI, and the decision is recorded for the batch. Only an approved batch is published. | Pending review |
| Decline spike | Valid data whose decline rate exceeds the threshold in effect on the reference date. | Published with an alert. | Operational anomaly published |
| Transient failure | A retryable error, such as a database connection failure. | Retried. A permanent failure is reported only after the retries are exhausted. | Permanent failure |

Emails go to a local test SMTP server with a capture inbox, so the demo can show each message. Every email states the reference date, the batch ID, the status, and the action taken.

## Decline rate and effective dates

`decline_rate = declined / (approved + declined)`. Timeouts are reported separately and do not enter the rate.

| Effective from | Alert when the decline rate is above |
|---|---|
| Start of history (2026-01-01) | 70% |
| 2027-02-01 | 60% |

The rules are versioned in the dbt seed [`alert_rules.csv`](../dbt/seeds/alert_rules.csv) as `decline_rate_v1` and `decline_rate_v2`. The rule in effect on the batch's reference date applies, including on reprocessing. The demo uses two days with a 65% decline rate, one in each period: only the February day shows **Possible authorization issue** in the report title. Gold records the rate, the threshold, and the rule version applied to each day.

## Layers

- **Python** receives the file through the API and loads it into Bronze through Airflow.
- **dbt**, run by Airflow, standardizes Silver, tests the data, and builds the Gold fact, dimensions, and reporting views.
- The day is published only after the critical dbt tests pass.

## Reporting definitions

- **Total volume** is approved + declined + timeout authorizations. Authorized volume and authorized amount are separate metrics.
- **Day ranking** orders the days of the same year, up to the reference date, by total volume.
- **Month to date** compares the current month with the same month of the previous year, up to the same cut-off day. For example, February 1–13, 2027 against February 1–13, 2026.
- The eight-day approved and declined chart, the month-to-date comparison, and the 72-hour hourly curve are three separate views of the same data.
- A missing hour is shown as missing data, never as zero volume.
