# Authorization batch contract v2

The generator produces JSON at the **date × hour × card brand × card variant × response code** grain. All data is fictional. It sends the complete file to `POST /batches` with `Content-Type: application/json`. The API's interactive contract is available at `/docs` while it is running.

## Manifest

| Field | Meaning |
|---|---|
| `batch_id` | `authorizations-YYYY-MM-DD`, derived from the reference date. |
| `reference_date` | Calendar day represented by the batch, in `YYYY-MM-DD` format. |
| `format_version` | Integer `2` for this schema. Version 1 files, without card variants, are no longer accepted. |
| `row_count` | The number of aggregate records contained in the file, between 1 and 1,344 (24 hours × 2 brands × 4 variants × 7 response codes). |
| `authorization_count` | Sum of `authorization_count` across the records. |
| `records` | Aggregate authorization groups for the reference date. |

Each record contains:

| Field | Meaning |
|---|---|
| `hour` | Integer from 0 to 23. |
| `brand` | `Viva` or `Blaster Card`. |
| `card_variant` | `International`, `Gold`, `Platinum`, or `Black/Infinite`. |
| `response_code` | Two-digit string. |
| `status` | `approved`, `declined`, or `timeout`. |
| `authorization_count` | Positive integer. |
| `requested_amount_cents` | Total amount requested by the group's authorizations, in BRL cents, for every status. The authorized amount is the requested amount of approved records. |
| `max_requested_amount_cents` | Largest single request in the group. It cannot exceed `requested_amount_cents` or fall below the group's average request. It shows outliers that the group total would hide. |

## Landing and replay

| Result | HTTP status | Effect |
|---|---:|---|
| New batch | 201 | Writes the exact request bytes to `<landing>/<batch_id>.json`. The complete file becomes visible at once. |
| Identical replay | 200 | Returns the existing receipt, with no second file. |
| Same ID with different bytes | 409 | Preserves the original. A change in JSON formatting counts as different bytes. |
| Invalid schema or manifest totals | 422 | Returns validation details and leaves the landing directory untouched. |

The receipt identifies the landed file by batch ID and SHA-256 hash. Its `pipeline_trigger` field reports whether Airflow was notified: `triggered`, `already_triggered`, `failed`, or `disabled` when no Airflow API is configured. An identical replay notifies Airflow again, which recovers a missed trigger without starting a second run for the same content. When the earlier run of that content failed, the replay starts a retry run (`triggered`). See [batch arrival, Bronze, and audit](airflow-bronze.md). The API checks structure and declared totals. Low volume, a zero authorized amount in an approved group, and high declines are assessed by downstream checks using the original landed data.
