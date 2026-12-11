# Authorization batch contract v1

The generator produces JSON at the **date × hour × card brand × response code** grain. It sends the complete file to `POST /batches` with `Content-Type: application/json`. The API's interactive contract is available at `/docs` while it is running.

## Manifest

| Field | Meaning |
|---|---|
| `batch_id` | `authorizations-YYYY-MM-DD`, derived from the reference date. |
| `reference_date` | Calendar day represented by the batch, in `YYYY-MM-DD` format. |
| `format_version` | Integer `1` for this schema. |
| `row_count` | The number of aggregate records contained in the file, between 1 and 336. |
| `authorization_count` | Sum of `authorization_count` across the records. |
| `records` | Aggregate authorization groups for the reference date. |

Each record contains an integer `hour` from 0 to 23, `brand` of `Viva` or `Blaster Card`, a two-digit string `response_code`, and a `status` of `approved`, `declined`, or `timeout`. It also contains a positive integer `authorization_count` and a nonnegative integer `authorized_amount_cents` in BRL cents.

## Landing and replay

| Result | HTTP status | Effect |
|---|---:|---|
| New batch | 201 | Writes the exact request bytes to `<landing>/<batch_id>.json`. The complete file becomes visible at once. |
| Identical replay | 200 | Returns the existing receipt, with no second file. |
| Same ID with different bytes | 409 | Preserves the original. A change in JSON formatting counts as different bytes. |
| Invalid schema or manifest totals | 422 | Returns validation details and leaves the landing directory untouched. |

The receipt identifies the landed file by batch ID and SHA-256 hash. Its `pipeline_trigger` field reports whether Airflow was notified: `triggered`, `already_triggered`, `failed`, or `disabled` when no Airflow API is configured. An identical replay notifies Airflow again, which recovers a missed trigger without starting a second run for the same content. See [batch arrival, Bronze, and audit](airflow-bronze.md). The API checks structure and declared totals. Low volume, a zero authorized amount in an approved group, and high declines are assessed by downstream checks using the original landed data.
