# Security

The pipeline runs on one machine, with synthetic data. The goal is that nothing secret reaches GitHub and that no local endpoint can be driven from outside the machine or from a web page.

## Secrets

| Secret | Where it lives | In Git |
|---|---|---|
| PostgreSQL password (`postgres`) | `~/.pgpass` in WSL (mode 600), and the Airflow connections `authorization_pipeline_dev` / `_prod` | No |
| `tableau_reader` password (optional ad hoc role) | `~/.pgpass` | No |
| Airflow `admin` password | `simple_auth_manager_passwords.json.generated` in each `AIRFLOW_HOME` | No |
| CI database password (`pipeline_test`) | `.github/workflows/tests.yml` | Yes, on purpose: a disposable container that lives for one CI job |

Environment files (`pipeline.env`, `prod.env`) hold paths and ports only. `.gitignore` keeps out `.env*`, generated batches, landing directories, quarantine, Tableau workbooks and extracts, and logs (`*.log`).

## Automated checks

`security.yml` runs on every pull request to `develop` or `main`, every Monday, and on demand:

- **Gitleaks** (pinned version, checksum-verified) scans every commit of every branch and the working tree, with `--redact` so a finding's value never reaches a log. Exceptions live in `.gitleaks.toml`, each with its reason.
- **pip-audit** checks `requirements.txt`, `requirements-dev.txt`, and `requirements-dbt.txt` against known vulnerabilities.

A finding fails the check. If a real credential is ever found: rotate it first, then remove it from the code. Removing it from history means rewriting Git history.

### History audit (2026-12-15)

Gitleaks over the 44 commits of that date found one item: `hyperd.log`, a Tableau Hyper server log committed in `0652cbf` from a cloud session. The flagged values are Hyper's internal key hashes, not credentials, so nothing needed rotating. The file was removed and logs are now ignored; the history was kept.

## Local endpoints

| Service | Address | Protection |
|---|---|---|
| Airflow (dev / prod) | 127.0.0.1:8080 / 8180 | Loopback only; login required |
| Ingestion API (dev / prod) | 127.0.0.1:8000 / 8100 | Loopback only; refuses any `Host` other than `127.0.0.1` or `localhost` (DNS rebinding) |
| Control panel | 127.0.0.1:8090 | Loopback only; same `Host` check; every action needs the `X-Control-Panel` header, which a cross-site form cannot send (CSRF); restarts only the units in a fixed list; acts only on `autorizacoes_dev` |
| dbt docs | 127.0.0.1:8081 | Loopback only, read-only |
| Mailpit | 127.0.0.1:8025 / 1025 | Loopback only, test inbox |

Commands the panel runs (`systemctl --user`, opening the workbook) take no free text from the request: the service key is looked up in a fixed table.

## Database privileges

`tableau_reader` (migration 006) can read the `gold` schema only, in read-only sessions with a statement timeout; Tableau itself reads the Hyper extract and holds no database credential. The pipeline connects as `postgres` on a single-user machine; a dedicated least-privilege pipeline role would be the next hardening step on a shared server.
