"""Reconcile a batch from its manifest to the Tableau extract.

Each layer must account for what the layer before it received:

    manifest              declared rows and authorizations (audit.batch_loads)
    bronze                the records loaded for this load
    silver_and_quarantine Silver plus quarantine: every Bronze record lands in one of them
    gold                  gold.fct_authorizations against Silver alone, when published
    gold_daily            gold.fct_daily_authorizations, the batch's day
    tableau_extract       rpt_daily_report in the .hyper file, every published day

Rows, authorizations, and amounts (centavos) are added up per layer and
compared with the layer they came from. A quarantined batch reconciles too: its
records are all in quarantine, and it never reaches Gold.

The batch DAG checks three times and records each layer in
audit.batch_reconciliation:

- after Silver (in build_silver): manifest, bronze, silver_and_quarantine. A
  record lost or added by Silver fails the task, so the batch is never
  published. Bronze against its manifest is recorded too, but the quality rule
  manifest_mismatch already rejects that batch, with its own email.
- after Gold (in publish_gold): gold and gold_daily. A mismatch fails the task
  before the publication is audited, and the failure email goes out.
- in the extract (tableau_extract.build_extract): every published day of the
  new file against gold_daily, before it replaces the published one.

Command line, read only (writes nothing):

    python reconciliation.py --database-url postgresql://postgres@127.0.0.1:5432/autorizacoes_dev \\
        --expect-database autorizacoes_dev
"""

from __future__ import annotations

from argparse import ArgumentParser
from dataclasses import dataclass, replace
from datetime import date

ALLOWED_DATABASES = {"autorizacoes_dev", "autorizacoes_prod", "authorizations_ci"}


# Bronze that no longer matches its manifest is a quality rule of its own
# (manifest_mismatch): the batch is quarantined, rejected, and emailed like any
# invalid batch, so its reconciliation is recorded without failing the run.
QUALITY_RULES = {"bronze"}


class ReconciliationError(RuntimeError):
    """A layer does not account for what the layer before it received."""

    def __init__(self, batch_id: str, layers: list[Layer]):
        self.layers = layers
        problems = [f"{layer.stage}: {layer.difference}" for layer in layers if not layer.matches]
        super().__init__(f"{batch_id} does not reconcile: " + "; ".join(problems))


class StaleLoad(RuntimeError):
    """A newer load of the batch replaced this one; its own run reconciles it."""


@dataclass(frozen=True)
class Layer:
    stage: str
    compared_with: str | None
    row_count: int | None
    authorization_count: int | None
    amount_cents: int | None
    difference: str | None = None

    @property
    def matches(self) -> bool:
        return self.difference is None


def _difference(current: tuple, expected: tuple, names: tuple[str, ...]) -> str | None:
    def show(value):
        return "none" if value is None else f"{value:,}"

    parts = [
        f"{name} {show(got)} vs {show(want)}"
        for name, got, want in zip(names, current, expected)
        if want is not None and got != want
    ]
    return ", ".join(parts) or None


def _layer(stage, compared_with, totals, expected) -> Layer:
    rows, authorizations, amount = totals
    difference = None
    if expected is not None:
        difference = _difference(totals, expected, ("rows", "authorizations", "amount_cents"))
    return Layer(stage, compared_with, rows, authorizations, amount, difference)


def _load(conn, batch_id: str, load_id: int):
    row = conn.execute(
        """
        SELECT reference_date, declared_row_count, declared_authorization_count,
               (SELECT max(load_id) FROM audit.batch_loads
                WHERE batch_id = %(batch)s AND status = 'loaded')
        FROM audit.batch_loads
        WHERE load_id = %(load)s AND batch_id = %(batch)s
        """,
        {"batch": batch_id, "load": load_id},
    ).fetchone()
    if row is None:
        raise LookupError(f"Load {load_id} of {batch_id} does not exist.")
    if row[3] != load_id:
        raise StaleLoad(f"Load {row[3]} replaced load {load_id} of {batch_id}.")
    return row


def _totals(conn, sql: str, params: dict) -> tuple[int, int, int]:
    rows, authorizations, amount = conn.execute(sql, params).fetchone()
    return int(rows), int(authorizations or 0), int(amount or 0)


def silver_layers(conn, batch_id: str, load_id: int) -> tuple[date, list[Layer]]:
    """Manifest, Bronze, and Silver plus quarantine of one load."""
    reference_date, declared_rows, declared_authorizations, _ = _load(conn, batch_id, load_id)
    params = {"batch": batch_id, "load": load_id}
    bronze = _totals(conn, """
        SELECT count(*), sum(authorization_count), sum(requested_amount_cents)
        FROM bronze.authorization_records WHERE batch_id = %(batch)s AND load_id = %(load)s
        """, params)
    silver = _totals(conn, """
        SELECT count(*), sum(authorization_count), sum(requested_amount_cents) FROM (
            SELECT authorization_count, requested_amount_cents FROM silver.authorizations
            WHERE batch_id = %(batch)s AND load_id = %(load)s
            UNION ALL
            SELECT authorization_count, requested_amount_cents FROM silver.authorization_quarantine
            WHERE batch_id = %(batch)s AND load_id = %(load)s
        ) AS layers
        """, params)
    manifest = (declared_rows, declared_authorizations, None)
    return reference_date, [
        Layer("manifest", None, declared_rows, declared_authorizations, None),
        _layer("bronze", "manifest", bronze, manifest),
        _layer("silver_and_quarantine", "bronze", silver, bronze),
    ]


def gold_layers(conn, batch_id: str, load_id: int) -> tuple[date, list[Layer]]:
    """Gold of a published load against Silver."""
    reference_date, *_ = _load(conn, batch_id, load_id)
    params = {"batch": batch_id, "load": load_id}
    silver = _totals(conn, """
        SELECT count(*), sum(authorization_count), sum(requested_amount_cents)
        FROM silver.authorizations WHERE batch_id = %(batch)s AND load_id = %(load)s
        """, params)
    gold = _totals(conn, """
        SELECT count(*), sum(authorization_count), sum(requested_amount_cents)
        FROM gold.fct_authorizations WHERE batch_id = %(batch)s AND load_id = %(load)s
        """, params)
    daily = conn.execute("""
        SELECT total_count, requested_amount_cents FROM gold.fct_daily_authorizations
        WHERE batch_id = %(batch)s AND load_id = %(load)s
        """, params).fetchone()
    daily_totals = (None, None, None) if daily is None else (None, int(daily[0]), int(daily[1]))
    gold_layer = _layer("gold", "silver", gold, silver)
    if gold_layer.matches and silver[0] == 0:
        gold_layer = replace(gold_layer, difference="Silver has no valid record of this load")
    daily_layer = _layer("gold_daily", "gold", daily_totals, (None, gold[1], gold[2]))
    if daily is None:
        daily_layer = Layer("gold_daily", "gold", None, None, None, "no row for the batch")
    return reference_date, [gold_layer, daily_layer]


def extract_layer(conn, hyper_conn) -> Layer:
    """Every published day of the extract against gold.fct_daily_authorizations.

    The extract carries the authorized amount in reais; it is compared in
    centavos. Days outside the report's window are not in the extract.
    """
    hyper_days = {
        row[0]: (int(row[1]), int(row[2]))
        for row in hyper_conn.execute_list_query(
            'SELECT calendar_date, total_count, CAST(ROUND(authorized_amount_brl * 100) AS BIGINT) '
            'FROM "Extract".rpt_daily_report WHERE total_count IS NOT NULL'
        )
    }
    window = hyper_conn.execute_list_query(
        'SELECT MIN(calendar_date), MAX(calendar_date) FROM "Extract".rpt_daily_report'
    )[0]
    first, last = (_date(value) for value in window)
    gold_days = {
        row[0]: (int(row[1]), int(row[2]))
        for row in conn.execute(
            """
            SELECT reference_date, total_count, authorized_amount_cents
            FROM gold.fct_daily_authorizations
            WHERE reference_date BETWEEN %s AND %s
            """,
            (first, last),
        ).fetchall()
    } if first is not None else {}
    hyper_days = {_date(day): totals for day, totals in hyper_days.items()}
    differences = [
        f"{day}: extract {hyper_days.get(day)} vs gold {gold_days.get(day)}"
        for day in sorted(set(hyper_days) | set(gold_days))
        if hyper_days.get(day) != gold_days.get(day)
    ]
    difference = None
    if differences:
        more = f" (+{len(differences) - 3} more)" if len(differences) > 3 else ""
        difference = "; ".join(differences[:3]) + more
    return Layer(
        "tableau_extract", "gold_daily", len(hyper_days),
        sum(total for total, _ in hyper_days.values()),
        sum(amount for _, amount in hyper_days.values()),
        difference,
    )


def _date(value):
    """Hyper returns its own Date type; PostgreSQL returns datetime.date."""
    if value is None or isinstance(value, date):
        return value
    return value.to_date()


def record(
    conn, checkpoint: str, batch_id: str, load_id: int | None, reference_date: date | None,
    layers: list[Layer], *, dag_id: str, dag_run_id: str,
) -> None:
    with conn.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO audit.batch_reconciliation (
                checkpoint, batch_id, load_id, reference_date, stage, compared_with, row_count,
                authorization_count, amount_cents, matches, difference, dag_id, dag_run_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (checkpoint, batch_id, load_id, reference_date, layer.stage, layer.compared_with,
                 layer.row_count, layer.authorization_count, layer.amount_cents, layer.matches,
                 layer.difference, dag_id, dag_run_id)
                for layer in layers
            ],
        )


def reconcile(conn, checkpoint: str, batch_id: str, load_id: int, *, dag_id: str,
              dag_run_id: str) -> list[Layer]:
    """Check one checkpoint of a load, record it, and raise when it does not reconcile."""
    read = {"silver": silver_layers, "gold": gold_layers}[checkpoint]
    reference_date, layers = read(conn, batch_id, load_id)
    record(conn, checkpoint, batch_id, load_id, reference_date, layers,
           dag_id=dag_id, dag_run_id=dag_run_id)
    if any(not layer.matches and layer.stage not in QUALITY_RULES for layer in layers):
        raise ReconciliationError(batch_id, layers)
    return layers


def check_all(conn) -> list[str]:
    """Reconcile the latest load of every batch, read only. Returns the problems."""
    problems = []
    loads = conn.execute(
        """
        SELECT DISTINCT ON (batch_id) batch_id, load_id FROM audit.batch_loads
        WHERE status = 'loaded' ORDER BY batch_id, load_id DESC
        """
    ).fetchall()
    # Gold of a load that a newer load replaced is rebuilt at the next
    # publication; only the load Gold publishes is compared with it.
    published = set(conn.execute(
        "SELECT batch_id, load_id FROM gold.fct_daily_authorizations").fetchall())
    for batch_id, load_id in loads:
        _, layers = silver_layers(conn, batch_id, load_id)
        if (batch_id, load_id) in published:
            layers += gold_layers(conn, batch_id, load_id)[1]
        problems += [f"{batch_id} {layer.stage}: {layer.difference}"
                     for layer in layers if not layer.matches]
    return problems


def main() -> None:
    import psycopg

    parser = ArgumentParser(description="Reconcile every batch, from manifest to Gold (read only).")
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--expect-database", required=True, choices=sorted(ALLOWED_DATABASES))
    args = parser.parse_args()
    with psycopg.connect(args.database_url, autocommit=True) as conn:
        database = conn.execute("SELECT current_database()").fetchone()[0]
        if database != args.expect_database:
            raise SystemExit(f"Connected to {database}, expected {args.expect_database}")
        conn.execute("SET default_transaction_read_only = on")
        count = conn.execute("SELECT count(DISTINCT batch_id) FROM audit.batch_loads").fetchone()[0]
        problems = check_all(conn)
    for problem in problems:
        print(problem)
    print(f"{count} batches checked, {len(problems)} problems.")
    raise SystemExit(1 if problems else 0)


if __name__ == "__main__":
    main()
