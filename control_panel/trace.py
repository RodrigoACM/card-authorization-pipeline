"""Trace one batch through the pipeline, read only, in the development database.

The /trace page reads everything here:

- ``batch_trace``: every load of the batch, its decisions (quality, review,
  publication), and the layer totals of its latest load from manifest to Gold,
  computed now with reconciliation.py and as recorded by the DAG.
- ``layer_page``: the batch's rows in one layer, 50 at a time, with the
  layer's columns and types.
- ``dbt_tests``: the tests of the latest dbt invocation (dbt/target).
- ``column_lineage``: where a column of a layer comes from, up the dbt graph,
  matched by column name; a column that no parent has is computed in that
  model, and its line of SQL is shown.

Nothing here writes: the connection is read only, and table names come from
a fixed list, never from the request.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import json
import re
from pathlib import Path

from .config import ALLOWED_DATABASE, Settings, TargetNotAllowed
from .recent import connect

PAGE_SIZE = 50
# Shown first: why a quarantined record is there.
FIRST_COLUMNS = ("quarantine_reasons", "batch_rejection_reasons")
BATCH_ID = re.compile(r"^authorizations-[0-9]{4}-[0-9]{2}-[0-9]{2}$")


@dataclass(frozen=True)
class Layer:
    key: str
    label: str
    schema: str
    table: str
    order_by: str
    model: str  # dbt unique_id, or the source's


LAYERS = {
    layer.key: layer for layer in (
        Layer("bronze", "Bronze", "bronze", "authorization_records", "record_number",
              "source.card_authorizations.bronze.authorization_records"),
        Layer("silver", "Silver", "silver", "authorizations", "record_number",
              "model.card_authorizations.authorizations"),
        Layer("quarantine", "Quarantine", "silver", "authorization_quarantine", "record_number",
              "model.card_authorizations.authorization_quarantine"),
        Layer("gold", "Gold", "gold", "fct_authorizations",
              "hour, brand, card_variant, response_code",
              "model.card_authorizations.fct_authorizations"),
    )
}


class NotFound(LookupError):
    """No such batch, layer, model, or column."""


def _plain(value):
    if isinstance(value, Decimal):
        return float(value)
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return str(value)


def _rows(cursor) -> list[dict]:
    names = [column.name for column in cursor.description]
    return [{n: _plain(v) for n, v in zip(names, row, strict=True)} for row in cursor.fetchall()]


class Reader:
    """A read-only session on the development database."""

    def __init__(self, settings: Settings, connector=connect,
                 expected_database: str = ALLOWED_DATABASE):
        if settings.database != expected_database:
            raise TargetNotAllowed(f"The panel only reads {expected_database}.")
        self.settings = settings
        self.connector = connector
        self.expected_database = expected_database

    def __enter__(self):
        self.conn = self.connector(self.settings)
        current = self.conn.execute("SELECT current_database()").fetchone()[0]
        if current != self.expected_database:
            self.conn.close()
            raise TargetNotAllowed(f"Connected to {current!r}, expected {self.expected_database!r}.")
        return self

    def __exit__(self, *exc):
        self.conn.close()
        return False

    def exists(self, relation: str) -> bool:
        return self.conn.execute("SELECT to_regclass(%s)", (relation,)).fetchone()[0] is not None

    def query(self, sql: str, params=()) -> list[dict]:
        return _rows(self.conn.execute(sql, params))

    def columns(self, schema: str, table: str) -> list[dict]:
        return self.query(
            """
            SELECT column_name AS name, data_type AS type
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (schema, table),
        )


def _check_batch(batch_id: str) -> None:
    if not BATCH_ID.match(batch_id or ""):
        raise NotFound(f"{batch_id!r} is not a batch ID (authorizations-YYYY-MM-DD).")


def batch_trace(settings: Settings, batch_id: str, **reader) -> dict:
    _check_batch(batch_id)
    with Reader(settings, **reader) as db:
        loads = db.query(
            """
            SELECT load_id, status, started_at, finished_at, declared_row_count,
                   declared_authorization_count, loaded_row_count, loaded_authorization_count,
                   error_message, dag_id, dag_run_id
            FROM audit.batch_loads WHERE batch_id = %s ORDER BY load_id
            """,
            (batch_id,),
        )
        if not loads:
            raise NotFound(f"{batch_id} was never loaded.")
        latest = next((load for load in reversed(loads) if load["status"] == "loaded"), None)
        events = []

        def add(kind, at, outcome, detail, run=None):
            events.append({"kind": kind, "at": at, "outcome": outcome, "detail": detail,
                           "dag_run_id": run})

        for load in loads:
            add("load", load["started_at"], load["status"],
                f"load {load['load_id']}: {load['loaded_row_count'] or 0} rows, "
                f"{load['loaded_authorization_count'] or 0:,} authorizations"
                + (f" ({load['error_message']})" if load["error_message"] else ""),
                load["dag_run_id"])
        if db.exists("audit.batch_quality_results"):
            for row in db.query(
                "SELECT outcome, rejection_reasons, quarantined_row_count, checked_at, dag_run_id, "
                "load_id FROM audit.batch_quality_results WHERE batch_id = %s", (batch_id,)):
                reasons = ", ".join(row["rejection_reasons"] or []) or "no rejection reason"
                add("quality", row["checked_at"], row["outcome"],
                    f"load {row['load_id']}: {reasons}; {row['quarantined_row_count']} rows quarantined",
                    row["dag_run_id"])
        if db.exists("audit.batch_reviews"):
            for row in db.query(
                "SELECT decision, reviewer, comment, coalesce(responded_at, recorded_at) AS reviewed_at, "
                "dag_run_id FROM audit.batch_reviews "
                "WHERE batch_id = %s", (batch_id,)):
                add("review", row["reviewed_at"], row["decision"],
                    f"by {row['reviewer'] or 'unknown'}" + (f": {row['comment']}" if row["comment"] else ""),
                    row["dag_run_id"])
        if db.exists("audit.batch_publications"):
            for row in db.query(
                "SELECT published_at, is_decline_alert, alert_status, decline_rate, "
                "decline_rule_version, dag_run_id FROM audit.batch_publications WHERE batch_id = %s",
                (batch_id,)):
                rate = "–" if row["decline_rate"] is None else f"{row['decline_rate']:.1%}"
                add("publication", row["published_at"],
                    "published_with_alert" if row["is_decline_alert"] else "published",
                    f"decline rate {rate} ({row['decline_rule_version']}), alert {row['alert_status']}",
                    row["dag_run_id"])
        recorded = []
        if db.exists("audit.batch_reconciliation"):
            recorded = db.query(
                """
                SELECT DISTINCT ON (checkpoint, stage) checkpoint, stage, compared_with, row_count,
                       authorization_count, amount_cents, matches, difference, checked_at, dag_run_id
                FROM audit.batch_reconciliation
                WHERE batch_id = %s AND load_id = %s
                ORDER BY checkpoint, stage, reconciliation_id DESC
                """,
                (batch_id, latest["load_id"] if latest else None),
            )
            for row in recorded:
                if row["stage"] in ("silver_and_quarantine", "gold_daily", "tableau_extract"):
                    add("reconciliation", row["checked_at"], "matched" if row["matches"] else "mismatch",
                        f"{row['checkpoint']} checkpoint: {row['stage']}"
                        + (f" ({row['difference']})" if row["difference"] else ""),
                        row["dag_run_id"])
        events.sort(key=lambda event: str(event["at"]))
        return {
            "batch_id": batch_id,
            "reference_date": batch_id.removeprefix("authorizations-"),
            "latest_load_id": latest["load_id"] if latest else None,
            "loads": loads,
            "events": events,
            "layers": _layers_now(db.conn, batch_id, latest),
            "recorded": recorded,
            "layer_tables": [{"key": l.key, "label": l.label, "table": f"{l.schema}.{l.table}"}
                             for l in LAYERS.values()],
        }


def _layers_now(conn, batch_id: str, latest: dict | None) -> list[dict]:
    """Totals per layer of the latest load, computed now (reconciliation.py)."""
    if latest is None:
        return []
    from reconciliation import gold_layers, silver_layers

    try:
        _, layers = silver_layers(conn, batch_id, latest["load_id"])
        published = conn.execute(
            "SELECT 1 FROM gold.fct_daily_authorizations WHERE batch_id = %s AND load_id = %s",
            (batch_id, latest["load_id"]),
        ).fetchone()
        if published:
            layers += gold_layers(conn, batch_id, latest["load_id"])[1]
    except Exception as error:  # A layer may not exist yet in an older database.
        return [{"stage": "error", "difference": str(error)}]
    return [
        {"stage": l.stage, "compared_with": l.compared_with, "row_count": l.row_count,
         "authorization_count": l.authorization_count, "amount_cents": l.amount_cents,
         "matches": l.matches, "difference": l.difference}
        for l in layers
    ]


def layer_page(settings: Settings, batch_id: str, layer: str, page: int = 0, **reader) -> dict:
    _check_batch(batch_id)
    if layer not in LAYERS:
        raise NotFound(f"Unknown layer {layer!r}.")
    spec = LAYERS[layer]
    page = max(0, int(page))
    with Reader(settings, **reader) as db:
        relation = f"{spec.schema}.{spec.table}"
        if not db.exists(relation):
            raise NotFound(f"{relation} does not exist yet.")
        total = db.conn.execute(
            f"SELECT count(*) FROM {relation} WHERE batch_id = %s", (batch_id,)).fetchone()[0]
        rows = db.query(
            f"SELECT * FROM {relation} WHERE batch_id = %s ORDER BY {spec.order_by} "
            f"LIMIT {PAGE_SIZE} OFFSET %s",
            (batch_id, page * PAGE_SIZE),
        )
        columns = db.columns(spec.schema, spec.table)
        first = [c for c in columns if c["name"] in FIRST_COLUMNS]
        columns = first + [c for c in columns if c not in first]
        return {
            "layer": layer, "table": relation, "model": spec.model, "page": page,
            "page_size": PAGE_SIZE, "total": total, "columns": columns, "rows": rows,
        }


def _artifacts(settings: Settings) -> tuple[dict, dict]:
    target = settings.repository / "dbt" / "target"
    try:
        manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
        results = json.loads((target / "run_results.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise NotFound("No dbt artifacts yet: dbt has not run in this clone.") from None
    return manifest, results


TEST_COMMANDS = {"build", "test", None}


def dbt_tests(settings: Settings) -> dict:
    """Tests of the latest dbt invocation, failures and warnings first."""
    manifest, results = _artifacts(settings)
    which = results.get("args", {}).get("which")
    if which not in TEST_COMMANDS:
        # `dbt docs generate` or `dbt run` would report compiled tests as "success".
        raise NotFound(f"The latest dbt invocation (dbt {which}) ran no tests. "
                       "Run dbt build or dbt test.")
    nodes = manifest.get("nodes", {})
    tests = []
    for result in results.get("results", []):
        node = nodes.get(result["unique_id"], {})
        if node.get("resource_type") != "test":
            continue
        attached = node.get("attached_node")  # None for a singular test (tests/*.sql).
        tests.append({
            "name": node.get("name", result["unique_id"]),
            "model": attached.split(".")[-1] if attached else "singular test",
            "column": node.get("column_name"),
            "severity": (node.get("config") or {}).get("severity"),
            "status": result.get("status"),
            "failures": result.get("failures"),
            "message": result.get("message"),
            "seconds": round(result.get("execution_time") or 0, 2),
        })
    order = {"fail": 0, "error": 1, "warn": 2}
    tests.sort(key=lambda t: (order.get(t["status"], 3), t["model"] or "", t["name"]))
    counts = {}
    for test in tests:
        counts[test["status"]] = counts.get(test["status"], 0) + 1
    args = results.get("args", {})
    return {
        "generated_at": results.get("metadata", {}).get("generated_at"),
        "command": " ".join(filter(None, [args.get("which"), *(args.get("select") or [])])),
        "counts": counts,
        "tests": tests,
    }


def column_lineage(settings: Settings, layer: str, column: str, **reader) -> dict:
    """Where a column of a layer comes from, matched by name up the dbt graph."""
    if layer not in LAYERS:
        raise NotFound(f"Unknown layer {layer!r}.")
    manifest, _ = _artifacts(settings)
    graph = {**manifest.get("nodes", {}), **manifest.get("sources", {})}
    with Reader(settings, **reader) as db:
        known: dict[str, set[str]] = {}

        def columns_of(unique_id: str) -> set[str] | None:
            if unique_id not in known:
                node = graph.get(unique_id, {})
                if (node.get("config") or {}).get("materialized") == "ephemeral":
                    known[unique_id] = None  # No table: it passes its parents' columns on.
                else:
                    schema = node.get("schema")
                    name = node.get("alias") or node.get("identifier") or node.get("name")
                    known[unique_id] = {c["name"] for c in db.columns(schema, name)}
            return known[unique_id]

        start = LAYERS[layer].model
        if column not in (columns_of(start) or set()):
            raise NotFound(f"{LAYERS[layer].schema}.{LAYERS[layer].table} has no column {column!r}.")
        steps, seen, frontier = [], set(), [start]
        while frontier:
            unique_id = frontier.pop(0)
            if unique_id in seen:
                continue
            seen.add(unique_id)
            node = graph.get(unique_id, {})
            parents = [p for p in node.get("depends_on", {}).get("nodes", [])
                       if p.split(".")[0] in ("model", "source", "seed")]
            carrying = [p for p in parents if columns_of(p) is None or column in columns_of(p)]
            # An ephemeral parent carries the column only if one of its own parents has it.
            carrying = [p for p in carrying
                        if columns_of(p) is not None or _ephemeral_has(p, column, graph)]
            steps.append({
                "node": unique_id.split(".")[-1],
                "kind": unique_id.split(".")[0],
                "relation": (node.get("relation_name") or "").replace('"', ""),
                "from": [p.split(".")[-1] for p in carrying],
                "computed_here": not carrying and unique_id.split(".")[0] == "model",
                "sql": _sql_line(node.get("raw_code", ""), column) if not carrying else None,
            })
            frontier.extend(carrying)
        return {"layer": layer, "column": column, "steps": steps}


def _ephemeral_has(unique_id, column, graph) -> bool:
    """An ephemeral model has no table to look at: it is taken to carry the
    column when its SQL names it."""
    sql = graph.get(unique_id, {}).get("raw_code", "")
    return re.search(rf"\b{re.escape(column)}\b", sql) is not None


def _sql_line(sql: str, column: str) -> str | None:
    """The line of SQL that names the column, as an alias or a plain select."""
    pattern = re.compile(rf"\b(as\s+{re.escape(column)}|{re.escape(column)})\s*,?\s*$", re.I)
    lines = sql.splitlines()
    for number, line in enumerate(lines):
        if pattern.search(line.strip()):
            start = number
            # Include the lines of a multi-line expression (a case ... end as column).
            while start > 0 and not lines[start - 1].rstrip().endswith(",") and \
                    lines[start - 1].strip() and not lines[start - 1].strip().lower().startswith("select"):
                start -= 1
            return "\n".join(l.rstrip() for l in lines[start:number + 1]).strip()
    return None
