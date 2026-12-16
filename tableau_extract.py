"""Build the Tableau extract: one Hyper file with the report views of Gold.

Tableau never connects to PostgreSQL. After each run of the batch DAG the
pipeline reads the gold views below with its own connection and writes them
to a single .hyper file, which both workbooks open as an extract. Refreshing
the dashboards means rebuilding this file; reopening the workbook (or
Data > Refresh in Tableau) shows the new data.

Two data sources in Tableau read this file:

- Daily report: Extract.rpt_daily_report related to
  Extract.rpt_daily_report_hours on calendar_date = hour_date.
- Pipeline health: Extract.rpt_pipeline_days related to
  Extract.rpt_pipeline_events and Extract.rpt_pipeline_quarantine on
  calendar_date = event_reference_date / quarantine_reference_date.

Columns of a related table that repeat a name already used in its data source
get the table's prefix (event_, quarantine_), so Tableau keeps every field
name as is.

The file is written next to the target, checked against its data contract
(contracts/tableau_extract.json, see extract_contract.py), its daily totals
reconciled with gold.fct_daily_authorizations (reconciliation.py), and only
then moved over it, so a failed build, a contract mismatch, or a total that
differs from Gold never replaces the published extract. The extract it
replaces is kept as card_authorizations.previous.hyper, to roll Tableau back
by hand. If Tableau holds the file open on Windows the
move fails; close the workbook and run the task again.

Command line:

    python tableau_extract.py --database-url postgresql://postgres@127.0.0.1:5432/autorizacoes_dev \\
        --expect-database autorizacoes_dev --output tableau/data/card_authorizations.hyper
"""

from __future__ import annotations

from argparse import ArgumentParser
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
import os
from pathlib import Path
import shutil
import uuid

SCHEMA = "Extract"
ALLOWED_DATABASES = {"autorizacoes_dev", "autorizacoes_prod", "authorizations_ci"}


@dataclass(frozen=True)
class ExtractTable:
    view: str
    prefix: str = ""          # Added to the columns that clash with main_columns_of.
    main_columns_of: str = ""  # The table this one relates to in Tableau.


TABLES = (
    ExtractTable("rpt_daily_report"),
    ExtractTable("rpt_daily_report_hours", "hour_", "rpt_daily_report"),
    ExtractTable("rpt_pipeline_days"),
    ExtractTable("rpt_pipeline_events", "event_", "rpt_pipeline_days"),
    ExtractTable("rpt_pipeline_quarantine", "quarantine_", "rpt_pipeline_days"),
)


def default_output() -> Path:
    return Path(os.getenv(
        "AUTH_TABLEAU_EXTRACT",
        str(Path(__file__).resolve().parent / "tableau" / "data" / "card_authorizations.hyper"),
    ))


def _columns(conn, view: str) -> list[tuple[str, str]]:
    rows = conn.execute(
        """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = 'gold' AND table_name = %s
        ORDER BY ordinal_position
        """,
        (view,),
    ).fetchall()
    if not rows:
        raise LookupError(f"gold.{view} does not exist: run dbt build --select tag:gold first")
    return rows


def _hyper_type(data_type: str):
    from tableauhyperapi import SqlType

    return {
        "date": SqlType.date(),
        "smallint": SqlType.small_int(),
        "integer": SqlType.int(),
        "bigint": SqlType.big_int(),
        "numeric": SqlType.double(),
        "double precision": SqlType.double(),
        "boolean": SqlType.bool(),
        "text": SqlType.text(),
        "timestamp without time zone": SqlType.timestamp(),
        "timestamp with time zone": SqlType.timestamp_tz(),
        "ARRAY": SqlType.text(),
    }[data_type]


def _value(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, list):
        return ", ".join(str(v) for v in value)
    return value


def extract_names(conn) -> dict[str, list[tuple[str, str, str]]]:
    """(source column, extract column, PostgreSQL type) for every extract table."""
    columns = {t.view: _columns(conn, t.view) for t in TABLES}
    names, taken = {}, {}  # taken: extract column names already used in each data source.
    for table in TABLES:
        group = taken.setdefault(table.main_columns_of or table.view, set())
        names[table.view] = [
            (c, table.prefix + c if c in group else c, ty) for c, ty in columns[table.view]
        ]
        group.update(name for _, name, _ in names[table.view])
    return names


def previous_path(output: Path) -> Path:
    return output.with_name(f"{output.stem}.previous{output.suffix}")


class ExtractReconciliationError(RuntimeError):
    """The new extract's daily totals differ from Gold."""

    def __init__(self, layer):
        self.layer = layer
        super().__init__(f"The extract does not reconcile with Gold: {layer.difference}")


def build_extract(
    conn, output: Path, contract: dict | None = None, on_reconciled=None,
) -> dict[str, int]:
    """Write every extract table to output (atomically), after checking the new
    file against the contract and its daily totals against Gold. Returns rows
    per table. on_reconciled, when given, receives the reconciliation layer
    (reconciliation.Layer) before the file is published or discarded."""
    from tableauhyperapi import (
        Connection, CreateMode, HyperProcess, Inserter, TableDefinition, TableName, Telemetry,
    )

    from extract_contract import ExtractContractError, load_contract, validate
    from reconciliation import extract_layer

    contract = contract or load_contract()

    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    names = extract_names(conn)
    counts = {}
    tmp = output.with_name(f".building-{uuid.uuid4().hex}.hyper")
    try:
        # Hyper's own log goes next to the extract, not into the working directory.
        with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                          parameters={"log_dir": str(output.parent)}) as hyper:
            with Connection(hyper.endpoint, str(tmp), CreateMode.CREATE_AND_REPLACE) as hyper_conn:
                hyper_conn.catalog.create_schema_if_not_exists(SCHEMA)
                for table in TABLES:
                    definition = TableDefinition(
                        TableName(SCHEMA, table.view),
                        [TableDefinition.Column(name, _hyper_type(ty)) for _, name, ty in names[table.view]],
                    )
                    hyper_conn.catalog.create_table(definition)
                    source = ", ".join(f'"{c}"' for c, _, _ in names[table.view])
                    rows = conn.execute(f"SELECT {source} FROM gold.{table.view}").fetchall()
                    with Inserter(hyper_conn, definition) as inserter:
                        inserter.add_rows([_value(v) for v in row] for row in rows)
                        inserter.execute()
                    counts[table.view] = len(rows)
                problems = validate(hyper_conn, contract)
                if problems:
                    raise ExtractContractError(problems)
                layer = extract_layer(conn, hyper_conn)
                if on_reconciled is not None:
                    on_reconciled(layer)
                if not layer.matches:
                    raise ExtractReconciliationError(layer)
        if output.exists():
            shutil.copy2(output, previous_path(output))
        os.replace(tmp, output)
    finally:
        if tmp.exists():
            tmp.unlink()
    return counts


def main() -> None:
    import psycopg

    parser = ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--expect-database", required=True, choices=sorted(ALLOWED_DATABASES))
    parser.add_argument("--output", type=Path, default=default_output())
    args = parser.parse_args()
    with psycopg.connect(args.database_url, autocommit=True) as conn:
        database = conn.execute("SELECT current_database()").fetchone()[0]
        if database != args.expect_database:
            raise SystemExit(f"Connected to {database}, expected {args.expect_database}")
        counts = build_extract(conn, args.output)
    for view, count in counts.items():
        print(f"{view}: {count} rows")
    print(f"Extract written to {args.output.resolve()} at {datetime.now():%Y-%m-%d %H:%M:%S}")


if __name__ == "__main__":
    main()
