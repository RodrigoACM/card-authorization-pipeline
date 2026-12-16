"""The data contract of the Tableau extract, and its validation.

The workbooks bind to tables and columns of ``card_authorizations.hyper`` by
name and type. ``contracts/tableau_extract.json`` records the approved shape:
every table in the ``Extract`` schema, its columns in order with their Hyper
types, the columns that may never be null, and the key that must be unique.

``validate(hyper_conn, contract)`` lists every difference. The same function
runs in two places:

- in CI (``test_gold``), on an extract built from the disposable PostgreSQL,
  so a pull request that would break a workbook fails before the merge;
- in the batch DAG (``tableau_extract.build_extract``), on the new file before
  it replaces the published one. A mismatch fails the task, which emails the
  test inbox, and Tableau keeps the last valid extract.

A schema check cannot prove the numbers are right: grain and uniqueness are
checked here on the key, and the values are tested by dbt
(``assert_report_summary_figures``, ``assert_gold_reconciles_with_silver``).

Changing the contract is deliberate: rebuild an extract with the new models,
review the difference, and regenerate the file with a new version:

    python extract_contract.py --write path/to/new.hyper --version 1.1
    python extract_contract.py --check tableau/data/card_authorizations.hyper
"""

from __future__ import annotations

from argparse import ArgumentParser
import json
from pathlib import Path

CONTRACT_PATH = Path(__file__).resolve().parent / "contracts" / "tableau_extract.json"


class ExtractContractError(RuntimeError):
    """The extract does not match its contract; it must not be published."""

    def __init__(self, problems: list[str]):
        self.problems = problems
        super().__init__("Tableau extract breaks its contract: " + "; ".join(problems[:20]))


def load_contract(path: Path = CONTRACT_PATH) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def describe(hyper_conn, schema: str) -> dict[str, list[tuple[str, str]]]:
    """Tables of the schema with their (column, Hyper type) in order."""
    from tableauhyperapi import SchemaName

    tables = {}
    for name in hyper_conn.catalog.get_table_names(SchemaName(schema)):
        definition = hyper_conn.catalog.get_table_definition(name)
        tables[name.name.unescaped] = [(c.name.unescaped, str(c.type)) for c in definition.columns]
    return tables


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def validate(hyper_conn, contract: dict) -> list[str]:
    """Every difference between the open extract and the contract."""
    schema = contract["schema"]
    actual = describe(hyper_conn, schema)
    problems = []
    expected_names = [t["name"] for t in contract["tables"]]
    for extra in sorted(set(actual) - set(expected_names)):
        problems.append(f"table {extra} is not in contract {contract['version']}")
    for table in contract["tables"]:
        name = table["name"]
        if name not in actual:
            problems.append(f"table {name} is missing")
            continue
        expected = [(c["name"], c["type"]) for c in table["columns"]]
        got = actual[name]
        got_types = dict(got)
        for column, kind in expected:
            if column not in got_types:
                problems.append(f"{name}.{column} is missing")
            elif got_types[column] != kind:
                problems.append(f"{name}.{column} is {got_types[column]}, contract says {kind}")
        for column in [c for c, _ in got if c not in dict(expected)]:
            problems.append(f"{name}.{column} is not in contract {contract['version']}")
        if [c for c, _ in got if c in dict(expected)] != [c for c, _ in expected if c in got_types]:
            problems.append(f"{name}: columns are out of the contract's order")
        for column in {*table.get("required", []), *table.get("key", [])} - set(dict(expected)):
            problems.append(f"contract {contract['version']}: {name}.{column} is a rule on a column it does not list")
        if any(p.startswith((f"{name}.", f"{name}:", "contract ")) for p in problems):
            continue  # The checks below read the columns by name.
        table_sql = f"{_quote(schema)}.{_quote(name)}"
        rows = hyper_conn.execute_scalar_query(f"SELECT count(*) FROM {table_sql}")
        if rows < table.get("min_rows", 0):
            problems.append(f"{name} has {rows} rows, contract needs at least {table['min_rows']}")
        for column in table.get("required", []):
            nulls = hyper_conn.execute_scalar_query(
                f"SELECT count(*) FROM {table_sql} WHERE {_quote(column)} IS NULL")
            if nulls:
                problems.append(f"{name}.{column} has {nulls} null value(s)")
        if key := table.get("key"):
            columns = ", ".join(_quote(c) for c in key)
            duplicates = hyper_conn.execute_scalar_query(
                f"SELECT count(*) FROM (SELECT {columns} FROM {table_sql} "
                f"GROUP BY {columns} HAVING count(*) > 1) AS d")
            if duplicates:
                problems.append(f"{name}: {duplicates} duplicated key(s) on ({', '.join(key)})")
    return problems


def check_file(path: Path, contract: dict | None = None) -> list[str]:
    from tableauhyperapi import Connection, HyperProcess, Telemetry

    contract = contract or load_contract()
    with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                      parameters={"log_dir": str(Path(path).parent)}) as hyper, \
            Connection(hyper.endpoint, str(path)) as hyper_conn:
        return validate(hyper_conn, contract)


def contract_from(hyper_conn, previous: dict, version: str) -> dict:
    """A new contract with the extract's columns, keeping the rules of the previous one."""
    rules = {t["name"]: t for t in previous["tables"]}
    order = list(rules)
    found = describe(hyper_conn, previous["schema"])
    tables = []
    for name, columns in sorted(found.items(),
                                key=lambda item: order.index(item[0]) if item[0] in order else len(order)):
        rule = rules.get(name, {})
        tables.append({
            "name": name,
            **{k: rule[k] for k in ("grain", "key", "required", "min_rows") if k in rule},
            "columns": [{"name": c, "type": t} for c, t in columns],
        })
    return {**{k: v for k, v in previous.items() if k != "tables"}, "version": version,
            "tables": tables}


def dumps(contract: dict) -> str:
    """JSON with one line per column, so a contract change reads well in a diff."""
    def line(value):
        return json.dumps(value, ensure_ascii=False)
    tables = []
    for table in contract["tables"]:
        rules = "".join(f'      "{k}": {line(table[k])},\n'
                        for k in ("name", "grain", "key", "required", "min_rows") if k in table)
        columns = ",\n".join(f"        {line(c)}" for c in table["columns"])
        tables.append(f"    {{\n{rules}      \"columns\": [\n{columns}\n      ]\n    }}")
    head = "".join(f"  {line(k)}: {line(v)},\n" for k, v in contract.items() if k != "tables")
    return "{\n" + head + '  "tables": [\n' + ",\n".join(tables) + "\n  ]\n}\n"


def main() -> None:
    parser = ArgumentParser(description=__doc__.splitlines()[0])
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", type=Path, help="validate a .hyper file")
    group.add_argument("--write", type=Path, help="rewrite the contract from a .hyper file")
    parser.add_argument("--version", help="the new contract version (with --write)")
    args = parser.parse_args()
    if args.check:
        problems = check_file(args.check)
        print("\n".join(problems) if problems else f"{args.check} matches the contract.")
        raise SystemExit(1 if problems else 0)
    if not args.version:
        parser.error("--write needs --version")
    from tableauhyperapi import Connection, HyperProcess, Telemetry

    with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                      parameters={"log_dir": str(args.write.parent)}) as hyper, \
            Connection(hyper.endpoint, str(args.write)) as hyper_conn:
        contract = contract_from(hyper_conn, load_contract(), args.version)
    CONTRACT_PATH.write_text(dumps(contract), encoding="utf-8")
    print(f"Wrote {CONTRACT_PATH} version {args.version}.")


if __name__ == "__main__":
    main()
