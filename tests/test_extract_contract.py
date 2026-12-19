"""The extract contract: validation on small Hyper files, without PostgreSQL."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from extract_contract import CONTRACT_PATH, load_contract, validate

try:
    import tableauhyperapi  # noqa: F401
except ImportError:  # pragma: no cover - the CI installs it
    tableauhyperapi = None

CONTRACT = {
    "name": "test", "version": "9.9", "schema": "Extract",
    "tables": [{
        "name": "days", "key": ["day"], "required": ["day"], "min_rows": 1,
        "columns": [{"name": "day", "type": "DATE"}, {"name": "total", "type": "BIG_INT"}],
    }],
}


@unittest.skipIf(tableauhyperapi is None, "tableauhyperapi is not installed")
class ValidateTest(unittest.TestCase):
    def problems(self, columns, rows, contract=CONTRACT):
        from tableauhyperapi import (Connection, CreateMode, HyperProcess, Inserter, SqlType,
                                     TableDefinition, TableName, Telemetry)

        types = {"DATE": SqlType.date(), "BIG_INT": SqlType.big_int(), "TEXT": SqlType.text()}
        with TemporaryDirectory() as folder:
            with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                              parameters={"log_dir": folder}) as hyper, \
                    Connection(hyper.endpoint, str(Path(folder) / "t.hyper"),
                               CreateMode.CREATE_AND_REPLACE) as conn:
                conn.catalog.create_schema_if_not_exists("Extract")
                definition = TableDefinition(TableName("Extract", "days"),
                                             [TableDefinition.Column(n, types[t]) for n, t in columns])
                conn.catalog.create_table(definition)
                with Inserter(conn, definition) as inserter:
                    inserter.add_rows(rows)
                    inserter.execute()
                return validate(conn, contract)

    def test_matching_extract_passes(self):
        from datetime import date
        self.assertEqual(self.problems([("day", "DATE"), ("total", "BIG_INT")],
                                       [[date(2026, 1, 1), 10], [date(2026, 1, 2), 12]]), [])

    def test_renamed_and_retyped_columns_fail(self):
        from datetime import date
        problems = self.problems([("day", "DATE"), ("total_count", "TEXT")], [[date(2026, 1, 1), "x"]])
        self.assertIn("days.total is missing", problems)
        self.assertIn("days.total_count is not in contract 9.9", problems)

    def test_type_change_fails(self):
        problems = self.problems([("day", "TEXT"), ("total", "BIG_INT")], [["2026-01-01", 1]])
        self.assertIn("days.day is TEXT, contract says DATE", problems)

    def test_nulls_duplicates_and_empty_tables_fail(self):
        from datetime import date
        problems = self.problems([("day", "DATE"), ("total", "BIG_INT")],
                                 [[date(2026, 1, 1), 1], [date(2026, 1, 1), 2], [None, 3]])
        self.assertIn("days.day has 1 null value(s)", problems)
        self.assertIn("days: 1 duplicated key(s) on (day)", problems)
        self.assertIn("days has 0 rows, contract needs at least 1",
                      self.problems([("day", "DATE"), ("total", "BIG_INT")], []))

    def test_missing_table_fails(self):
        contract = {**CONTRACT, "tables": CONTRACT["tables"] + [
            {"name": "hours", "columns": [{"name": "hour", "type": "BIG_INT"}]}]}
        from datetime import date
        self.assertIn("table hours is missing",
                      self.problems([("day", "DATE"), ("total", "BIG_INT")], [[date(2026, 1, 1), 1]],
                                    contract))


class ContractFileTest(unittest.TestCase):
    def test_contract_lists_every_extract_table_with_valid_rules(self):
        from tableau_extract import SCHEMA, TABLES

        contract = load_contract(CONTRACT_PATH)
        self.assertEqual(contract["schema"], SCHEMA)
        self.assertEqual([t["name"] for t in contract["tables"]], [t.view for t in TABLES])
        for table in contract["tables"]:
            names = [c["name"] for c in table["columns"]]
            self.assertEqual(len(names), len(set(names)), table["name"])
            self.assertLessEqual(set(table.get("key", [])) | set(table.get("required", [])),
                                 set(names), table["name"])


if __name__ == "__main__":
    unittest.main()
