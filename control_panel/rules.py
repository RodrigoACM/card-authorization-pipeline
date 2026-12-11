"""The versioned decline-rate rule kept in the dbt seed alert_rules.csv.

A new threshold is a new version: the open version is closed the day before
the new one starts, and past versions are never edited, so reprocessing an old
date keeps the rule that applied to it. The change only takes effect after
`dbt seed` (or the next `dbt build`) and should go through a pull request.
"""

import csv
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

FIELDS = ("rule_version", "metric", "effective_from", "effective_to", "threshold", "description")
METRIC = "decline_rate"


class RuleChangeError(ValueError):
    pass


def read_rules(path: Path) -> list[dict]:
    with open(path, encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def rule_for(rules: list[dict], day: date, metric: str = METRIC) -> dict | None:
    for rule in rules:
        if rule["metric"] != metric:
            continue
        starts = date.fromisoformat(rule["effective_from"])
        ends = date.fromisoformat(rule["effective_to"]) if rule["effective_to"] else date.max
        if starts <= day <= ends:
            return rule
    return None


def latest_landed_date(landing_dir: Path) -> date | None:
    days = []
    for path in landing_dir.glob("authorizations-*.json"):
        try:
            days.append(date.fromisoformat(path.stem.removeprefix("authorizations-")))
        except ValueError:
            continue
    return max(days, default=None)


def add_version(path: Path, threshold: str, effective_from: date,
                not_before: date | None = None) -> list[dict]:
    """Close the open decline-rate version and append a new one starting on effective_from."""
    try:
        value = Decimal(str(threshold))
    except InvalidOperation:
        raise RuleChangeError("The threshold must be a number such as 0.55.") from None
    if not Decimal("0") < value < Decimal("1"):
        raise RuleChangeError("The threshold is a rate: between 0 and 1, such as 0.55 for 55%.")
    if not_before and effective_from <= not_before:
        raise RuleChangeError(
            f"Batches up to {not_before} have already landed. Start the new version after it, "
            "so published days keep the rule that applied to them."
        )

    rules = read_rules(path)
    open_rules = [r for r in rules if r["metric"] == METRIC and not r["effective_to"]]
    if len(open_rules) != 1:
        raise RuleChangeError("Expected exactly one open decline-rate version in the seed.")
    current = open_rules[0]
    if effective_from <= date.fromisoformat(current["effective_from"]):
        raise RuleChangeError(
            f"Start the new version after {current['effective_from']}, "
            f"when {current['rule_version']} begins."
        )

    numbers = [int(r["rule_version"].rsplit("_v", 1)[1]) for r in rules
               if r["metric"] == METRIC and r["rule_version"].rsplit("_v", 1)[-1].isdigit()]
    current["effective_to"] = (effective_from - timedelta(days=1)).isoformat()
    percent = (value * 100).normalize()
    rules.append({
        "rule_version": f"{METRIC}_v{max(numbers, default=0) + 1}",
        "metric": METRIC,
        "effective_from": effective_from.isoformat(),
        "effective_to": "",
        "threshold": f"{value:.2f}" if value == value.quantize(Decimal("0.01")) else str(value),
        "description": f"Alert when the decline rate is above {percent:f}%.",
    })
    _write(path, rules)
    return rules


def _write(path: Path, rules: list[dict]) -> None:
    output = NamedTemporaryFile("w", encoding="utf-8", newline="", dir=path.parent,
                                prefix=".alert-rules-", suffix=".csv", delete=False)
    try:
        with output:
            writer = csv.DictWriter(output, fieldnames=FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows({field: rule.get(field, "") for field in FIELDS} for rule in rules)
        os.replace(output.name, path)
    except BaseException:
        Path(output.name).unlink(missing_ok=True)
        raise
