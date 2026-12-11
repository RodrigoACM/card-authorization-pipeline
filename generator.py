"""Generate synthetic (fictional) card authorization batches as JSON.

The grain is date x hour x card brand x card variant x response code. Each record
aggregates many authorizations: there are no individual transactions or card
numbers.
"""

from argparse import ArgumentParser
from datetime import date, timedelta
import json
from pathlib import Path
import random

from landing import write_once


CARD_BRANDS = ("Viva", "Blaster Card")
# Variant mix and average ticket in BRL cents. The mix gives an overall
# average ticket close to R$ 182.
CARD_VARIANTS = ("International", "Gold", "Platinum", "Black/Infinite")
VARIANT_SHARES = (0.50, 0.28, 0.16, 0.06)
VARIANT_TICKETS_CENTS = (10_500, 15_500, 28_000, 70_000)
# Requests declined for insufficient funds tend to be larger.
RESPONSE_TICKET_FACTORS = {"51": 1.6}
# Occasional very large requests declined for insufficient funds.
OUTLIER_CODE = "51"
OUTLIER_PROBABILITY = {"International": 0.01, "Gold": 0.02, "Platinum": 0.04, "Black/Infinite": 0.08}
OUTLIER_RANGE_CENTS = {
    "International": (300_000, 1_000_000),
    "Gold": (500_000, 1_500_000),
    "Platinum": (1_000_000, 3_000_000),
    "Black/Infinite": (2_000_000, 5_000_000),
}
RESPONSES = (
    ("00", "approved"),
    ("51", "declined"),
    ("55", "declined"),
    ("76", "declined"),
    ("03", "declined"),
    ("05", "declined"),
    ("91", "timeout"),
)
RESPONSE_WEIGHTS = (85, 6, 3, 2, 1, 2, 1)
# About 65% declined: above the 60% threshold in effect from 2027-02-01 and
# below the 70% threshold before it, so the same spike alerts only in February.
HIGH_DECLINE_WEIGHTS = (35, 37, 12, 7, 4, 5, 1)
WEEKDAY_MULTIPLIERS = (0.90, 0.93, 0.96, 1.00, 1.12, 1.28, 0.81)
DEFAULT_HOURLY_WEIGHTS = (
    8, 5, 4, 3, 3, 5, 10, 22, 34, 58, 86, 88,
    65, 71, 76, 81, 89, 97, 103, 109, 81, 57, 33, 17,
)
FRIDAY_HOURLY_WEIGHTS = (
    8, 5, 4, 3, 3, 5, 10, 22, 34, 55, 79, 79,
    59, 65, 69, 73, 80, 87, 119, 135, 114, 59, 33, 17,
)
SUNDAY_HOURLY_WEIGHTS = (
    8, 5, 4, 3, 3, 5, 10, 22, 34, 53, 73, 89,
    103, 106, 78, 39, 19, 13, 11, 10, 9, 8, 7, 6,
)
CHRISTMAS_EVE_HOURLY_WEIGHTS = (
    8, 5, 4, 3, 3, 5, 10, 25, 52, 91, 126, 210,
    150, 100, 31, 18, 12, 9, 8, 7, 6, 6, 5, 5,
)
# Black Friday opens at midnight, so the early hours carry an online rush.
BLACK_FRIDAY_HOURLY_WEIGHTS = (
    40, 26, 14, 7, 4, 5, 10, 22, 36, 62, 92, 96,
    76, 80, 84, 88, 94, 100, 106, 110, 86, 62, 40, 24,
)
# Black Friday weekend and Cyber Monday. The Saturday before Mother's Day
# (1.70) stays the busiest day of the year.
BLACK_FRIDAY_MULTIPLIERS = {0: 1.60, 1: 1.45, 2: 1.02, 3: 1.18}
# Files with invalid records that still honor the contract: the API lands them,
# and Silver quarantines the batch, so nothing is published for the day.
RECORD_SCENARIOS = ("duplicate_key", "unknown_code", "status_mismatch")
# Files that break the contract itself: the API refuses them with HTTP 422, and
# a copy placed straight in the landing directory is refused by the Bronze load.
CONTRACT_SCENARIOS = ("extra_column", "null_values", "wrong_type", "invalid_batch_key")
SCENARIOS = (
    ("normal", "low_volume", "zero_amount", "high_declines")
    + RECORD_SCENARIOS + CONTRACT_SCENARIOS
)
# How many records each invalid-file scenario damages.
DAMAGED_RECORDS = 3
LOW_VOLUME_SHARE = 0.28


def black_friday(year):
    """The day after the fourth Thursday of November."""
    first_of_november = date(year, 11, 1)
    first_thursday = first_of_november + timedelta(days=(3 - first_of_november.weekday()) % 7)
    return first_thursday + timedelta(days=22)


def volume_profile(day, holidays):
    """Select the daily multiplier and hourly distribution."""
    offset = (day - black_friday(day.year)).days
    if offset == 0:
        return BLACK_FRIDAY_MULTIPLIERS[0], BLACK_FRIDAY_HOURLY_WEIGHTS
    if offset == 1:
        return BLACK_FRIDAY_MULTIPLIERS[1], DEFAULT_HOURLY_WEIGHTS
    if offset == 2:
        return BLACK_FRIDAY_MULTIPLIERS[2], SUNDAY_HOURLY_WEIGHTS
    if offset == 3:
        return BLACK_FRIDAY_MULTIPLIERS[3], DEFAULT_HOURLY_WEIGHTS
    first_of_may = date(day.year, 5, 1)
    second_sunday = first_of_may + timedelta(
        days=(6 - first_of_may.weekday()) % 7 + 7
    )
    if day == second_sunday - timedelta(days=1):
        return 1.70, DEFAULT_HOURLY_WEIGHTS
    if (day.month, day.day) == (12, 24):
        return 1.39, CHRISTMAS_EVE_HOURLY_WEIGHTS
    if day in holidays or day.weekday() == 6:
        return WEEKDAY_MULTIPLIERS[6], SUNDAY_HOURLY_WEIGHTS
    if day.weekday() == 4:
        return WEEKDAY_MULTIPLIERS[4], FRIDAY_HOURLY_WEIGHTS
    return WEEKDAY_MULTIPLIERS[day.weekday()], DEFAULT_HOURLY_WEIGHTS


def allocate(total, weights):
    """Allocate integer counts while preserving the total."""
    weight_sum = sum(weights)
    quotas = [total * weight / weight_sum for weight in weights]
    counts = [int(quota) for quota in quotas]
    remainder_order = sorted(
        range(len(quotas)), key=lambda i: quotas[i] - counts[i], reverse=True
    )
    for index in remainder_order[: total - sum(counts)]:
        counts[index] += 1
    return counts


def request_amounts(rng, count, ticket, code, variant):
    """Return the group's total requested amount and its largest single request."""
    average = round(ticket * RESPONSE_TICKET_FACTORS.get(code, 1.0) * rng.uniform(0.92, 1.08))
    amount = count * average
    if count == 1:
        return amount, amount
    largest = min(amount, round(average * rng.uniform(4, 9)))
    if code == OUTLIER_CODE and rng.random() < OUTLIER_PROBABILITY[variant]:
        outlier = rng.randint(*OUTLIER_RANGE_CENTS[variant])
        amount += outlier - average
        largest = max(largest, outlier)
    return amount, largest


def damage_batch(batch, scenario, rng):
    """Break a valid batch the way the scenario describes. Returns a new dict."""
    batch = json.loads(json.dumps(batch))
    records = batch["records"]
    picked = sorted(rng.sample(range(1, len(records)), DAMAGED_RECORDS))
    if scenario == "duplicate_key":
        # Three records take the key (hour x brand x variant x code) of the record
        # before them. Counts and totals are untouched, so the file honors the contract.
        for index in picked:
            source = records[index - 1]
            for field in ("hour", "brand", "card_variant", "response_code", "status"):
                records[index][field] = source[field]
    elif scenario == "unknown_code":
        for index in picked:
            records[index]["response_code"] = "99"
            records[index]["status"] = "declined"
    elif scenario == "status_mismatch":
        approved = [i for i, r in enumerate(records) if r["response_code"] == "00"]
        for index in rng.sample(approved, DAMAGED_RECORDS):
            records[index]["status"] = "declined"
    elif scenario == "extra_column":
        for index in picked:
            records[index]["merchant_id"] = f"M-{index:05d}"
    elif scenario == "null_values":
        for index in picked:
            records[index]["brand"] = None
            records[index]["requested_amount_cents"] = None
    elif scenario == "wrong_type":
        for index in picked:
            records[index]["authorization_count"] = str(records[index]["authorization_count"])
            records[index]["hour"] = f"{records[index]['hour']:02d}h"
    elif scenario == "invalid_batch_key":
        batch["batch_id"] = f"authorizations-{batch['reference_date'].replace('-', '')}"
    else:
        raise ValueError(f"Not an invalid-file scenario: {scenario}")
    return batch


def generate_batch(day, seed=42, scenario="normal", holidays=()):
    if scenario not in SCENARIOS:
        raise ValueError(f"Unknown scenario: {scenario}")
    if scenario in RECORD_SCENARIOS + CONTRACT_SCENARIOS:
        rng = random.Random(f"{seed}:{day.isoformat()}:{scenario}")
        return damage_batch(generate_batch(day, seed, "normal", holidays), scenario, rng)

    rng = random.Random(f"{seed}:{day.isoformat()}")
    multiplier, hourly_weights = volume_profile(day, holidays)
    expected_volume = round(700_000 * multiplier)
    volume = round(expected_volume * rng.uniform(0.985, 1.015))
    if scenario == "low_volume":
        # Below the 30% review threshold even against a slightly lower baseline.
        volume = round(expected_volume * LOW_VOLUME_SHARE)

    hourly_counts = allocate(volume, hourly_weights)
    response_weights = (
        HIGH_DECLINE_WEIGHTS if scenario == "high_declines" else RESPONSE_WEIGHTS
    )
    rows = []

    for hour, hour_count in enumerate(hourly_counts):
        viva_share = rng.uniform(0.47, 0.53)
        brand_counts = allocate(hour_count, (viva_share, 1 - viva_share))
        for brand, brand_count in zip(CARD_BRANDS, brand_counts, strict=True):
            shares = [share * rng.uniform(0.95, 1.05) for share in VARIANT_SHARES]
            variant_counts = allocate(brand_count, shares)
            for variant, ticket, variant_count in zip(
                CARD_VARIANTS, VARIANT_TICKETS_CENTS, variant_counts, strict=True
            ):
                weights = [weight * rng.uniform(0.95, 1.05) for weight in response_weights]
                response_counts = allocate(variant_count, weights)
                for (code, status), count in zip(RESPONSES, response_counts, strict=True):
                    if count == 0:
                        continue
                    amount, largest = request_amounts(rng, count, ticket, code, variant)
                    if status == "approved" and scenario == "zero_amount":
                        amount = largest = 0
                    rows.append({
                        "hour": hour,
                        "brand": brand,
                        "card_variant": variant,
                        "response_code": code,
                        "status": status,
                        "authorization_count": count,
                        "requested_amount_cents": amount,
                        "max_requested_amount_cents": largest,
                    })

    return {
        "batch_id": f"authorizations-{day.isoformat()}",
        "reference_date": day.isoformat(),
        "format_version": 2,
        "row_count": len(rows),
        "authorization_count": volume,
        "records": rows,
    }


def write_batch(batch, output):
    path = output / f"{batch['batch_id']}.json"
    content = (json.dumps(batch, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    write_once(path, content)
    return path


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scenario", choices=SCENARIOS, default="normal")
    parser.add_argument(
        "--holiday", type=date.fromisoformat, action="append", default=[],
        help="Date using the Sunday profile. Repeat for multiple holidays.",
    )
    parser.add_argument("--output", type=Path, default=Path("generated-data"))
    args = parser.parse_args()
    end = args.end or args.start
    if end < args.start:
        parser.error("--end must be on or after --start")
    if end != args.start and args.scenario != "normal":
        parser.error("failure scenarios must be generated one day at a time")

    days = (end - args.start).days + 1
    holidays = set(args.holiday)
    for offset in range(days):
        day = args.start + timedelta(days=offset)
        write_batch(generate_batch(day, args.seed, args.scenario, holidays), args.output)
    print(f"Wrote or verified {days} batch file(s) in {args.output}")


if __name__ == "__main__":
    main()
