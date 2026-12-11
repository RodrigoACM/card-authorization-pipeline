"""Generate synthetic JSON batches by date, hour, brand, and response code."""

from argparse import ArgumentParser
from datetime import date, timedelta
import json
import os
from pathlib import Path
import random
from tempfile import NamedTemporaryFile


CARD_BRANDS = ("Viva", "Blaster Card")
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
HIGH_DECLINE_WEIGHTS = (25, 42, 14, 8, 4, 6, 1)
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
SCENARIOS = ("normal", "low_volume", "zero_amount", "high_declines")


def volume_profile(day, holidays):
    """Select the daily multiplier and hourly distribution."""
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


def generate_batch(day, seed=42, scenario="normal", holidays=()):
    if scenario not in SCENARIOS:
        raise ValueError(f"Unknown scenario: {scenario}")

    rng = random.Random(f"{seed}:{day.isoformat()}")
    multiplier, hourly_weights = volume_profile(day, holidays)
    expected_volume = round(700_000 * multiplier)
    volume = round(expected_volume * rng.uniform(0.985, 1.015))
    if scenario == "low_volume":
        volume = round(expected_volume * 0.30)

    hourly_counts = allocate(volume, hourly_weights)
    response_weights = (
        HIGH_DECLINE_WEIGHTS if scenario == "high_declines" else RESPONSE_WEIGHTS
    )
    rows = []

    for hour, hour_count in enumerate(hourly_counts):
        viva_share = rng.uniform(0.47, 0.53)
        brand_counts = allocate(
            hour_count, (viva_share, 1 - viva_share)
        )
        for brand, brand_count in zip(
            CARD_BRANDS, brand_counts, strict=True
        ):
            weights = [weight * rng.uniform(0.95, 1.05) for weight in response_weights]
            response_counts = allocate(brand_count, weights)
            for (code, status), authorization_count in zip(
                RESPONSES, response_counts, strict=True
            ):
                if authorization_count == 0:
                    continue
                ticket_cents = rng.randint(10_000, 18_000)
                authorized_amount = authorization_count * ticket_cents
                if status != "approved" or scenario == "zero_amount":
                    authorized_amount = 0
                rows.append({
                    "hour": hour,
                    "brand": brand,
                    "response_code": code,
                    "status": status,
                    "authorization_count": authorization_count,
                    "authorized_amount_cents": authorized_amount,
                })

    return {
        "batch_id": f"authorizations-{day.isoformat()}",
        "reference_date": day.isoformat(),
        "format_version": 1,
        "row_count": len(rows),
        "authorization_count": volume,
        "records": rows,
    }


def write_batch(batch, output):
    output.mkdir(parents=True, exist_ok=True)
    path = output / f"{batch['batch_id']}.json"
    content = json.dumps(batch, ensure_ascii=False, indent=2) + "\n"
    output_file = NamedTemporaryFile(dir=output, delete=False)
    temp_path = Path(output_file.name)
    try:
        with output_file:
            output_file.write(content.encode("utf-8"))
        # On Windows, rename refuses an existing destination. On Linux, link provides that guarantee.
        if os.name == "nt":
            temp_path.rename(path)
        else:
            os.link(temp_path, path)
    except FileExistsError:
        if path.read_text(encoding="utf-8") != content:
            raise FileExistsError(
                f"{path} already contains a different batch for this date. Use a different output directory."
            ) from None
    finally:
        temp_path.unlink(missing_ok=True)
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
