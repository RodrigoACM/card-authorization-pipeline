from datetime import date, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from contract import AuthorizationBatch
from generator import generate_batch, write_batch


class GeneratorTest(unittest.TestCase):
    DAY = date(2026, 1, 4)

    @staticmethod
    def hourly_volumes(batch):
        volumes = [0] * 24
        for record in batch["records"]:
            volumes[record["hour"]] += record["authorization_count"]
        return volumes

    def test_typical_week_has_distinct_daily_profiles(self):
        days = [self.DAY + timedelta(days=i) for i in range(7)]
        batches = [generate_batch(day) for day in days]
        volumes = [batch["authorization_count"] for batch in batches]
        self.assertEqual(volumes, sorted(volumes))

        monday = self.hourly_volumes(batches[1])
        friday = self.hourly_volumes(batches[5])
        saturday = self.hourly_volumes(batches[6])
        sunday = self.hourly_volumes(batches[0])
        self.assertGreater(monday[11], monday[12])
        self.assertGreater(monday[15], monday[14])
        self.assertGreater(monday[8], max(monday[:7]))
        self.assertEqual(monday.index(max(monday)), 19)
        self.assertAlmostEqual(
            monday[19] / sum(monday), saturday[19] / sum(saturday), delta=0.00001
        )
        self.assertGreater(sum(friday[18:21]) / sum(friday), sum(monday[18:21]) / sum(monday))
        self.assertEqual(sunday.index(max(sunday)), 13)
        self.assertLess(sunday[16], sunday[8])

        holiday = self.hourly_volumes(generate_batch(days[1], holidays={days[1]}))
        self.assertAlmostEqual(holiday[13] / sum(holiday), sunday[13] / sum(sunday), delta=0.00001)

    def test_daily_and_hourly_records_occur_on_different_dates(self):
        first_day = date(2026, 1, 1)
        daily_volumes = {}
        busiest_hour = (0, first_day, 0)
        for offset in range(365):
            day = first_day + timedelta(days=offset)
            batch = generate_batch(day)
            daily_volumes[day] = batch["authorization_count"]
            for hour, volume in enumerate(self.hourly_volumes(batch)):
                busiest_hour = max(busiest_hour, (volume, day, hour))
        self.assertEqual(max(daily_volumes, key=daily_volumes.get), date(2026, 5, 9))
        self.assertEqual(busiest_hour[1:], (date(2026, 12, 24), 11))
        christmas_eve = self.hourly_volumes(generate_batch(date(2026, 12, 24)))
        self.assertLess(christmas_eve[14], christmas_eve[13] / 2)

    def test_black_friday_weekend_and_cyber_monday_stand_out(self):
        from generator import black_friday

        self.assertEqual(black_friday(2026), date(2026, 11, 27))
        self.assertEqual(black_friday(2027), date(2027, 11, 26))
        volume = {
            day: generate_batch(day)["authorization_count"]
            for day in (date(2026, 11, d) for d in (20, 21, 22, 23, 27, 28, 29, 30))
        }
        friday, saturday, sunday, monday = (volume[date(2026, 11, d)] for d in (27, 28, 29, 30))
        # Each event day is well above the same weekday a week earlier.
        self.assertGreater(friday, volume[date(2026, 11, 20)] * 1.3)
        self.assertGreater(saturday, volume[date(2026, 11, 21)] * 1.1)
        self.assertGreater(sunday, volume[date(2026, 11, 22)] * 1.15)
        self.assertGreater(monday, volume[date(2026, 11, 23)] * 1.2)
        self.assertGreater(friday, saturday)
        self.assertGreater(saturday, sunday)
        midnight = self.hourly_volumes(generate_batch(date(2026, 11, 27)))[0]
        self.assertGreater(midnight, self.hourly_volumes(generate_batch(date(2026, 11, 20)))[0] * 3)

    def test_reproducible_batch_has_unique_keys_and_reconciled_totals(self):
        batch = generate_batch(self.DAY, seed=5)
        self.assertEqual(batch, generate_batch(self.DAY, seed=5))
        self.assertNotEqual(batch, generate_batch(self.DAY, seed=6))
        rows = batch["records"]
        keys = {
            (r["hour"], r["brand"], r["card_variant"], r["response_code"]) for r in rows
        }
        self.assertEqual(len(rows), len(keys))
        self.assertEqual(len(rows), batch["row_count"])
        self.assertLessEqual(len(rows), 1344)
        self.assertEqual(sum(r["authorization_count"] for r in rows), batch["authorization_count"])
        self.assertEqual({r["hour"] for r in rows}, set(range(24)))
        approved = sum(r["authorization_count"] for r in rows if r["status"] == "approved")
        self.assertAlmostEqual(approved / batch["authorization_count"], 0.85, delta=0.01)

    def test_invalid_file_scenarios_and_where_they_are_caught(self):
        from contract import AuthorizationBatch
        from generator import CONTRACT_SCENARIOS, RECORD_SCENARIOS

        for scenario in RECORD_SCENARIOS:
            with self.subTest(scenario=scenario):
                batch = generate_batch(self.DAY, scenario=scenario)
                AuthorizationBatch.model_validate_json(json.dumps(batch))  # The API lands it.
                self.assertEqual(batch, generate_batch(self.DAY, scenario=scenario))
        for scenario in CONTRACT_SCENARIOS:
            with self.subTest(scenario=scenario), self.assertRaises(ValueError):
                AuthorizationBatch.model_validate_json(json.dumps(generate_batch(self.DAY, scenario=scenario)))

        duplicated = generate_batch(self.DAY, scenario="duplicate_key")
        grains = [(r["hour"], r["brand"], r["card_variant"], r["response_code"])
                  for r in duplicated["records"]]
        self.assertEqual(len(grains) - len(set(grains)), 3)
        broken_key = generate_batch(self.DAY, scenario="invalid_batch_key")
        self.assertNotEqual(broken_key["batch_id"], f"authorizations-{self.DAY.isoformat()}")

    def test_scenarios_distinguish_invalid_data_from_operational_anomalies(self):
        normal = generate_batch(self.DAY)
        low_volume = generate_batch(self.DAY, scenario="low_volume")
        self.assertAlmostEqual(
            low_volume["authorization_count"] / normal["authorization_count"],
            0.28,
            delta=0.02,
        )
        zeroed = generate_batch(self.DAY, scenario="zero_amount")
        self.assertEqual(zeroed["authorization_count"], normal["authorization_count"])
        approved_rows = [r for r in zeroed["records"] if r["status"] == "approved"]
        self.assertTrue(all(r["requested_amount_cents"] == 0 for r in approved_rows))
        spike = generate_batch(self.DAY, scenario="high_declines")
        self.assertEqual(spike["authorization_count"], normal["authorization_count"])
        declined = sum(r["authorization_count"] for r in spike["records"] if r["status"] == "declined")
        timeout = sum(r["authorization_count"] for r in spike["records"] if r["status"] == "timeout")
        # About 65%: alerts under the 60% threshold, not under the 70% one.
        self.assertAlmostEqual(declined / (spike["authorization_count"] - timeout), 0.65, delta=0.02)
        self.assertTrue(all(r["requested_amount_cents"] > 0 for r in spike["records"]))

    def test_variants_have_scaled_tickets_and_declines_carry_value(self):
        batch = generate_batch(self.DAY)
        AuthorizationBatch.model_validate(batch)
        records = batch["records"]

        def ticket(rows):
            return sum(r["requested_amount_cents"] for r in rows) / sum(
                r["authorization_count"] for r in rows
            ) / 100

        approved = [r for r in records if r["status"] == "approved"]
        self.assertAlmostEqual(ticket(approved), 182, delta=8)
        tickets = [
            ticket([r for r in approved if r["card_variant"] == variant])
            for variant in ("International", "Gold", "Platinum", "Black/Infinite")
        ]
        self.assertEqual(tickets, sorted(tickets))
        self.assertGreater(tickets[3], 2 * tickets[2])

        declined = [r for r in records if r["status"] == "declined"]
        self.assertTrue(all(r["requested_amount_cents"] > 0 for r in declined))
        insufficient_funds = [r for r in declined if r["response_code"] == "51"]
        self.assertGreater(max(r["max_requested_amount_cents"] for r in insufficient_funds), 1_000_000)
        self.assertLess(max(r["max_requested_amount_cents"] for r in approved), 1_000_000)

    def test_retry_preserves_file_and_conflict_does_not_overwrite(self):
        with TemporaryDirectory() as directory:
            output = Path(directory)
            batch = generate_batch(self.DAY)
            path = write_batch(batch, output)
            self.assertEqual(path, write_batch(batch, output))
            with self.assertRaises(FileExistsError):
                write_batch(generate_batch(self.DAY, scenario="low_volume"), output)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), batch)
            self.assertEqual(list(output.iterdir()), [path])


if __name__ == "__main__":
    unittest.main()
