"""Gold publication, reporting views, and the versioned decline-rate rule.

The unit tests always run. The PostgreSQL tests run only when
TEST_DATABASE_URL points at a disposable database and dbt is installed
(AUTH_DBT_BIN or dbt on the PATH), as in CI. They rebuild the bronze, audit,
silver, reference, and gold schemas there, so never point it at a database
you keep.
"""

from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from generator import generate_batch
from publication import PublicationOutcome, decline_alert_notification
from quality import find_dbt

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
DBT_BIN = find_dbt()
REFERENCE_DATE = date(2027, 2, 10)


def days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


class DeclineAlertEmailTest(unittest.TestCase):
    def outcome(self, **changes):
        values = dict(
            batch_id="authorizations-2027-02-10", reference_date=date(2027, 2, 10), load_id=42,
            total_volume=630_000, approved_count=218_000, declined_count=405_000,
            decline_rate=0.650113, decline_rate_threshold=0.60,
            decline_rule_version="decline_rate_v2", is_decline_alert=True,
        )
        return PublicationOutcome(**(values | changes))

    def test_alert_email_states_rate_threshold_and_rule_version(self):
        notification = decline_alert_notification(self.outcome())
        body = notification.body()
        self.assertEqual(notification.kind, "anomaly_published")
        self.assertIn("Operational anomaly published", notification.subject)
        self.assertIn("Status: published_with_alert", body)
        self.assertIn("Decline rate: 65.0%", body)
        self.assertIn("Threshold: 60%", body)
        self.assertIn("Rule version: decline_rate_v2", body)
        self.assertIn("Possible authorization issue", body)

    def test_no_alert_within_the_threshold(self):
        with self.assertRaises(ValueError):
            decline_alert_notification(self.outcome(is_decline_alert=False))


@unittest.skipUnless(TEST_DATABASE_URL and DBT_BIN, "TEST_DATABASE_URL or dbt is not available")
class GoldPostgresTest(unittest.TestCase):
    """All of February 2026 and February 1-10, 2027, with a 65% decline spike in each period."""

    @classmethod
    def setUpClass(cls):
        import psycopg
        from psycopg.conninfo import conninfo_to_dict

        from bronze import run_bronze_load
        from migrate import apply_migrations
        from publication import publish_gold
        from quality import build_silver, dbt_environment, record_quality_result

        cls.conn = psycopg.connect(TEST_DATABASE_URL, autocommit=True)
        database = cls.conn.execute("SELECT current_database()").fetchone()[0]
        apply_migrations(cls.conn, database)
        cls.conn.execute(
            "TRUNCATE bronze.authorization_records, audit.batch_publications, "
            "audit.batch_quality_results, audit.arrival_checks, audit.batch_reviews, "
            "audit.batch_reconciliation, audit.batch_loads"
        )
        cls.landing = TemporaryDirectory()
        cls.landing_dir = Path(cls.landing.name)

        scenarios = {
            date(2026, 5, 9): "high_declines",   # 65% under the 70% rule: no alert.
            date(2027, 1, 31): "high_declines",  # Last day of the 70% rule: no alert.
            date(2027, 2, 9): "zero_amount",     # Rejected: never published.
            REFERENCE_DATE: "high_declines",     # 65% under the 60% rule: alert.
        }
        cls.undecided = date(2027, 2, 3)         # Loaded, but no quality decision yet.
        cls.missing_hour = 3                     # Removed from the reference date.
        cls.batches = {}
        all_days = (
            days(date(2026, 2, 1), date(2026, 2, 28)) + [date(2026, 5, 9), date(2027, 1, 31)]
            + days(date(2027, 2, 1), REFERENCE_DATE)
        )
        for day in all_days:
            batch = generate_batch(day, scenario=scenarios.get(day, "normal"))
            if day == REFERENCE_DATE:
                records = [r for r in batch["records"] if r["hour"] != cls.missing_hour]
                batch |= {
                    "records": records,
                    "row_count": len(records),
                    "authorization_count": sum(r["authorization_count"] for r in records),
                }
            cls.batches[day] = batch
        cls.loads = {}
        for day, batch in cls.batches.items():
            cls.land(batch)
            cls.loads[day] = run_bronze_load(
                cls.conn, cls.landing_dir, batch["batch_id"], dag_id="test", dag_run_id=f"run-{day}",
            ).load_id

        info = conninfo_to_dict(TEST_DATABASE_URL)
        cls.env = dbt_environment(
            host=info.get("host", "127.0.0.1"), port=int(info.get("port", 5432)),
            dbname=info["dbname"], user=info.get("user", ""), password=info.get("password"),
        )
        cls.silver_output = build_silver(cls.conn, cls.env, dbt_bin=DBT_BIN)
        cls.outcomes = {
            day: record_quality_result(
                cls.conn, batch["batch_id"], cls.loads[day], dag_id="test", dag_run_id=f"run-{day}",
            )
            for day, batch in cls.batches.items()
            if day != cls.undecided
        }
        cls.gold_output = publish_gold(cls.conn, cls.env, dbt_bin=DBT_BIN)

    @classmethod
    def land(cls, batch):
        path = cls.landing_dir / f"{batch['batch_id']}.json"
        path.write_text(json.dumps(batch), encoding="utf-8")

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()
        cls.landing.cleanup()

    def query(self, sql, params=()):
        return self.conn.execute(sql, params).fetchall()

    def daily(self, day):
        return self.conn.execute(
            """
            SELECT decline_rate, decline_rate_threshold, decline_rule_version, is_decline_alert
            FROM gold.fct_daily_authorizations WHERE reference_date = %s
            """,
            (day,),
        ).fetchone()

    def test_silver_build_leaves_gold_to_publication(self):
        self.assertIn("ERROR=0", self.silver_output)
        self.assertNotIn("fct_authorizations", self.silver_output)
        self.assertIn("ERROR=0", self.gold_output)
        self.assertIn("fct_daily_authorizations", self.gold_output)

    def test_only_accepted_loads_are_published(self):
        self.assertEqual(self.outcomes[date(2027, 2, 9)].outcome, "rejected")
        published = {row[0] for row in self.query("SELECT reference_date FROM gold.fct_daily_authorizations")}
        expected = set(self.batches) - {date(2027, 2, 9), self.undecided}
        self.assertEqual(published, expected)
        self.assertTrue(all(self.outcomes[day].accepted for day in expected))

    def test_threshold_follows_the_reference_date(self):
        spring, last_january, reference = (
            self.daily(date(2026, 5, 9)), self.daily(date(2027, 1, 31)), self.daily(REFERENCE_DATE)
        )
        for row in (spring, last_january, reference):
            self.assertAlmostEqual(float(row[0]), 0.65, delta=0.02)
        self.assertEqual(spring[1:], (Decimal("0.70"), "decline_rate_v1", False))
        self.assertEqual(last_january[1:], (Decimal("0.70"), "decline_rate_v1", False))
        self.assertEqual(reference[1:], (Decimal("0.60"), "decline_rate_v2", True))
        normal_february = self.daily(date(2027, 2, 1))
        self.assertEqual(normal_february[1:], (Decimal("0.60"), "decline_rate_v2", False))
        alerts = self.query("SELECT reference_date FROM gold.fct_daily_authorizations WHERE is_decline_alert")
        self.assertEqual(alerts, [(REFERENCE_DATE,)])

    def test_report_title_flags_the_february_spike(self):
        reference_date, title, month_start = self.conn.execute(
            "SELECT reference_date, report_title, month_start FROM gold.rpt_report_context"
        ).fetchone()
        self.assertEqual(reference_date, REFERENCE_DATE)
        self.assertEqual(title, "Daily authorizations 2027-02-10 · Possible authorization issue")
        self.assertEqual(month_start, date(2027, 2, 1))

    def test_daily_totals_and_weighted_ticket_match_the_batch(self):
        batch = self.batches[date(2027, 2, 2)]
        approved = [r for r in batch["records"] if r["status"] == "approved"]
        authorized = sum(r["requested_amount_cents"] for r in approved)
        approved_count = sum(r["authorization_count"] for r in approved)
        total, ticket = self.conn.execute(
            "SELECT total_count, average_ticket_brl FROM gold.fct_daily_authorizations "
            "WHERE reference_date = '2027-02-02'"
        ).fetchone()
        self.assertEqual(total, batch["authorization_count"])
        self.assertAlmostEqual(float(ticket), authorized / approved_count / 100, places=2)

    def published_total(self, day):
        if day in (self.undecided, date(2027, 2, 9)) or day not in self.batches:
            return None
        return self.batches[day]["authorization_count"]

    def test_recent_days_have_moving_average_and_previous_week(self):
        rows = self.query(
            """
            SELECT calendar_date, is_published, is_comparison_day, total_count,
                   moving_average_total_count, moving_average_days, previous_week_total_count
            FROM gold.rpt_recent_days ORDER BY calendar_date
            """
        )
        self.assertEqual([row[0] for row in rows], days(date(2027, 2, 1), REFERENCE_DATE))
        by_day = {row[0]: row for row in rows}
        for missing in (self.undecided, date(2027, 2, 9)):
            self.assertEqual(by_day[missing][1], False)
            self.assertIsNone(by_day[missing][3])
        self.assertEqual(
            [row[0] for row in rows if row[2]], days(date(2027, 2, 8), REFERENCE_DATE)
        )
        # Seven trailing calendar days, of which the published ones count.
        window = [
            self.published_total(day) for day in days(date(2027, 2, 4), REFERENCE_DATE)
            if self.published_total(day) is not None
        ]
        reference = by_day[REFERENCE_DATE]
        self.assertEqual(reference[5], len(window))
        self.assertAlmostEqual(float(reference[4]), sum(window) / len(window), places=1)
        self.assertIsNone(reference[6])  # 2027-02-03 has no decision.
        self.assertEqual(by_day[date(2027, 2, 8)][6], self.published_total(date(2027, 2, 1)))

    def test_month_is_compared_by_calendar_day_and_projected(self):
        rows = {row[0]: row for row in self.query(
            """
            SELECT calendar_date, total_count, previous_year_date, previous_year_total_count,
                   baseline_method, baseline_date, baseline_total_count, growth_factor,
                   is_projection, projected_total_count
            FROM gold.rpt_month_daily ORDER BY calendar_date
            """
        )}
        self.assertEqual(sorted(rows), days(date(2027, 2, 1), date(2027, 2, 28)))
        # Aligned by calendar day, not by weekday.
        self.assertEqual(rows[date(2027, 2, 13)][2:4], (
            date(2026, 2, 13), self.batches[date(2026, 2, 13)]["authorization_count"]
        ))
        # A regular day is projected from the same weekday 364 days earlier.
        thursday = rows[date(2027, 2, 11)]
        self.assertEqual(thursday[4:6], ("same_weekday_last_year", date(2026, 2, 12)))
        # Carnival 2027 is a holiday; last year's Monday is not comparable, so the
        # baseline is the median of February 2026's Sundays.
        carnival = rows[date(2027, 2, 8)]
        sundays = sorted(self.batches[date(2026, 2, d)]["authorization_count"] for d in (1, 8, 15, 22))
        self.assertEqual(carnival[4], "group_median_last_year")
        self.assertAlmostEqual(float(carnival[6]), (sundays[1] + sundays[2]) / 2, places=1)
        # Growth: actual / baseline over the elapsed published days.
        elapsed = [row for day, row in rows.items() if day <= REFERENCE_DATE and row[1] is not None]
        growth = sum(row[1] for row in elapsed) / sum(float(row[6]) for row in elapsed)
        self.assertAlmostEqual(float(thursday[7]), growth, places=5)
        self.assertEqual(thursday[9], round(float(thursday[6]) * float(thursday[7])))
        self.assertTrue(all(row[8] == (day > REFERENCE_DATE) for day, row in rows.items()))
        self.assertTrue(all(row[9] is not None for day, row in rows.items() if day > REFERENCE_DATE))
        self.assertEqual(rows[REFERENCE_DATE][9], rows[REFERENCE_DATE][1])

        summary = self.conn.execute(
            """
            SELECT month_label, cut_off_day, month_to_date_count, previous_year_month_to_date_count,
                   previous_year_month_count, projected_month_count, unpublished_elapsed_days
            FROM gold.rpt_month_summary
            """
        ).fetchone()
        february_2026 = {d: self.batches[d]["authorization_count"] for d in days(date(2026, 2, 1), date(2026, 2, 28))}
        month_to_date = sum(row[1] for row in elapsed)
        projected = month_to_date + sum(row[9] for day, row in rows.items() if day > REFERENCE_DATE)
        self.assertEqual(summary, (
            "February 2027", 10, month_to_date,
            # Like for like: the rejected 9th and the undecided 3rd are left out of last year too.
            sum(v for d, v in february_2026.items() if d.day <= 10 and d.day not in (3, 9)),
            sum(february_2026.values()),
            projected, 2,
        ))

    def test_daily_report_is_one_wide_table_for_tableau(self):
        rows = {r[0]: r[1:] for r in self.query(
            """
            SELECT calendar_date, is_recent_day, is_comparison_day, is_reference_month, is_published,
                   total_count, previous_year_total_count, projected_total_count, report_reference_date,
                   report_month_to_date_count, report_previous_year_month_to_date_count
            FROM gold.rpt_daily_report
            """
        )}
        self.assertEqual(min(rows), date(2026, 1, 1))
        self.assertEqual(max(rows), date(2027, 2, 28))
        self.assertEqual(sorted(d for d, r in rows.items() if r[0]), days(date(2027, 2, 1), REFERENCE_DATE))
        self.assertEqual(sorted(d for d, r in rows.items() if r[1]), days(date(2027, 2, 8), REFERENCE_DATE))
        self.assertEqual(sum(1 for r in rows.values() if r[2]), 28)
        self.assertEqual({r[7] for r in rows.values()}, {REFERENCE_DATE})
        self.assertIsNone(rows[date(2027, 2, 9)][4])  # Rejected: null, never zero.
        self.assertEqual(rows[date(2027, 2, 5)][5], self.batches[date(2026, 2, 5)]["authorization_count"])
        month = dict(self.query("SELECT calendar_date, projected_total_count FROM gold.rpt_month_daily"))
        self.assertEqual({d: r[6] for d, r in rows.items() if r[2]}, month)
        published = [r for d, r in rows.items() if r[2] and r[3] and d <= REFERENCE_DATE]
        self.assertEqual(rows[REFERENCE_DATE][8], sum(r[4] for r in published))
        self.assertEqual(rows[REFERENCE_DATE][9], sum(r[5] for r in published))

    def test_day_detail_by_brand_and_variant(self):
        rows = self.query(
            """
            SELECT brand, card_variant_label, total_count, authorized_amount_brl, average_ticket_brl
            FROM gold.rpt_day_detail WHERE is_reference_date
            """
        )
        self.assertEqual(len(rows), 8)
        self.assertEqual(sum(row[2] for row in rows), self.published_total(REFERENCE_DATE))
        self.assertEqual({row[1] for row in rows}, {"International", "Gold", "Platinum", "BLK/INF"})
        batch = self.batches[REFERENCE_DATE]
        viva_gold = [
            r for r in batch["records"]
            if r["brand"] == "Viva" and r["card_variant"] == "Gold" and r["status"] == "approved"
        ]
        expected = sum(r["requested_amount_cents"] for r in viva_gold) / sum(r["authorization_count"] for r in viva_gold) / 100
        ticket = next(row[4] for row in rows if row[0] == "Viva" and row[1] == "Gold")
        self.assertAlmostEqual(float(ticket), expected, places=2)

    def test_summary_has_rank_peak_hour_accumulated_and_records(self):
        row = self.conn.execute(
            """
            SELECT total_count, year_to_date_volume_rank, peak_hour, peak_hour_label,
                   peak_hour_count, month_to_date_count, year_to_date_count,
                   year_busiest_day, year_busiest_day_count, year_busiest_hour_count
            FROM gold.rpt_report_context
            """
        ).fetchone()
        published_2027 = {
            day: self.published_total(day) for day in self.batches
            if day.year == 2027 and self.published_total(day) is not None
        }
        total = published_2027[REFERENCE_DATE]
        hourly = {}
        for r in self.batches[REFERENCE_DATE]["records"]:
            hourly[r["hour"]] = hourly.get(r["hour"], 0) + r["authorization_count"]
        peak = max(hourly, key=hourly.get)
        busiest = max(published_2027, key=published_2027.get)
        self.assertEqual(row[0], total)
        self.assertEqual(row[1], 1 + sum(1 for v in published_2027.values() if v > total))
        self.assertEqual(row[2:5], (peak, f"{peak:02d}h-{peak + 1:02d}h", hourly[peak]))
        self.assertEqual(row[5], sum(v for d, v in published_2027.items() if d.month == 2))
        self.assertEqual(row[6], sum(published_2027.values()))
        self.assertEqual(row[7:9], (busiest, published_2027[busiest]))
        self.assertGreaterEqual(row[9], row[4])

    def test_hourly_curve_has_72_hours_and_missing_hours_are_not_zero(self):
        rows = self.query(
            """
            SELECT hour_start, bool_and(is_missing_hour), sum(total_count)
            FROM gold.rpt_hourly_72h GROUP BY hour_start ORDER BY hour_start
            """
        )
        self.assertEqual(len(rows), 72)
        self.assertEqual(rows[0][0].date(), date(2027, 2, 8))
        missing = [row[0] for row in rows if row[1]]
        # The rejected day is missing as a whole, and one hour of the reference date.
        self.assertEqual(len(missing), 25)
        self.assertTrue(all(row[2] is None for row in rows if row[1]))
        self.assertIn(
            (REFERENCE_DATE.isoformat(), self.missing_hour),
            {(m.date().isoformat(), m.hour) for m in missing},
        )
        self.assertTrue(all(row[2] > 0 for row in rows if not row[1]))

    def test_daily_report_hours_relate_to_the_day_table_without_name_clashes(self):
        hour_columns = {r[0] for r in self.query(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'gold' AND table_name = 'rpt_daily_report_hours'"
        )}
        day_columns = {r[0] for r in self.query(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'gold' AND table_name = 'rpt_daily_report'"
        )}
        self.assertEqual(hour_columns & day_columns, set())
        rows = self.query(
            """
            SELECT h.hour_date, sum(h.hour_total_count), d.total_count, bool_or(h.is_reference_date_hour)
            FROM gold.rpt_daily_report_hours AS h
            JOIN gold.rpt_daily_report AS d ON d.calendar_date = h.hour_date
            GROUP BY h.hour_date, d.total_count ORDER BY h.hour_date
            """
        )
        self.assertEqual([r[0] for r in rows], days(date(2027, 2, 8), REFERENCE_DATE))
        self.assertEqual([r[3] for r in rows], [False, False, True])
        # The rejected 9th has no hours and no day total: missing, never zero.
        self.assertEqual((rows[1][1], rows[1][2]), (None, None))
        for row in (rows[0], rows[2]):
            self.assertEqual(row[1], row[2])

    def test_day_ranking_covers_the_reference_year(self):
        rows = self.query(
            "SELECT reference_date, total_count, volume_rank, is_reference_date "
            "FROM gold.rpt_day_ranking ORDER BY volume_rank, reference_date"
        )
        self.assertTrue(all(row[0].year == 2027 for row in rows))
        self.assertEqual(len(rows), 9)  # 2027-01-31 and eight published February days.
        self.assertEqual(rows[0][1], max(row[1] for row in rows))
        self.assertEqual([row[0] for row in rows if row[3]], [REFERENCE_DATE])

    def test_pipeline_health_shows_where_each_day_stands(self):
        status = dict(self.query("SELECT calendar_date, pipeline_status FROM gold.rpt_pipeline_days"))
        self.assertEqual(min(status), date(2026, 2, 1))
        self.assertEqual(max(status), REFERENCE_DATE)
        self.assertEqual(status[date(2027, 2, 1)], "published")
        self.assertEqual(status[REFERENCE_DATE], "published_with_alert")
        self.assertEqual(status[date(2027, 2, 9)], "rejected")
        self.assertEqual(status[self.undecided], "awaiting_decision")
        self.assertEqual(status[date(2026, 3, 15)], "no_batch")
        published = {row[0] for row in self.query("SELECT reference_date FROM gold.fct_daily_authorizations")}
        self.assertEqual(
            {day for day, value in status.items() if value.startswith("published")}, published
        )
        reasons, group = self.conn.execute(
            "SELECT rejection_reasons, status_group FROM gold.rpt_pipeline_days WHERE calendar_date = %s",
            (date(2027, 2, 9),),
        ).fetchone()
        self.assertTrue(reasons)
        self.assertEqual(group, "Blocked")

    def test_pipeline_events_and_quarantine_explain_the_rejected_day(self):
        rejected = self.batches[date(2027, 2, 9)]["batch_id"]
        events = self.query(
            "SELECT event_type, outcome, severity FROM gold.rpt_pipeline_events WHERE batch_id = %s",
            (rejected,),
        )
        self.assertIn(("bronze_load", "loaded", "ok"), events)
        self.assertIn(("quality_decision", "rejected", "error"), events)
        quarantine = self.query(
            "SELECT quarantine_reason, row_count, batch_quarantined_row_count "
            "FROM gold.rpt_pipeline_quarantine WHERE batch_id = %s",
            (rejected,),
        )
        self.assertIn("approved_zero_amount", {row[0] for row in quarantine})
        silver_rows = self.conn.execute(
            "SELECT quarantined_row_count FROM silver.batch_quality WHERE batch_id = %s", (rejected,)
        ).fetchone()[0]
        self.assertTrue(all(row[2] == silver_rows and row[1] <= silver_rows for row in quarantine))
        self.assertEqual(
            self.query(
                "SELECT DISTINCT batch_id FROM gold.rpt_pipeline_quarantine"
            ),
            [(rejected,)],
        )

    def test_tableau_reader_reads_gold_only(self):
        import psycopg

        def as_tableau(sql):
            self.conn.execute("SET ROLE tableau_reader")
            try:
                return self.conn.execute(sql).fetchall()
            finally:
                self.conn.execute("RESET ROLE")

        for view in ("rpt_report_context", "rpt_month_daily", "rpt_pipeline_days", "rpt_pipeline_events"):
            self.assertTrue(as_tableau(f"SELECT count(*) FROM gold.{view}")[0][0] > 0, view)
        for table in ("silver.authorizations", "audit.batch_loads", "bronze.authorization_records",
                      "reference.alert_rules"):
            with self.assertRaises(psycopg.errors.InsufficientPrivilege, msg=table):
                as_tableau(f"SELECT 1 FROM {table} LIMIT 1")
        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
            as_tableau("DELETE FROM gold.fct_daily_authorizations")
        settings = dict(self.query(
            "SELECT lower(split_part(setting, '=', 1)), split_part(setting, '=', 2) "
            "FROM pg_db_role_setting AS s JOIN pg_roles AS r ON r.oid = s.setrole, "
            "unnest(s.setconfig) AS setting "
            "WHERE r.rolname = 'tableau_reader' AND s.setdatabase = "
            "(SELECT oid FROM pg_database WHERE datname = current_database())"
        ))
        self.assertEqual(settings["default_transaction_read_only"], "on")
        self.assertEqual(settings["timezone"], "America/Sao_Paulo")

    def test_tableau_extract_has_every_view_and_unique_field_names(self):
        try:
            from tableauhyperapi import Connection, HyperProcess, Telemetry
        except ImportError:
            self.skipTest("tableauhyperapi is not installed")
        import tempfile
        from pathlib import Path

        from tableau_extract import TABLES, build_extract, extract_names

        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "card_authorizations.hyper"
            counts = build_extract(self.conn, output)
            self.assertEqual(set(counts), {t.view for t in TABLES})
            self.assertEqual(list(Path(folder).glob(".building-*")), [])
            with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                              parameters={"log_dir": folder}) as hyper, \
                    Connection(hyper.endpoint, str(output)) as hyper_conn:
                for view, count in counts.items():
                    self.assertEqual(count, self.query(f"SELECT count(*) FROM gold.{view}")[0][0], view)
                    self.assertEqual(hyper_conn.execute_scalar_query(
                        f'SELECT count(*) FROM "Extract"."{view}"'), count, view)
                self.assertEqual(
                    hyper_conn.execute_scalar_query(
                        'SELECT total_count FROM "Extract".rpt_daily_report WHERE is_reference_date'),
                    self.batches[REFERENCE_DATE]["authorization_count"],
                )
                # The rejected day stays null, never zero, in the extract too.
                self.assertIsNone(hyper_conn.execute_scalar_query(
                    'SELECT total_count FROM "Extract".rpt_daily_report '
                    "WHERE calendar_date = DATE '2027-02-09'"))
        names = extract_names(self.conn)
        for main, related in (("rpt_daily_report", ["rpt_daily_report_hours"]),
                              ("rpt_pipeline_days", ["rpt_pipeline_events", "rpt_pipeline_quarantine"])):
            fields = [name for view in [main, *related] for _, name, _ in names[view]]
            self.assertEqual(len(fields), len(set(fields)), main)
        self.assertIn("event_batch_id", [name for _, name, _ in names["rpt_pipeline_events"]])

    def test_extract_that_breaks_its_contract_never_replaces_the_published_one(self):
        try:
            import tableauhyperapi  # noqa: F401
        except ImportError:
            self.skipTest("tableauhyperapi is not installed")
        import copy
        import tempfile
        from pathlib import Path

        from extract_contract import ExtractContractError, check_file, load_contract
        from tableau_extract import build_extract, previous_path

        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "card_authorizations.hyper"
            build_extract(self.conn, output)  # Validated against the versioned contract.
            self.assertEqual(check_file(output), [])
            published = output.read_bytes()

            broken = copy.deepcopy(load_contract())
            broken["tables"][0]["columns"][1]["name"] = "renamed_in_tableau"
            with self.assertRaises(ExtractContractError) as raised:
                build_extract(self.conn, output, broken)
            self.assertIn("rpt_daily_report.renamed_in_tableau is missing", raised.exception.problems)
            self.assertEqual(output.read_bytes(), published)
            self.assertFalse(previous_path(output).exists())
            self.assertEqual(list(Path(folder).glob(".building-*")), [])

            build_extract(self.conn, output)
            self.assertEqual(previous_path(output).read_bytes(), published)

    def test_every_load_reconciles_from_manifest_to_gold(self):
        from reconciliation import check_all

        self.assertEqual(check_all(self.conn), [])

    def test_reconciliation_is_recorded_per_layer(self):
        from reconciliation import reconcile

        batch = self.batches[REFERENCE_DATE]
        load_id = self.loads[REFERENCE_DATE]
        silver = reconcile(self.conn, "silver", batch["batch_id"], load_id,
                           dag_id="test", dag_run_id="reconcile")
        gold = reconcile(self.conn, "gold", batch["batch_id"], load_id,
                         dag_id="test", dag_run_id="reconcile")
        self.assertEqual([layer.stage for layer in silver + gold],
                         ["manifest", "bronze", "silver_and_quarantine", "gold", "gold_daily"])
        self.assertEqual({layer.authorization_count for layer in silver + gold},
                         {batch["authorization_count"]})
        self.assertEqual(len({layer.amount_cents for layer in silver[1:] + gold}), 1)
        rows = self.query(
            "SELECT checkpoint, stage, matches FROM audit.batch_reconciliation "
            "WHERE batch_id = %s AND dag_run_id = 'reconcile' ORDER BY reconciliation_id",
            (batch["batch_id"],),
        )
        self.assertEqual(rows, [
            ("silver", "manifest", True), ("silver", "bronze", True),
            ("silver", "silver_and_quarantine", True), ("gold", "gold", True),
            ("gold", "gold_daily", True),
        ])

    def test_quarantined_batch_reconciles_through_quarantine(self):
        from reconciliation import silver_layers

        day = date(2027, 2, 9)
        _, layers = silver_layers(self.conn, self.batches[day]["batch_id"], self.loads[day])
        self.assertTrue(all(layer.matches for layer in layers))
        self.assertEqual(layers[-1].row_count, self.batches[day]["row_count"])

    def test_a_record_lost_between_layers_fails_the_reconciliation(self):
        import psycopg

        from reconciliation import ReconciliationError, reconcile

        day = date(2027, 2, 2)
        batch_id = self.batches[day]["batch_id"]
        with self.assertRaises(psycopg.errors.QueryCanceled):  # Rolls the changes back.
            with self.conn.transaction():
                self.conn.execute(
                    "DELETE FROM silver.authorizations WHERE batch_id = %s "
                    "AND record_number = 1", (batch_id,))
                with self.assertRaises(ReconciliationError) as raised:
                    reconcile(self.conn, "silver", batch_id, self.loads[day],
                              dag_id="test", dag_run_id="lost-record")
                self.assertIn("silver_and_quarantine: rows", str(raised.exception))
                with self.assertRaises(ReconciliationError) as raised:
                    reconcile(self.conn, "gold", batch_id, self.loads[day],
                              dag_id="test", dag_run_id="lost-record")
                self.assertIn("gold: rows", str(raised.exception))
                mismatched = self.query(
                    "SELECT stage FROM audit.batch_reconciliation "
                    "WHERE dag_run_id = 'lost-record' AND NOT matches ORDER BY stage")
                self.assertEqual(mismatched, [("gold",), ("silver_and_quarantine",)])
                raise psycopg.errors.QueryCanceled("roll back")

    def test_extract_whose_totals_differ_from_gold_is_detected(self):
        try:
            from tableauhyperapi import Connection, HyperProcess, Telemetry
        except ImportError:
            self.skipTest("tableauhyperapi is not installed")
        import psycopg
        import tempfile

        from reconciliation import extract_layer
        from tableau_extract import build_extract

        layers = []
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "card_authorizations.hyper"
            build_extract(self.conn, output, on_reconciled=layers.append)
            self.assertTrue(layers[0].matches, layers[0].difference)
            published = len([d for d in self.batches if d not in (self.undecided, date(2027, 2, 9))])
            self.assertEqual(layers[0].row_count, published)
            with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                              parameters={"log_dir": folder}) as hyper, \
                    Connection(hyper.endpoint, str(output)) as hyper_conn:
                with self.assertRaises(psycopg.errors.QueryCanceled):
                    with self.conn.transaction():
                        self.conn.execute(
                            "UPDATE gold.fct_daily_authorizations SET total_count = total_count + 1 "
                            "WHERE reference_date = %s", (REFERENCE_DATE,))
                        layer = extract_layer(self.conn, hyper_conn)
                        raise psycopg.errors.QueryCanceled("roll back")
        self.assertFalse(layer.matches)
        self.assertIn(str(REFERENCE_DATE), layer.difference)

    def test_alert_is_emailed_once_per_content_and_suppressed_in_a_backfill(self):
        import psycopg

        from publication import audit_and_alert, read_publication

        outcome = read_publication(
            self.conn, self.batches[REFERENCE_DATE]["batch_id"], self.loads[REFERENCE_DATE]
        )
        sent = []

        def fail(notification):
            raise OSError("SMTP down")

        def status(run):
            return self.query(
                "SELECT alert_status, is_backfill FROM audit.batch_publications "
                "WHERE dag_run_id = %s", (run,))

        with self.assertRaises(psycopg.errors.QueryCanceled):  # Rolls the audit rows back.
            with self.conn.transaction():
                common = dict(dag_id="test", log=lambda line: None)
                # A retried task finds its own row and never emails twice.
                self.assertEqual(audit_and_alert(self.conn, outcome, sent.append,
                                                 dag_run_id="regular", **common), "sent")
                self.assertEqual(audit_and_alert(self.conn, outcome, sent.append,
                                                 dag_run_id="regular", **common), "sent")
                self.assertEqual(len(sent), 1)
                self.assertEqual(status("regular"), [("sent", False)])
                # A failed email is audited as such.
                self.assertEqual(audit_and_alert(self.conn, outcome, fail,
                                                 dag_run_id="smtp-down", **common), "send_failed")
                self.assertEqual(status("smtp-down"), [("send_failed", False)])
                # A backfill keeps the alert on record without emailing it.
                self.assertEqual(audit_and_alert(self.conn, outcome, sent.append, backfill=True,
                                                 dag_run_id="backfill", **common), "suppressed")
                self.assertEqual(len(sent), 1)
                self.assertEqual(status("backfill"), [("suppressed", True)])
                event = self.query(
                    "SELECT severity, detail FROM gold.rpt_pipeline_events "
                    "WHERE dag_run_id = 'backfill'")
                self.assertEqual(event[0][0], "warning")
                self.assertIn("suppressed (backfill)", event[0][1])
                # A later regular run of the same bytes (the API's retry run
                # after a failed first run) does not email the alert again.
                retry_load = self.conn.execute(
                    """
                    INSERT INTO audit.batch_loads (
                        batch_id, reference_date, status, dag_id, dag_run_id, content_sha256
                    )
                    SELECT batch_id, reference_date, 'running', dag_id, 'retry-run', content_sha256
                    FROM audit.batch_loads WHERE load_id = %s
                    RETURNING load_id
                    """,
                    (outcome.load_id,),
                ).fetchone()[0]
                retried = replace(outcome, load_id=retry_load)
                self.assertEqual(audit_and_alert(self.conn, retried, sent.append,
                                                 dag_run_id="retry-run", **common), "suppressed")
                self.assertEqual(len(sent), 1)
                self.assertEqual(status("retry-run"), [("suppressed", False)])
                # Other bytes for the same day are a new content: emailed.
                self.conn.execute(
                    "UPDATE audit.batch_loads SET content_sha256 = %s WHERE load_id = %s",
                    ("f" * 64, retry_load),
                )
                self.assertEqual(audit_and_alert(self.conn, retried, sent.append,
                                                 dag_run_id="new-bytes", **common), "sent")
                self.assertEqual(len(sent), 2)
                raise psycopg.errors.QueryCanceled("roll back")

    def test_trace_page_reads_a_batch_layer_by_layer(self):
        import psycopg

        from control_panel import trace
        from control_panel.config import Settings

        database = self.conn.execute("SELECT current_database()").fetchone()[0]
        settings = Settings.from_env({"AUTH_DB_NAME": database})
        reader = dict(
            connector=lambda s: psycopg.connect(
                TEST_DATABASE_URL, options="-c default_transaction_read_only=on"),
            expected_database=database,
        )
        batch = self.batches[REFERENCE_DATE]
        found = trace.batch_trace(settings, batch["batch_id"], **reader)
        self.assertEqual([layer["stage"] for layer in found["layers"]],
                         ["manifest", "bronze", "silver_and_quarantine", "gold", "gold_daily"])
        self.assertTrue(all(layer["matches"] for layer in found["layers"]))
        self.assertEqual({e["kind"] for e in found["events"]} >= {"load", "quality"}, True)

        page = trace.layer_page(settings, batch["batch_id"], "silver", 1, **reader)
        self.assertEqual((page["total"], len(page["rows"])), (batch["row_count"], trace.PAGE_SIZE))
        self.assertEqual(page["rows"][0]["record_number"], trace.PAGE_SIZE + 1)
        rejected = trace.layer_page(settings, self.batches[date(2027, 2, 9)]["batch_id"],
                                    "quarantine", 0, **reader)
        self.assertEqual(rejected["columns"][0]["name"], "quarantine_reasons")

        steps = trace.column_lineage(settings, "gold", "brand", **reader)["steps"]
        self.assertEqual([s["node"] for s in steps], [
            "fct_authorizations", "authorizations", "int_authorization_records_checked",
            "authorization_records"])
        computed = trace.column_lineage(settings, "gold", "declined_count", **reader)["steps"]
        self.assertTrue(computed[0]["computed_here"])
        self.assertIn("declined", computed[0]["sql"])
        with self.assertRaises(trace.NotFound):
            trace.batch_trace(settings, "authorizations-1999-01-01", **reader)
        with self.assertRaises(trace.NotFound):
            trace.column_lineage(settings, "gold", "no_such_column", **reader)

    def test_publication_is_audited_and_the_alert_is_emailed_once(self):
        from publication import NotPublished, read_publication, record_publication

        outcome = read_publication(
            self.conn, self.batches[REFERENCE_DATE]["batch_id"], self.loads[REFERENCE_DATE]
        )
        self.assertTrue(outcome.is_decline_alert)
        self.assertIn("Rule version: decline_rate_v2", decline_alert_notification(outcome).body())
        record_publication(
            self.conn, outcome, alert_status="sent", dag_id="test", dag_run_id="publish",
        )
        row = self.conn.execute(
            "SELECT decline_rule_version, decline_rate_threshold, is_decline_alert, alert_status "
            "FROM audit.batch_publications WHERE batch_id = %s",
            (outcome.batch_id,),
        ).fetchone()
        self.assertEqual(row, ("decline_rate_v2", Decimal("0.60"), True, "sent"))
        import psycopg

        with self.assertRaises(psycopg.errors.CheckViolation):  # An alert must be emailed.
            record_publication(
                self.conn, outcome, alert_status="not_needed", dag_id="test", dag_run_id="bad",
            )
        with self.assertRaises(NotPublished):
            read_publication(
                self.conn, self.batches[date(2027, 2, 9)]["batch_id"], self.loads[date(2027, 2, 9)]
            )

    def test_reprocessing_an_old_day_keeps_the_rule_of_its_date(self):
        """Reloads 2026-05-09 with the same content; the other days are unchanged."""
        from bronze import run_bronze_load
        from publication import publish_gold, read_publication
        from quality import StaleLoad, build_silver, record_quality_result

        day = date(2026, 5, 9)
        batch = self.batches[day]
        new_load = run_bronze_load(
            self.conn, self.landing_dir, batch["batch_id"], dag_id="test", dag_run_id="reprocess",
        ).load_id
        build_silver(self.conn, self.env, dbt_bin=DBT_BIN)
        record_quality_result(self.conn, batch["batch_id"], new_load, dag_id="test", dag_run_id="reprocess")
        publish_gold(self.conn, self.env, dbt_bin=DBT_BIN)
        outcome = read_publication(self.conn, batch["batch_id"], new_load)
        self.assertEqual(
            (outcome.decline_rate_threshold, outcome.decline_rule_version, outcome.is_decline_alert),
            (0.70, "decline_rate_v1", False),
        )
        with self.assertRaises(StaleLoad):
            read_publication(self.conn, batch["batch_id"], self.loads[day])


if __name__ == "__main__":
    unittest.main()
