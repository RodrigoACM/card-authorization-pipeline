from datetime import date, datetime
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest import mock
from urllib.error import HTTPError

from fastapi.testclient import TestClient

from control_panel import release, rules, tableau
from control_panel.app import create_app
from control_panel.batches import BatchSender, render_batch
from control_panel.config import REPOSITORY, Settings, TargetNotAllowed
from control_panel import trace
from control_panel.recent import build_query, recent_batches, recent_deployments
from control_panel.services import ServiceManager
from generator import generate_batch, write_batch


def make_settings(root: Path, **overrides) -> Settings:
    environ = {
        "AUTH_REPOSITORY_DIR": str(root),
        "AUTH_LANDING_DIR": str(root / "landing"),
    }
    environ.update(overrides)
    return Settings.from_env(environ)


class FakeSystemctl:
    def __init__(self, returncode=0):
        self.calls = []
        self.returncode = returncode

    def __call__(self, args, **kwargs):
        self.calls.append(args)
        stdout = ""
        if "show" in args:
            stdout = ("ActiveState=active\nSubState=running\n"
                      "ActiveEnterTimestamp=Fri 2026-12-11 17:00:00 -03\nNRestarts=2\nMainPID=42\n")
        return subprocess.CompletedProcess(args, self.returncode, stdout, "boom")


class RecordingPost:
    def __init__(self, status=201):
        self.calls = []
        self.status = status

    def __call__(self, url, content):
        self.calls.append((url, content))
        batch = json.loads(content)
        return self.status, {"batch_id": batch["batch_id"], "status": "landed",
                             "pipeline_trigger": "triggered"}


class PanelTestCase(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        seeds = self.root / "dbt" / "seeds"
        seeds.mkdir(parents=True)
        for name in ("holidays.csv", "alert_rules.csv"):
            shutil.copy(REPOSITORY / "dbt" / "seeds" / name, seeds / name)
        (self.root / "landing").mkdir()
        self.settings = make_settings(self.root)


class SettingsTest(PanelTestCase):
    def test_defaults_target_development(self):
        self.settings.ensure_development_target()
        self.assertEqual(self.settings.database, "autorizacoes_dev")

    def test_production_database_or_connection_is_refused(self):
        for overrides in ({"AUTH_DB_NAME": "autorizacoes_prod"},
                          {"AUTH_PIPELINE_CONN_ID": "authorization_pipeline_prod"},
                          {"AUTH_DB_NAME": "unrelated_db"}):
            with self.subTest(overrides=overrides), self.assertRaises(TargetNotAllowed):
                make_settings(self.root, **overrides).ensure_development_target()


class ServiceManagerTest(unittest.TestCase):
    def test_status_reads_systemd_and_probes_the_port(self):
        run = FakeSystemctl()
        rows = ServiceManager(run=run, probe=lambda port: port == 8080).status()
        airflow = next(row for row in rows if row["key"] == "airflow")
        self.assertEqual((airflow["active_state"], airflow["restarts"], airflow["listening"]),
                         ("active", 2, True))
        self.assertFalse(next(r for r in rows if r["key"] == "mailpit")["listening"])
        self.assertTrue(all(call[:3] == ["systemctl", "--user", "show"] for call in run.calls))

    def test_restart_only_reaches_listed_units(self):
        run = FakeSystemctl()
        manager = ServiceManager(run=run, probe=lambda port: False)
        manager.restart("mailpit")
        self.assertEqual(run.calls[-1],
                         ["systemctl", "--user", "restart", "--no-block", "auth-mailpit.service"])
        with self.assertRaises(KeyError):
            manager.restart("postgresql")

    def test_systemctl_failure_is_reported(self):
        manager = ServiceManager(run=FakeSystemctl(returncode=1), probe=lambda port: False)
        with self.assertRaisesRegex(RuntimeError, "boom"):
            manager.restart("airflow")
        self.assertEqual(manager.status()[0]["active_state"], "unavailable")


class BatchSenderTest(PanelTestCase):
    def test_new_date_is_sent_with_the_holiday_profile(self):
        post = RecordingPost()
        result = BatchSender(self.settings, post=post).send(date(2026, 4, 3))
        self.assertEqual((result["outcome"], result["http_status"]), ("sent", 201))
        url, content = post.calls[0]
        self.assertEqual(url, "http://127.0.0.1:8000/batches")
        expected = write_batch(
            generate_batch(date(2026, 4, 3), holidays={date(2026, 4, 3)}), self.root / "out"
        ).read_bytes()
        self.assertEqual(content, expected)

    def test_identical_landed_file_is_replayed(self):
        batch_id, content = render_batch(date(2026, 1, 5), "normal", set())
        (self.root / "landing" / f"{batch_id}.json").write_bytes(content)
        post = RecordingPost(status=200)
        self.assertEqual(BatchSender(self.settings, post=post).send(date(2026, 1, 5))["outcome"],
                         "sent")
        self.assertEqual(len(post.calls), 1)

    def test_different_landed_file_needs_replace(self):
        landed = self.root / "landing" / "authorizations-2027-02-03.json"
        landed.write_text("{}", encoding="utf-8")
        post = RecordingPost()
        sender = BatchSender(self.settings, post=post, now=lambda: datetime(2027, 2, 4, 9, 30))

        result = sender.send(date(2027, 2, 3), "high_declines")
        self.assertEqual(result["outcome"], "conflict")
        self.assertEqual(post.calls, [])
        self.assertTrue(landed.exists())

        result = sender.send(date(2027, 2, 3), "high_declines", replace=True)
        moved = self.root / "landing-replaced" / "authorizations-2027-02-03.20270204T093000.json"
        self.assertEqual(result["replaced_file"], str(moved))
        self.assertEqual(moved.read_text(encoding="utf-8"), "{}")
        self.assertFalse(landed.exists())
        self.assertEqual(len(post.calls), 1)

    def test_landing_delivery_writes_the_file_and_notifies_airflow(self):
        calls = []

        class Notifier:
            def notify(self, batch_id, reference_date, content_sha256):
                calls.append((batch_id, reference_date, content_sha256))
                return "triggered"

        post = RecordingPost()
        sender = BatchSender(self.settings, post=post, notifier_factory=Notifier)
        result = sender.send(date(2027, 1, 13), "invalid_batch_key", delivery="landing")
        landed = self.root / "landing" / "authorizations-2027-01-13.json"
        self.assertEqual((result["outcome"], result["pipeline_trigger"]), ("landed", "triggered"))
        self.assertEqual(post.calls, [])
        self.assertTrue(landed.exists())
        self.assertNotIn('"batch_id": "authorizations-2027-01-13"', landed.read_text(encoding="utf-8"))
        self.assertEqual(calls[0][:2], ("authorizations-2027-01-13", "2027-01-13"))
        self.assertIn("load_bronze", result["expected"])
        with self.assertRaises(ValueError):
            sender.send(date(2027, 1, 13), delivery="ftp")

    def test_refuses_production_and_bad_requests(self):
        post = RecordingPost()
        prod = make_settings(self.root, AUTH_DB_NAME="autorizacoes_prod")
        with self.assertRaises(TargetNotAllowed):
            BatchSender(prod, post=post).send(date(2026, 1, 5))
        sender = BatchSender(self.settings, post=post)
        with self.assertRaises(ValueError):
            sender.send(date(2026, 1, 5), "drop_tables")
        with self.assertRaises(ValueError):
            sender.send(date(2030, 1, 1))
        self.assertEqual(post.calls, [])


class RulesTest(PanelTestCase):
    def setUp(self):
        super().setUp()
        self.path = self.settings.seeds_dir / "alert_rules.csv"

    def test_rule_for_date(self):
        loaded = rules.read_rules(self.path)
        self.assertEqual(rules.rule_for(loaded, date(2027, 1, 31))["rule_version"], "decline_rate_v1")
        self.assertEqual(rules.rule_for(loaded, date(2027, 2, 1))["rule_version"], "decline_rate_v2")
        self.assertIsNone(rules.rule_for(loaded, date(2025, 12, 31)))

    def test_add_version_closes_the_open_one(self):
        before = self.path.read_text(encoding="utf-8").splitlines()
        rules.add_version(self.path, "0.55", date(2027, 3, 1), not_before=date(2027, 2, 10))
        after = self.path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(after[:2], before[:2])
        self.assertEqual(after[2], "decline_rate_v2,decline_rate,2027-02-01,2027-02-28,0.60,"
                                   "Alert when the decline rate is above 60%.")
        self.assertEqual(after[3], "decline_rate_v3,decline_rate,2027-03-01,,0.55,"
                                   "Alert when the decline rate is above 55%.")

    def test_add_version_refuses_past_or_invalid_changes(self):
        original = self.path.read_bytes()
        cases = [("1.2", date(2027, 3, 1), None), ("abc", date(2027, 3, 1), None),
                 ("0.5", date(2027, 2, 1), None), ("0.5", date(2027, 2, 10), date(2027, 2, 10))]
        for threshold, start, not_before in cases:
            with self.subTest(threshold=threshold, start=start):
                with self.assertRaises(rules.RuleChangeError):
                    rules.add_version(self.path, threshold, start, not_before=not_before)
        self.assertEqual(self.path.read_bytes(), original)

    def test_latest_landed_date(self):
        landing = self.root / "landing"
        self.assertIsNone(rules.latest_landed_date(landing))
        for name in ("authorizations-2026-12-31.json", "authorizations-2027-01-11.json", "notes.json"):
            (landing / name).write_text("{}", encoding="utf-8")
        self.assertEqual(rules.latest_landed_date(landing), date(2027, 1, 11))


class RecentBatchesTest(unittest.TestCase):
    def test_query_joins_only_existing_tables(self):
        base = build_query(set())
        self.assertNotIn("batch_publications", base)
        full = build_query({"audit.batch_quality_results", "audit.batch_reviews",
                            "audit.batch_publications"})
        self.assertIn("audit.batch_publications", full)
        self.assertIn("audit.batch_reviews", full)
        self.assertNotIn("batch_reconciliation", full)
        self.assertIn("bool_and(matches) AS reconciled",
                      build_query({"audit.batch_reconciliation"}))

    def test_never_connects_outside_development(self):
        with TemporaryDirectory() as root:
            prod = make_settings(Path(root), AUTH_DB_NAME="autorizacoes_prod")
            with self.assertRaises(TargetNotAllowed):
                recent_batches(prod, connector=lambda settings: self.fail("connected"))
            with self.assertRaises(TargetNotAllowed):
                recent_deployments(prod, connector=lambda settings: self.fail("connected"))


class FakeTrace:
    NotFound = trace.NotFound

    def batch_trace(self, settings, batch_id):
        trace._check_batch(batch_id)
        return {"batch_id": batch_id}

    def layer_page(self, settings, batch_id, layer, page):
        if layer not in trace.LAYERS:
            raise trace.NotFound(layer)
        return {"layer": layer, "page": page}

    def dbt_tests(self, settings):
        raise trace.NotFound("No dbt artifacts yet")

    def column_lineage(self, settings, layer, column):
        return {"layer": layer, "column": column, "steps": []}


class DbtTestsTest(PanelTestCase):
    def write_artifacts(self, which, status):
        target = self.root / "dbt" / "target"
        target.mkdir(parents=True)
        test_id = "test.card_authorizations.assert_x"
        (target / "manifest.json").write_text(json.dumps(
            {"nodes": {test_id: {"resource_type": "test", "name": "assert_x"}}}))
        (target / "run_results.json").write_text(json.dumps({
            "args": {"which": which}, "metadata": {"generated_at": "2026-12-16T01:00:00Z"},
            "results": [{"unique_id": test_id, "status": status, "failures": 0}]}))

    def test_reads_the_tests_of_a_build(self):
        self.write_artifacts("build", "pass")
        found = trace.dbt_tests(self.settings)
        self.assertEqual(found["counts"], {"pass": 1})

    def test_refuses_an_invocation_that_ran_no_tests(self):
        # dbt docs generate reports every compiled test as "success".
        self.write_artifacts("generate", "success")
        with self.assertRaises(trace.NotFound):
            trace.dbt_tests(self.settings)


class PanelAppTest(PanelTestCase):
    def setUp(self):
        super().setUp()
        self.run = FakeSystemctl()
        self.post = RecordingPost()
        self.opened = []
        app = create_app(
            self.settings,
            services=ServiceManager(run=self.run, probe=lambda port: True),
            sender=BatchSender(self.settings, post=self.post),
            recent_reader=lambda settings: [{"batch_id": "authorizations-2026-12-31"}],
            open_workbook=self.fake_open,
            deployments_reader=lambda settings: [{"commit_sha": "a" * 40, "kind": "deploy"}],
            trace_reader=FakeTrace(),
        )
        self.client = self.enterContext(TestClient(app))
        self.headers = {"X-Control-Panel": "1"}

    def fake_open(self, workbook):
        if not workbook.is_file():
            raise tableau.TableauUnavailable("missing")
        self.opened.append(workbook)
        return "C:\\workbook.twb"

    def test_pages_and_reads(self):
        page = self.client.get("/")
        self.assertIn("Control panel", page.text)
        self.assertEqual(page.headers["cache-control"], "no-cache")
        self.assertIn('href="/diagram"', page.text)
        diagram = self.client.get("/diagram")
        self.assertIn("How the pipeline works", diagram.text)
        self.assertEqual(diagram.headers["cache-control"], "no-cache")
        self.assertEqual(self.client.get("/api/services").headers["cache-control"], "no-store")
        self.assertEqual(self.client.get("/favicon.ico").headers["content-type"], "image/svg+xml")
        self.assertEqual(self.client.get("/api/overview").json()["database"], "autorizacoes_dev")
        self.assertEqual(len(self.client.get("/api/services").json()), 5)
        self.assertEqual(self.client.get("/api/batches/recent").json()[0]["batch_id"],
                         "authorizations-2026-12-31")
        self.assertEqual(self.client.get("/api/deployments").json()[0]["kind"], "deploy")
        self.assertIn("Trace", self.client.get("/trace").text)
        self.assertEqual(self.client.get("/api/trace/authorizations-2027-01-30").json()["batch_id"],
                         "authorizations-2027-01-30")
        self.assertEqual(self.client.get("/api/trace/x;drop").status_code, 404)
        self.assertEqual(self.client.get("/api/trace/authorizations-2027-01-30/layers/gold",
                                         params={"page": 2}).json()["page"], 2)
        self.assertEqual(self.client.get(
            "/api/trace/authorizations-2027-01-30/layers/audit.secrets").status_code, 404)
        self.assertEqual(self.client.get("/api/dbt/tests").status_code, 404)
        self.assertEqual(self.client.get("/api/lineage/gold/brand").json()["column"], "brand")
        rule_view = self.client.get("/api/rules", params={"on": "2027-02-15"}).json()
        self.assertEqual(rule_view["rule_in_effect"]["rule_version"], "decline_rate_v2")

    def test_writes_need_the_panel_header(self):
        response = self.client.post("/api/services/airflow/restart")
        self.assertEqual(response.status_code, 403)
        self.assertEqual(self.run.calls, [])
        response = self.client.post("/api/services/airflow/restart", headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertIn("auth-airflow.service", self.run.calls[-1])
        self.assertEqual(
            self.client.post("/api/services/nope/restart", headers=self.headers).status_code, 404
        )

    def test_tableau_status_and_open(self):
        state = self.client.get("/api/tableau").json()
        self.assertEqual(set(state["workbooks"]), {"daily", "health"})
        self.assertFalse(state["workbooks"]["daily"]["exists"])
        self.assertEqual(self.client.post("/api/tableau/open", headers=self.headers).status_code, 502)
        daily = self.root / "tableau" / "card-authorizations-daily-themes.twb"
        health = self.root / "tableau" / "card-authorizations-health.twb"
        daily.parent.mkdir()
        daily.write_text("<workbook />")
        health.write_text("<workbook />")
        workbooks = self.client.get("/api/tableau").json()["workbooks"]
        self.assertTrue(workbooks["daily"]["exists"] and workbooks["health"]["exists"])
        self.assertEqual(self.client.post("/api/tableau/open").status_code, 403)
        response = self.client.post("/api/tableau/open", headers=self.headers)
        self.assertEqual(response.json(), {"opened": "C:\\workbook.twb"})
        self.client.post("/api/tableau/open?workbook=health", headers=self.headers)
        self.assertEqual(self.opened, [daily, health])
        self.assertEqual(self.client.post("/api/tableau/open?workbook=../x",
                                          headers=self.headers).status_code, 404)
        links = [l for l in self.client.get("/api/overview").json()["links"] if "workbook" in l]
        self.assertEqual([l["label"] for l in links],
                         ["Tableau: Daily report", "Tableau: Pipeline health"])

    def test_open_workbook_hands_it_to_windows(self):
        calls = []

        def run(args, **kwargs):
            calls.append(args)
            return subprocess.CompletedProcess(args, 0, "C:\\Projetos\\x.twb\n", "")

        workbook = self.root / "x.twb"
        workbook.write_text("<workbook />")
        self.assertEqual(tableau.open_workbook(workbook, run=run, cmd="cmd.exe"), "C:\\Projetos\\x.twb")
        self.assertEqual(calls[-1], ["cmd.exe", "/c", "start", "", "C:\\Projetos\\x.twb"])
        # A systemd service has no Windows folders on PATH: use the full path.
        with mock.patch("shutil.which", return_value=None):
            self.assertEqual(tableau.cmd_exe(), "/mnt/c/Windows/System32/cmd.exe")

        def missing(args, **kwargs):
            raise FileNotFoundError(args[0])

        with self.assertRaises(tableau.TableauUnavailable):
            tableau.open_workbook(workbook, run=missing)

    def test_unknown_host_is_refused(self):
        response = self.client.get("/api/overview", headers={"Host": "evil.example:8090"})
        self.assertEqual(response.status_code, 400)

    def test_send_batch_and_add_rule(self):
        response = self.client.post("/api/batches", headers=self.headers,
                                    json={"reference_date": "2027-01-12", "scenario": "low_volume"})
        self.assertEqual(response.json()["outcome"], "sent")
        self.assertEqual(len(self.post.calls), 1)
        response = self.client.post("/api/rules", headers=self.headers,
                                    json={"threshold": "0.55", "effective_from": "2027-03-01"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["rules"][-1]["rule_version"], "decline_rate_v3")
        response = self.client.post("/api/batches", headers=self.headers,
                                    json={"reference_date": "2027-01-12", "scenario": "bogus"})
        self.assertEqual(response.status_code, 422)

    def test_production_target_blocks_writes(self):
        prod = make_settings(self.root, AUTH_PIPELINE_CONN_ID="authorization_pipeline_prod")
        client = self.enterContext(TestClient(create_app(
            prod, services=ServiceManager(run=self.run, probe=lambda port: True),
            sender=BatchSender(prod, post=self.post))))
        response = client.post("/api/batches", headers=self.headers,
                               json={"reference_date": "2027-01-12"})
        self.assertEqual(response.status_code, 409)
        response = client.post("/api/rules", headers=self.headers,
                               json={"threshold": "0.55", "effective_from": "2027-03-01"})
        self.assertEqual(response.status_code, 409)
        self.assertEqual(self.post.calls, [])


if __name__ == "__main__":
    unittest.main()


class DiagramLineageTest(unittest.TestCase):
    """The lineage on the diagram page must match the dbt project."""

    def test_lineage_matches_every_ref_and_source(self):
        import re

        page = (REPOSITORY / "control_panel" / "static" / "diagram.html").read_text(encoding="utf-8")
        entries = re.findall(r'^\s*\["([^"]+)", \d+, "(\w+)", "[^"]*", \[([^\]]*)\]\],', page, re.M)
        drawn = {name: (kind, set(re.findall(r'"([^"]+)"', parents)))
                 for name, kind, parents in entries}
        models_dir = REPOSITORY / "dbt" / "models"
        models = {path.stem: path for path in models_dir.rglob("*.sql")}
        seeds = {path.stem for path in (REPOSITORY / "dbt" / "seeds").glob("*.csv")}
        sources = set()
        for name, path in models.items():
            sql = path.read_text(encoding="utf-8")
            refs = set(re.findall(r"ref\('([^']+)'\)", sql))
            used_sources = set(re.findall(r"source\('[^']+', '([^']+)'\)", sql))
            sources |= used_sources
            self.assertIn(name, drawn, f"{name} is missing from the diagram lineage")
            self.assertEqual(drawn[name][1], refs | used_sources, f"parents of {name}")
        for name in seeds:
            self.assertEqual(drawn.get(name, ("", None))[0], "seed", f"seed {name}")
        for name in sources:
            self.assertEqual(drawn.get(name, ("", None))[0], "source", f"source {name}")
        known = set(models) | seeds | sources
        extra = {name for name, (kind, _) in drawn.items() if kind != "tableau"} - known
        self.assertEqual(extra, set(), "the diagram shows models that no longer exist")


class FakeResponse:
    def __init__(self, body, etag="e1"):
        self.body = json.dumps(body).encode()
        self.headers = {"ETag": etag, "X-RateLimit-Remaining": "4999"}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self.body


def github_routes(merged=True, promoted=True):
    """Canned answers for one change that went all the way to a release."""
    pr = {"number": 66, "title": "Show the version", "html_url": "https://github.test/pull/66",
          "state": "closed" if merged else "open", "created_at": "2026-12-16T10:00:00Z",
          "merged_at": "2026-12-16T10:05:00Z" if merged else None, "merge_commit_sha": "m1",
          "head": {"ref": "claude/version", "sha": "h1"}, "base": {"ref": "develop"},
          "user": {"login": "dev"}}
    promotion = {"number": 67, "title": "Promote", "html_url": "https://github.test/pull/67",
                 "state": "closed", "created_at": "2026-12-16T10:07:00Z",
                 "merged_at": "2026-12-16T10:09:00Z", "merge_commit_sha": "p1",
                 "head": {"ref": "develop", "sha": "m1"}, "base": {"ref": "main"},
                 "user": {"login": "dev"}}
    older = dict(promotion, number=63, created_at="2026-12-15T10:00:00Z",
                 merged_at="2026-12-15T10:01:00Z", merge_commit_sha="p0")
    pr_runs = {"workflow_runs": [{"id": 5}]}
    pr_jobs = {"jobs": [
        {"name": "Tests on ubuntu-latest", "status": "completed", "conclusion": "success"},
        {"name": "Deploy development", "status": "in_progress", "conclusion": None},
    ]}
    run = {"workflow_runs": [{"id": 9, "html_url": "https://github.test/run/9",
                              "status": "completed", "conclusion": "success"}]}
    jobs = {"jobs": [{"name": "Deploy production", "status": "completed", "conclusion": "success",
                      "steps": [{"name": "Deploy", "status": "completed",
                                 "conclusion": "success"}]}]}
    return {
        "pulls?base=develop": [pr],
        "pulls?base=main": ([promotion, older] if promoted else [older]),
        "actions/runs?head_sha": pr_runs, "actions/runs/5/jobs": pr_jobs,
        "actions/workflows/deploy.yml/runs": run, "actions/runs/9/jobs": jobs,
        "releases": [{"tag_name": "prod-2026.12.16-9", "html_url": "https://github.test/r",
                      "target_commitish": "p1"}],
        "branches/claude/version": None,
    }


class FakeOpener:
    def __init__(self, routes):
        self.routes = routes
        self.requests = []

    def __call__(self, request, timeout=None):
        self.requests.append(request)
        path = request.full_url.split("/repos/owner/repo/", 1)[1]
        for key, body in self.routes.items():
            if path.startswith(key):
                if body is None:
                    raise HTTPError(request.full_url, 404, "Not found", {}, None)
                if request.headers.get("If-none-match") == "e1":
                    raise HTTPError(request.full_url, 304, "Not modified", {}, None)
                return FakeResponse(body)
        raise AssertionError(f"unexpected {path}")


class ReleaseTest(unittest.TestCase):
    def github(self, routes=None, token="t"):
        self.opener = FakeOpener(routes or github_routes())
        return release.GitHub("owner/repo", token, opener=self.opener, ttl=0)

    def test_follows_a_change_to_its_release(self):
        flow = release.change_flow(self.github())
        self.assertEqual(flow["pull"]["number"], 66)
        self.assertEqual(flow["checks"]["status"], "succeeded")
        self.assertEqual([r["name"] for r in flow["checks"]["runs"]], ["Tests on ubuntu-latest"])
        self.assertEqual(flow["promotion"]["number"], 67)  # Not the older #63.
        self.assertEqual(flow["prod_deploy"]["jobs"][0]["steps"][0]["name"], "Deploy")
        self.assertEqual(flow["release"]["tag"], "prod-2026.12.16-9")
        self.assertTrue(flow["branch_deleted"])

    def test_an_open_change_has_no_later_stages(self):
        flow = release.change_flow(self.github(github_routes(merged=False)))
        self.assertIsNone(flow["dev_deploy"])
        self.assertIsNone(flow["promotion"])
        self.assertIsNone(flow["branch_deleted"])

    def test_etag_answers_reuse_the_cached_body(self):
        github = self.github()
        first = github.get("releases")
        second = github.get("releases")
        self.assertEqual(first, second)
        self.assertEqual(self.opener.requests[1].headers.get("If-none-match"), "e1")
        self.assertEqual(github.rate_remaining, 4999)

    def test_without_a_token_the_view_still_shows_local_versions(self):
        run = lambda args, **kwargs: subprocess.CompletedProcess(
            args, 0, "abc\x1fShow the version\x1f2026-12-16T10:00:00-03:00\n", "")
        view = release.release_view(self.github(token=None), Path("dev"), Path("prod"), run=run)
        self.assertFalse(view["github"]["connected"])
        self.assertIn("token", view["github"]["detail"])
        self.assertEqual(view["versions"]["prod"]["sha"], "abc")
        self.assertEqual(self.opener.requests, [])

    def test_token_from_file(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "token"
            path.write_text(" secret\n")
            self.assertEqual(release.read_token({}, path), "secret")
            self.assertIsNone(release.read_token({}, Path(folder) / "missing"))
        self.assertEqual(release.repository_slug("https://github.com/o/r.git"), "o/r")

    def test_endpoints_read_progress_files(self):
        with TemporaryDirectory() as folder:
            state = Path(folder)
            (state / "deploy-dev.progress.json").write_text(json.dumps({"status": "running"}))
            app = create_app(settings=make_settings(state), github=self.github(token=None),
                             state_dir=state, prod_repository=state / "prod")
            client = TestClient(app)
            self.assertEqual(client.get("/api/release/local").json(),
                             {"dev": {"status": "running"}, "prod": None})
            self.assertFalse(client.get("/api/release").json()["github"]["connected"])
            self.assertEqual(client.get("/release").status_code, 200)


class LatestReleaseTest(unittest.TestCase):
    def test_picks_the_newest_release_by_creation_time(self):
        routes = {"releases": [
            {"tag_name": "prod-8", "html_url": "u", "created_at": "2026-12-16T00:52:54Z"},
            {"tag_name": "prod-16", "html_url": "u", "created_at": "2026-12-16T08:23:35Z"},
        ]}
        github = release.GitHub("owner/repo", "t", opener=FakeOpener(routes), ttl=0)
        self.assertEqual(release.latest_release(github)["tag"], "prod-16")


class VersionLabelTest(unittest.TestCase):
    def test_production_shows_its_tag_and_development_the_next_patch(self):
        releases = [{"tag_name": "v1.0.9", "target_commitish": "old"},
                    {"tag_name": "v1.0.10", "target_commitish": "p1"},
                    {"tag_name": "prod-2026.12.16-18", "target_commitish": "p1"}]
        versions = {"dev": {"sha": "d1"}, "prod": {"sha": "p1"}}
        release.label_versions(versions, releases)
        self.assertEqual(versions["prod"]["version"], "v1.0.10")
        self.assertEqual(versions["dev"]["version"], "v1.0.11-dev")

    def test_first_semantic_release_is_1_0_0(self):
        versions = {"dev": {"sha": "d1"}, "prod": {"sha": "x"}}
        release.label_versions(versions, [{"tag_name": "prod-2026.12.16-18", "target_commitish": "x"}])
        self.assertEqual(versions["prod"]["version"], "prod-2026.12.16-18")
        self.assertEqual(versions["dev"]["version"], "v1.0.0-dev")
        self.assertIsNone(release.semver("v1.2"))
