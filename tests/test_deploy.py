"""Deployment steps, with real Git repositories in temporary folders and fake
Airflow, PostgreSQL, and systemd."""

import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

import deploy
from deploy import (
    DeployError, Deployment, Environment, import_errors, pg_dump_command, plan_reinstall,
)


def git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True,
                          text=True).stdout.strip()


def commit(repo: Path, name: str, text: str) -> str:
    path = repo / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    git(repo, "add", "-A")
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", name)
    return git(repo, "rev-parse", "HEAD")


class FakeAirflow:
    def __init__(self, busy=None):
        self.busy = list(busy or [])
        self.paused_calls = []

    def set_paused(self, paused):
        self.paused_calls.append(paused)

    def busy_runs(self):
        return self.busy.pop(0) if self.busy else []


class FakeConnection:
    def __init__(self, store):
        self.store = store

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        rows = []
        if "schema_migrations" in sql:
            rows = [(v,) for v in self.store["applied"]]
        elif "status = 'succeeded'" in sql:
            last = self.store.get("last_succeeded")
            rows = [(last,)] if last else []
        elif "to_regclass" in sql:
            rows = [("audit.deployments",)]
        elif "information_schema.columns" in sql:
            rows = [(1,)] if self.store.get("kind") else []
        elif sql.strip().startswith("INSERT"):
            self.store["records"].append(params)
        return Rows(rows)


class Rows(list):
    def fetchone(self):
        return self[0] if self else None

    def fetchall(self):
        return list(self)


@unittest.skipIf(os.name == "nt", "deployments run in WSL (Linux) only")
class DeploymentTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.source = root / "source"
        self.source.mkdir()
        git(self.source, "init", "-q", "-b", "develop")
        self.first = commit(self.source, "sql/migrations/001_base.sql", "-- base")
        self.target = root / "target"
        subprocess.run(["git", "clone", "-q", "-b", "develop", str(self.source), str(self.target)],
                       check=True)
        self.env_file = root / "pipeline.env"
        self.env_file.write_text("AUTH_DB_HOST=127.0.0.1\nAIRFLOW_HOME=/tmp/airflow\n")
        self.enterContext(mock.patch.object(deploy, "STATE_DIR", root / "state"))
        self.enterContext(mock.patch.object(deploy, "BACKUP_DIR", root / "backups"))
        self.commands = []
        self.store = {"applied": ["001_base"], "records": []}
        self.notified = []
        self.healthy = True

    def environment(self, name="dev", backup=False):
        return Environment(name=name, repo=self.target, branch="develop", env_file=self.env_file,
                           target=f"{name}.target", database=f"autorizacoes_{name}",
                           dbt_target=name, health_urls=("http://127.0.0.1:1/health",),
                           backup_before_migrations=backup)

    def fake_run(self, args, **kwargs):
        if args[0] == "git":
            return subprocess.run(args, capture_output=True, text=True)
        self.commands.append(args)
        if args[0] == "psql":
            return subprocess.CompletedProcess(args, 0, "180004\n", "")
        if args[-1] == "--version":
            return subprocess.CompletedProcess(args, 0, "pg_dump (PostgreSQL) 18.4\n", "")
        if args[0] == "pg_dump":
            kwargs["stdout"].write(b"dump")
            return subprocess.CompletedProcess(args, 0, None, b"")
        if any(str(a).endswith("migrate.py") for a in args):
            self.store["applied"] = deploy.migrations_in(self.target)
        if "list-import-errors" in args:
            return subprocess.CompletedProcess(args, 0, "[]", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    def deployment(self, sha, airflow=None, **overrides):
        return Deployment(
            environment=overrides.pop("environment", self.environment()), sha=sha,
            source=self.source, run=self.fake_run, airflow=airflow or FakeAirflow(),
            connect=lambda: FakeConnection(self.store), probe=lambda url: self.healthy,
            notify=lambda *args: self.notified.append(args), sleep=lambda s: None,
            clock=iter(range(0, 100000, 10)).__next__, log=lambda line: None, **overrides,
        )

    def test_fast_forwards_restarts_checks_and_records(self):
        new = commit(self.source, "dags/new.py", "x = 1")
        airflow = FakeAirflow(busy=[["run-1"], []])
        self.deployment(new, airflow).execute()
        self.assertEqual(git(self.target, "rev-parse", "HEAD"), new)
        self.assertEqual(airflow.paused_calls, [True, False])
        self.assertIn(["systemctl", "--user", "restart", "dev.target"], self.commands)
        self.assertEqual(self.store["records"][-1][4], "succeeded")
        self.assertEqual(self.store["records"][-1][2], self.first)
        self.assertEqual(self.notified, [])

    def test_a_run_that_stopped_halfway_is_redone_from_the_last_success(self):
        # The WSL shut down during dbt build: the clone already holds the new
        # commit, but audit.deployments still names the one before it.
        new = commit(self.source, "dbt/models/x.sql", "select 1")
        git(self.target, "pull", "-q")
        self.store["last_succeeded"] = self.first
        airflow = FakeAirflow()
        self.deployment(new, airflow).execute()
        self.assertTrue(any("build" in args for args in self.commands), self.commands)
        self.assertEqual(airflow.paused_calls, [True, False])
        self.assertEqual(self.store["records"][-1][4], "succeeded")

    def test_a_repeated_successful_run_changes_nothing(self):
        new = commit(self.source, "dbt/models/x.sql", "select 1")
        git(self.target, "pull", "-q")
        self.store["last_succeeded"] = new
        self.deployment(new).execute()
        self.assertFalse(any("build" in args for args in self.commands))

    def test_progress_file_follows_the_steps(self):
        new = commit(self.source, "sql/migrations/002_more.sql", "-- more")
        progress = deploy.Progress("prod", new, run_url="https://example.test/run/1")
        self.deployment(new, environment=self.environment("prod", backup=True),
                        progress=progress).execute()
        state = json.loads(progress.path.read_text())
        self.assertEqual(progress.path.name, "deploy-prod.progress.json")
        self.assertEqual(state["status"], "succeeded")
        self.assertEqual(state["previous_sha"], self.first)
        titles = [step["title"] for step in state["steps"]]
        self.assertTrue(titles[0].startswith("Clone"))
        self.assertLess(titles.index("Back up autorizacoes_prod"), titles.index("Apply the migrations"))
        self.assertTrue(titles[-1].startswith("Unpause"))
        self.assertTrue(all(step["status"] == "succeeded" for step in state["steps"]))
        self.assertIn("Services healthy.", sum((step["lines"] for step in state["steps"]), []))

    def test_progress_file_marks_the_failed_step(self):
        new = commit(self.source, "dags/new.py", "x = 1")
        self.healthy = False
        progress = deploy.Progress("dev", new)
        with self.assertRaises(DeployError):
            self.deployment(new, health_timeout=30, progress=progress).execute()
        state = json.loads(progress.path.read_text())
        self.assertEqual(state["status"], "failed")
        self.assertIn("Not healthy", state["message"])
        self.assertEqual(state["steps"][-1]["status"], "failed")
        self.assertTrue(state["steps"][-1]["title"].startswith("Restart"))

    def test_production_backs_up_before_applying_a_migration(self):
        new = commit(self.source, "sql/migrations/002_more.sql", "-- more")
        self.deployment(new, environment=self.environment("prod", backup=True)).execute()
        dump = next(i for i, c in enumerate(self.commands) if c[0] == "pg_dump" and "-Fc" in c)
        migrate = next(i for i, c in enumerate(self.commands)
                       if any(str(a).endswith("migrate.py") for a in c))
        self.assertLess(dump, migrate)
        record = self.store["records"][-1]
        self.assertEqual(record[5], ["002_more"])
        self.assertTrue(record[6].endswith(".dump"))

    def test_busy_pipeline_times_out_without_changing_code(self):
        new = commit(self.source, "dags/new.py", "x = 1")
        airflow = FakeAirflow(busy=[["run-1"]] * 1000)
        with self.assertRaisesRegex(DeployError, "still busy"):
            self.deployment(new, airflow, quiet_timeout=60).execute()
        self.assertEqual(git(self.target, "rev-parse", "HEAD"), self.first)
        self.assertEqual(airflow.paused_calls, [True, False])
        self.assertEqual(self.store["records"][-1][4], "failed")
        self.assertEqual(len(self.notified), 1)

    def test_unhealthy_services_keep_the_dag_paused(self):
        new = commit(self.source, "dags/new.py", "x = 1")
        self.healthy = False
        airflow = FakeAirflow()
        with self.assertRaisesRegex(DeployError, "Not healthy"):
            self.deployment(new, airflow, health_timeout=30).execute()
        self.assertEqual(airflow.paused_calls, [True])
        self.assertIn("stays paused", self.store["records"][-1][8])

    def test_refuses_a_clone_on_another_branch_before_pausing(self):
        new = commit(self.source, "dags/new.py", "x = 1")
        git(self.target, "switch", "-q", "-c", "experiment")
        airflow = FakeAirflow()
        with self.assertRaisesRegex(DeployError, "not develop"):
            self.deployment(new, airflow).execute()
        self.assertEqual(airflow.paused_calls, [])

    def test_refuses_local_changes(self):
        new = commit(self.source, "dags/new.py", "x = 1")
        (self.target / "sql" / "migrations" / "001_base.sql").write_text("-- edited")
        with self.assertRaisesRegex(DeployError, "local changes"):
            self.deployment(new).execute()

    def test_refuses_a_commit_that_is_not_a_fast_forward(self):
        commit(self.target, "local.txt", "local")
        new = commit(self.source, "dags/new.py", "x = 1")
        with self.assertRaisesRegex(DeployError, "not a fast-forward"):
            self.deployment(new).execute()

    def test_an_older_commit_than_the_deployed_one_is_skipped(self):
        older = commit(self.source, "dags/new.py", "x = 1")
        newer = commit(self.source, "dags/new.py", "x = 2")
        self.deployment(newer).execute()
        subprocess.run(["git", "-C", str(self.source), "reset", "-q", "--hard", older], check=True)
        self.commands.clear()
        airflow = FakeAirflow()
        self.deployment(older, airflow).execute()
        self.assertEqual(self.commands, [])  # Nothing restarted or migrated.
        self.assertEqual(airflow.paused_calls, [])
        self.assertEqual(self.notified, [])
        head = subprocess.run(["git", "-C", str(self.target), "rev-parse", "HEAD"],
                              capture_output=True, text=True).stdout.strip()
        self.assertEqual(head, newer)

    def test_rollback_returns_to_an_earlier_commit_and_records_it(self):
        self.store["kind"] = True
        good = commit(self.source, "dags/new.py", "x = 1")
        self.deployment(good).execute()
        bad = commit(self.source, "dags/new.py", "x = 2")
        self.deployment(bad).execute()
        airflow = FakeAirflow()
        self.deployment(good, airflow, rollback=True).execute()
        self.assertEqual(git(self.target, "rev-parse", "HEAD"), good)
        self.assertEqual(git(self.target, "rev-parse", "--abbrev-ref", "HEAD"), "develop")
        self.assertEqual(airflow.paused_calls, [True, False])
        record = self.store["records"][-1]
        self.assertEqual((record[1], record[2], record[4], record[-1]),
                         (good, bad, "succeeded", "rollback"))
        # The next merge fast-forwards from the rolled-back commit as usual.
        fixed = commit(self.source, "dags/new.py", "x = 3")
        self.deployment(fixed).execute()
        self.assertEqual(git(self.target, "rev-parse", "HEAD"), fixed)
        self.assertEqual(self.store["records"][-1][-1], "deploy")

    def test_rollback_never_goes_behind_an_applied_migration(self):
        migrated = commit(self.source, "sql/migrations/002_more.sql", "-- more")
        self.deployment(migrated).execute()
        self.assertIn("002_more", self.store["applied"])
        airflow = FakeAirflow()
        with self.assertRaisesRegex(DeployError, "Migrations only go forward"):
            self.deployment(self.first, airflow, rollback=True).execute()
        self.assertEqual(git(self.target, "rev-parse", "HEAD"), migrated)
        self.assertEqual(airflow.paused_calls, [])
        self.assertEqual(self.store["records"][-1][4], "failed")

    def test_rollback_only_goes_back(self):
        newer = commit(self.source, "dags/new.py", "x = 1")
        with self.assertRaisesRegex(DeployError, "only goes back"):
            self.deployment(newer, rollback=True).execute()
        with self.assertRaisesRegex(DeployError, "only goes back"):
            self.deployment(self.first, rollback=True).execute()


class ImportErrorsTest(unittest.TestCase):
    def test_airflow_warnings_before_the_json_are_ignored(self):
        output = ("2026-12-16T00:20:55Z [warning  ] FileType is deprecated. [py.warnings]\n"
                  "You might need to install the graphviz package.\n[]")
        self.assertEqual(import_errors(output), [])
        self.assertEqual(import_errors("No data found"), [])
        self.assertEqual(import_errors('[warning] x\n[\n  {"filename": "a.py", "error": "boom"}\n]'),
                         [{"filename": "a.py", "error": "boom"}])
        self.assertEqual(import_errors("Traceback: something broke"), ["Traceback: something broke"])


class PlanTest(unittest.TestCase):
    def test_only_what_changed_is_reinstalled(self):
        self.assertEqual(plan_reinstall(["dags/a.py"]), dict.fromkeys(
            ("python", "dbt_env", "units", "dbt_models", "extract"), False))
        plan = plan_reinstall(["requirements.txt", "dbt/models/gold/x.sql", "ops/systemd-prod/a"])
        self.assertTrue(plan["python"] and plan["dbt_models"] and plan["extract"] and plan["units"])
        self.assertFalse(plan["dbt_env"])


class PgDumpTest(unittest.TestCase):
    def test_refuses_a_pg_dump_older_than_the_server(self):
        def run(args, **kwargs):
            if args[0] == "psql":
                return subprocess.CompletedProcess(args, 0, "180004\n", "")
            return subprocess.CompletedProcess(args, 0, "pg_dump (PostgreSQL) 16.9\n", "")
        with mock.patch.object(Path, "glob", return_value=[]):
            with self.assertRaisesRegex(DeployError, "No pg_dump 18"):
                pg_dump_command(run, {}, "autorizacoes_prod")


if __name__ == "__main__":
    unittest.main()
