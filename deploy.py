"""Deploy an approved commit to the local development or production stack.

    python deploy.py --environment dev  --sha <commit> --source <checkout>
    python deploy.py --environment prod --sha <commit> --source <checkout>

The GitHub Actions workflow ``deploy.yml`` runs this on the self-hosted runner
after a merge: a push to ``develop`` deploys development, a push to ``main``
deploys production. ``--source`` is the runner's checkout of that commit, so
the target clone fetches it locally and needs no GitHub credentials.

Steps, each logged:

1. Take the environment's deploy lock; refuse a clone with local changes, on
   another branch, or one that cannot fast-forward to the commit.
2. Pause the batch DAG and wait until no task is running (a run waiting for
   a low-volume review may stay deferred: the triggerer resumes it).
3. Fast-forward the clone to the commit.
4. Reinstall dependencies or service units only when their files changed.
5. Apply pending migrations; in production, back the database up first.
6. When dbt changed, rebuild the models and the Tableau extract.
7. Restart the services, check their health and the DAG imports.
8. Unpause the DAG and record the deployment in ``audit.deployments``.

While it runs, every step and log line also goes to a small JSON file in the
state folder (``deploy-<environment>.progress.json``), which the control
panel's Release page reads to show the deployment live.

With ``--rollback`` (workflow ``rollback.yml``, started by hand) the commit
must be an earlier one of the clone's own history, and none of the migrations
already applied may be missing from it: migrations only go forward. The clone
is reset to it and the same steps follow.

A failure records the deployment as failed and emails the test inbox. If it
happened after the code changed, the DAG stays paused until a deployment
succeeds, so no batch runs on a half-updated stack.
"""

from argparse import ArgumentParser
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

HOME = Path.home()
CONFIG_DIR = HOME / ".config" / "card-authorization-pipeline"
STATE_DIR = HOME / ".local" / "state" / "card-authorization-pipeline"
BACKUP_DIR = HOME / "backups" / "card-authorization-pipeline"
DAG_ID = "authorization_batch_bronze"
BUSY_STATES = {"running", "queued", "scheduled", "up_for_retry", "up_for_reschedule", "restarting"}
KEEP_BACKUPS = 5


@dataclass(frozen=True)
class Environment:
    name: str
    repo: Path
    branch: str
    env_file: Path
    target: str
    database: str
    dbt_target: str
    health_urls: tuple[str, ...]
    backup_before_migrations: bool


def environments() -> dict[str, Environment]:
    return {
        "dev": Environment(
            name="dev",
            repo=Path(os.getenv("AUTH_DEV_DIR", "/mnt/c/Projetos/Pipeline")),
            branch="develop",
            env_file=CONFIG_DIR / "pipeline.env",
            target="card-authorization-pipeline.target",
            database="autorizacoes_dev",
            dbt_target="dev",
            health_urls=("http://127.0.0.1:8080/api/v2/monitor/health",
                         "http://127.0.0.1:8000/docs",
                         "http://127.0.0.1:8090/api/overview"),
            backup_before_migrations=False,
        ),
        "prod": Environment(
            name="prod",
            repo=Path(os.getenv("AUTH_PROD_DIR", "/mnt/c/Projetos/Pipeline-prod")),
            branch="main",
            env_file=CONFIG_DIR / "prod.env",
            target="card-authorization-pipeline-prod.target",
            database="autorizacoes_prod",
            dbt_target="prod",
            health_urls=("http://127.0.0.1:8180/api/v2/monitor/health",
                         "http://127.0.0.1:8100/docs"),
            backup_before_migrations=True,
        ),
    }


class DeployError(RuntimeError):
    """A step failed; the message says which and what to do."""


class Superseded(Exception):
    """A newer commit than this one is already deployed."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Progress:
    """The deployment as it happens, rewritten atomically after each change.

    Read by the control panel (``control_panel/release.py``); never read back
    here, so a broken file can only blank the page, not the deployment.
    """

    MAX_LINES = 40

    def __init__(self, environment: str, sha: str, kind: str = "deploy",
                 run_url: str | None = None, folder: Path | None = None):
        self.path = (folder or STATE_DIR) / f"deploy-{environment}.progress.json"
        self.state = {
            "environment": environment, "sha": sha, "kind": kind, "run_url": run_url,
            "previous_sha": None, "status": "running", "message": None,
            "started_at": utc_now(), "finished_at": None, "steps": [],
        }

    def _current(self) -> dict | None:
        steps = self.state["steps"]
        return steps[-1] if steps and steps[-1]["status"] == "running" else None

    def _close(self, status: str) -> None:
        if (step := self._current()) is not None:
            step["status"] = status
            step["finished_at"] = utc_now()

    def step(self, title: str) -> None:
        self._close("succeeded")
        self.state["steps"].append({"title": title, "status": "running",
                                    "started_at": utc_now(), "finished_at": None, "lines": []})
        self.write()

    def line(self, text: str) -> None:
        if text.startswith("== "):
            return  # The step title itself.
        target = self._current()
        lines = target["lines"] if target is not None else self.state.setdefault("lines", [])
        lines.extend(part[:300] for part in text.splitlines() if part.strip())
        del lines[:-self.MAX_LINES]
        self.write()

    def note(self, **values) -> None:
        self.state.update(values)
        self.write()

    def finish(self, status: str, message: str | None = None) -> None:
        self._close("failed" if status == "failed" else "succeeded")
        self.state.update(status=status, message=message, finished_at=utc_now())
        self.write()

    def write(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.path.with_suffix(".tmp")
            temporary.write_text(json.dumps(self.state, indent=1), encoding="utf-8")
            os.replace(temporary, self.path)
        except OSError:
            pass  # The page is a view; the deployment goes on without it.


def read_env_file(path: Path) -> dict[str, str]:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


def migrations_in(repo: Path) -> list[str]:
    return sorted(path.stem for path in (repo / "sql" / "migrations").glob("*.sql"))


def plan_reinstall(changed: list[str]) -> dict[str, bool]:
    """Which slow steps a set of changed paths needs."""
    return {
        "python": any(p in ("requirements.txt", "requirements-dev.txt") for p in changed),
        "dbt_env": "requirements-dbt.txt" in changed,
        "units": any(p.startswith(("ops/systemd", "ops/install.sh", "ops/prod.sh",
                                   "ops/pipeline.env.example", "ops/prod.env.example"))
                     for p in changed),
        "dbt_models": any(p.startswith("dbt/") for p in changed),
        "extract": any(p.startswith("dbt/") or p == "tableau_extract.py" for p in changed),
    }


class Airflow:
    """The few Airflow REST calls a deployment needs."""

    def __init__(self, base_url: str, username: str, password: str, opener=urlopen):
        self.base_url, self.username, self.password = base_url.rstrip("/"), username, password
        self.opener = opener
        self._token = None

    @classmethod
    def from_env(cls, values: dict[str, str]) -> "Airflow":
        password = values.get("AIRFLOW_API_PASSWORD")
        if password is None:
            with open(values["AIRFLOW_API_PASSWORD_FILE"], encoding="utf-8") as file:
                password = json.load(file)[values["AIRFLOW_API_USERNAME"]]
        return cls(values["AIRFLOW_API_URL"], values["AIRFLOW_API_USERNAME"], password)

    def _call(self, method: str, path: str, body: dict | None = None) -> dict:
        if self._token is None:
            request = Request(self.base_url + "/auth/token", method="POST",
                              data=json.dumps({"username": self.username,
                                               "password": self.password}).encode(),
                              headers={"Content-Type": "application/json"})
            with self.opener(request, timeout=15) as response:
                self._token = json.loads(response.read())["access_token"]
        request = Request(self.base_url + path, method=method,
                          data=json.dumps(body).encode() if body is not None else None,
                          headers={"Authorization": f"Bearer {self._token}",
                                   "Content-Type": "application/json",
                                   "Accept": "application/json"})
        with self.opener(request, timeout=15) as response:
            return json.loads(response.read() or b"{}")

    def set_paused(self, paused: bool, dag_id: str = DAG_ID) -> None:
        self._call("PATCH", f"/api/v2/dags/{quote(dag_id)}", {"is_paused": paused})

    def busy_runs(self, dag_id: str = DAG_ID) -> list[str]:
        """Runs with a task that is doing work now. Deferred tasks do not count."""
        runs = self._call("GET", f"/api/v2/dags/{quote(dag_id)}/dagRuns"
                                 "?state=running&state=queued&limit=100")["dag_runs"]
        busy = []
        for run in runs:
            run_id = run["dag_run_id"]
            tasks = self._call("GET", f"/api/v2/dags/{quote(dag_id)}/dagRuns/"
                                      f"{quote(run_id, safe='')}/taskInstances")["task_instances"]
            if any(task.get("state") in BUSY_STATES for task in tasks):
                busy.append(run_id)
        return busy


@dataclass
class Deployment:
    environment: Environment
    sha: str
    source: Path
    run_url: str | None = None
    rollback: bool = False
    run: Callable = subprocess.run
    airflow: Airflow | None = None
    connect: Callable | None = None
    probe: Callable | None = None
    notify: Callable | None = None
    sleep: Callable = time.sleep
    clock: Callable = time.monotonic
    log: Callable[[str], None] = print
    quiet_timeout: float = 1800
    health_timeout: float = 300
    previous: str | None = None
    applied: list[str] = field(default_factory=list)
    backup_file: str | None = None
    code_changed: bool = False
    paused: bool = False
    progress: Progress | None = None

    # -- helpers -------------------------------------------------------------
    def sh(self, *args: str, cwd: Path | None = None, env: dict | None = None) -> str:
        result = self.run(list(args), cwd=cwd, env=env, capture_output=True, text=True)
        if result.returncode != 0:
            detail = (result.stderr or result.stdout or "").strip()[-1500:]
            raise DeployError(f"`{' '.join(args[:3])} ...` failed: {detail}")
        return (result.stdout or "").strip()

    def git(self, *args: str) -> str:
        return self.sh("git", "-C", str(self.environment.repo), *args)

    def step(self, text: str) -> None:
        if self.progress is not None:
            self.progress.step(text)
        self.log(f"== {text}")

    def say(self, text: str) -> None:
        if self.progress is not None:
            self.progress.line(text)
        self.log(text)

    # -- steps ---------------------------------------------------------------
    def check_clone(self) -> None:
        self.step(f"Clone {self.environment.repo} on {self.environment.branch}")
        branch = self.git("rev-parse", "--abbrev-ref", "HEAD")
        if branch != self.environment.branch:
            raise DeployError(f"The clone is on {branch}, not {self.environment.branch}. "
                              f"Run: git -C {self.environment.repo} switch {self.environment.branch}")
        if self.git("status", "--porcelain", "--untracked-files=no"):
            raise DeployError("The clone has local changes to tracked files. Commit or discard them.")
        self.previous = self.git("rev-parse", "HEAD")
        if self.rollback:
            self.check_rollback()
            return
        self.git("fetch", "--quiet", str(self.source), "HEAD")
        fetched = self.git("rev-parse", "FETCH_HEAD")
        if fetched != self.sha:
            raise DeployError(f"The runner checkout is at {fetched[:12]}, not {self.sha[:12]}.")
        def is_ancestor(older: str, newer: str) -> bool:
            return self.run(["git", "-C", str(self.environment.repo), "merge-base", "--is-ancestor",
                             older, newer], capture_output=True, text=True).returncode == 0

        if self.sha != self.previous and is_ancestor(self.sha, self.previous):
            raise Superseded(f"{self.previous[:12]}, newer than {self.sha[:12]}, is already "
                             "deployed; nothing to do.")
        if not is_ancestor(self.previous, self.sha):
            raise DeployError(f"{self.sha[:12]} does not descend from the deployed "
                              f"{self.previous[:12]}: not a fast-forward.")
        self.say(f"Deployed now: {self.previous[:12]}; deploying {self.sha[:12]}.")

    def check_rollback(self) -> None:
        """An older commit of the clone's own history, with no migration it lacks."""
        known = self.run(["git", "-C", str(self.environment.repo), "cat-file", "-e",
                          f"{self.sha}^{{commit}}"], capture_output=True, text=True)
        older = self.run(["git", "-C", str(self.environment.repo), "merge-base", "--is-ancestor",
                          self.sha, self.previous], capture_output=True, text=True)
        if known.returncode != 0 or older.returncode != 0 or self.sha == self.previous:
            raise DeployError(f"{self.sha[:12]} is not an earlier commit of the deployed "
                              f"{self.previous[:12]}; a rollback only goes back.")
        listed = self.git("ls-tree", "--name-only", self.sha, "sql/migrations/").splitlines()
        target = {Path(name).stem for name in listed if name.endswith(".sql")}
        with self.connect() as conn:
            applied = {row[0] for row in conn.execute("SELECT version FROM public.schema_migrations")}
        newer = sorted(applied - target)
        if newer:
            raise DeployError(
                f"{self.sha[:12]} predates migrations already applied to "
                f"{self.environment.database}: {', '.join(newer)}. Migrations only go forward; "
                "revert the change in a new pull request instead (docs/rollback.md).")
        self.say(f"Deployed now: {self.previous[:12]}; rolling back to {self.sha[:12]}.")

    def quiesce(self) -> None:
        self.step(f"Pause {DAG_ID} and wait for running tasks")
        self.airflow.set_paused(True)
        self.paused = True
        started = self.clock()
        while busy := self.airflow.busy_runs():
            if self.clock() - started > self.quiet_timeout:
                raise DeployError(f"Runs still busy after {self.quiet_timeout:.0f}s: {', '.join(busy)}. "
                                  "Nothing changed; run the deployment again later.")
            self.say(f"Waiting for {len(busy)} run(s): {', '.join(busy)}")
            self.sleep(30)

    def last_succeeded(self) -> str | None:
        """Commit of this environment's last successful deployment, if recorded."""
        try:
            with self.connect() as conn:
                if conn.execute("SELECT to_regclass('audit.deployments')").fetchone()[0] is None:
                    return None
                row = conn.execute(
                    "SELECT commit_sha FROM audit.deployments WHERE environment = %s "
                    "AND status = 'succeeded' ORDER BY deployment_id DESC LIMIT 1",
                    (self.environment.name,)).fetchone()
        except Exception as error:  # Without the history, diff against the clone as before.
            self.say(f"Could not read the deployment history ({error}).")
            return None
        return row[0] if row else None

    def diff_base(self) -> str:
        """Where the changes start: the clone's commit, or the last successful
        deployment when an interrupted run already moved the clone past it."""
        if self.rollback:
            return self.previous
        last = self.last_succeeded()
        if not last or last == self.previous:
            return self.previous
        known = self.run(["git", "-C", str(self.environment.repo), "merge-base", "--is-ancestor",
                          last, self.previous], capture_output=True, text=True)
        if known.returncode != 0:
            return self.previous
        self.say(f"The clone is at {self.previous[:12]}, but the last successful deployment was "
                 f"{last[:12]}: an earlier run stopped halfway. Redoing the steps since {last[:12]}.")
        return last

    def update_code(self) -> list[str]:
        self.step("Update the code")
        base = self.diff_base()
        changed = self.git("diff", "--name-only", base, self.sha).splitlines()
        if self.rollback:
            # The branch points back at the older commit; the next merge
            # fast-forwards from it as usual.
            self.git("reset", "--quiet", "--hard", self.sha)
        else:
            self.git("merge", "--quiet", "--ff-only", self.sha)
            self.git("update-ref", f"refs/remotes/origin/{self.environment.branch}", self.sha)
        self.code_changed = base != self.sha
        self.say(f"{len(changed)} file(s) changed.")
        return changed

    def reinstall(self, plan: dict[str, bool], env: dict[str, str]) -> None:
        repo = self.environment.repo
        if plan["dbt_env"]:
            self.step("Update the dbt environment")
            self.sh(str(HOME / ".local" / "bin" / "uv"), "pip", "install", "--quiet",
                    "--python", str(HOME / ".venvs" / "dbt" / "bin" / "python"),
                    "-r", str(repo / "requirements-dbt.txt"))
        if self.environment.name == "dev" and (plan["python"] or plan["units"]):
            self.step("Reinstall the development services (ops/install.sh --no-start)")
            self.sh("bash", str(repo / "ops" / "install.sh"), "--no-start", env=env)
        if self.environment.name == "prod":
            if plan["python"]:
                self.step("Update the Python environments")
                self.sh(str(HOME / ".venvs" / "pipeline-api" / "bin" / "python"), "-m", "pip",
                        "install", "--quiet", "-r", str(repo / "requirements.txt"))
                hyper = next(line for line in (repo / "requirements.txt").read_text().splitlines()
                             if line.startswith("tableauhyperapi=="))
                self.sh(str(HOME / ".venvs" / "airflow" / "bin" / "python"), "-m", "pip",
                        "install", "--quiet", hyper)
            if plan["units"]:
                self.step("Render the production units (ops/prod.sh units)")
                self.sh("bash", str(repo / "ops" / "prod.sh"), "units", env=env)

    def migrate(self, env: dict[str, str]) -> None:
        self.step("Migrations")
        with self.connect() as conn:
            applied = {row[0] for row in conn.execute("SELECT version FROM public.schema_migrations")}
        pending = [name for name in migrations_in(self.environment.repo) if name not in applied]
        if not pending:
            self.say("None pending.")
            return
        self.say(f"Pending: {', '.join(pending)}")
        if self.environment.backup_before_migrations:
            self.step(f"Back up {self.environment.database}")
            self.backup_file = str(self.backup(env))
            self.step("Apply the migrations")
        url = f"postgresql://{env.get('AUTH_DB_USER', 'postgres')}@{env.get('AUTH_DB_HOST', '127.0.0.1')}:" \
              f"{env.get('AUTH_DB_PORT', '5432')}/{self.environment.database}"
        self.say(self.sh(sys.executable, str(self.environment.repo / "migrate.py"),
                         "--database-url", url, "--expect-database", self.environment.database, env=env))
        self.applied = pending

    def backup(self, env: dict[str, str]) -> Path:
        BACKUP_DIR.mkdir(parents=True, exist_ok=True)
        path = BACKUP_DIR / f"{self.environment.database}-{datetime.now():%Y%m%dT%H%M%S}-{self.previous[:7]}.dump"
        command = pg_dump_command(self.run, env, self.environment.database)
        with open(path, "wb") as output:
            result = self.run(command, stdout=output, stderr=subprocess.PIPE,
                              env=pg_dump_env(command, env))
        if result.returncode != 0 or path.stat().st_size == 0:
            path.unlink(missing_ok=True)
            raise DeployError("Backup before the migrations failed; nothing was migrated: "
                              + (result.stderr or b"").decode(errors="replace")[-800:])
        for old in sorted(BACKUP_DIR.glob(f"{self.environment.database}-*.dump"))[:-KEEP_BACKUPS]:
            old.unlink()
        self.say(f"Backup: {path} ({path.stat().st_size // 1024} KB)")
        return path

    def rebuild(self, plan: dict[str, bool], env: dict[str, str]) -> None:
        repo = self.environment.repo
        if plan["dbt_models"]:
            self.step(f"dbt build --target {self.environment.dbt_target}")
            dbt = env.get("AUTH_DBT_BIN", str(HOME / ".venvs" / "dbt" / "bin" / "dbt"))
            self.sh(dbt, "build", "--target", self.environment.dbt_target,
                    "--project-dir", str(repo / "dbt"), "--profiles-dir", str(repo / "dbt"),
                    cwd=repo, env=env)
        if plan["extract"]:
            self.step("Rebuild the Tableau extract")
            try:
                self.sh("bash", str(repo / "ops" / "tableau-extract.sh"), cwd=repo,
                        env=env | {"AUTH_DB_NAME": self.environment.database})
            except DeployError as error:
                # Usually the workbook is open in Tableau; the next batch run rebuilds it.
                self.say(f"WARNING: extract not rebuilt ({error}). The previous one stays.")

    def restart_and_check(self, env: dict[str, str]) -> None:
        self.step(f"Restart {self.environment.target}")
        self.sh("systemctl", "--user", "restart", self.environment.target)
        started = self.clock()
        pending = list(self.environment.health_urls)
        while pending:
            pending = [url for url in pending if not self.probe(url)]
            if not pending:
                break
            if self.clock() - started > self.health_timeout:
                raise DeployError(f"Not healthy after {self.health_timeout:.0f}s: {', '.join(pending)}. "
                                  f"See: journalctl --user -u {self.environment.target} -n 80")
            self.sleep(10)
        self.say("Services healthy.")
        errors = self.sh(str(HOME / ".venvs" / "airflow" / "bin" / "airflow"), "dags",
                         "list-import-errors", "-o", "json", env=env)
        found = import_errors(errors)
        if found:
            raise DeployError(f"DAG import errors: {str(found)[:1500]}")
        self.say("DAGs import without errors.")

    def record(self, status: str, message: str | None = None) -> None:
        try:
            with self.connect() as conn:
                exists = conn.execute("SELECT to_regclass('audit.deployments')").fetchone()[0]
                if not exists:
                    self.say("audit.deployments does not exist yet; result only in the workflow log.")
                    return
                has_kind = conn.execute(
                    "SELECT 1 FROM information_schema.columns WHERE table_schema = 'audit' "
                    "AND table_name = 'deployments' AND column_name = 'kind'").fetchone()
                kind = "rollback" if self.rollback else "deploy"
                if has_kind is None and self.rollback:
                    message = f"Rollback. {message or ''}".strip()
                conn.execute(
                    f"""
                    INSERT INTO audit.deployments (
                        environment, commit_sha, previous_sha, branch, status,
                        migrations_applied, backup_file, workflow_run_url, message, finished_at
                        {", kind" if has_kind else ""}
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now(){", %s" if has_kind else ""})
                    """,
                    (self.environment.name, self.sha, self.previous, self.environment.branch, status,
                     self.applied, self.backup_file, self.run_url, message)
                    + ((kind,) if has_kind else ()),
                )
        except Exception as error:  # Recording must never hide the deployment's own outcome.
            self.say(f"Could not record the deployment: {error}")

    # -- whole run -----------------------------------------------------------
    def execute(self) -> None:
        env = os.environ | read_env_file(self.environment.env_file)
        with self.lock():
            try:
                self.check_clone()
                if self.progress is not None:
                    self.progress.note(previous_sha=self.previous)
                self.quiesce()
                changed = self.update_code()
                plan = plan_reinstall(changed)
                self.reinstall(plan, env)
                self.migrate(env)
                self.rebuild(plan, env)
                self.restart_and_check(env)
                self.step(f"Unpause {DAG_ID}")
                self.airflow.set_paused(False)
                self.paused = False
            except Superseded as skipped:
                # A queued job of an older merge, after a newer one already
                # reached the clone: deploying it would roll the code back.
                self.say(str(skipped))
                if self.progress is not None:
                    self.progress.finish("skipped", str(skipped))
                return
            except Exception as error:
                message = str(error)
                if self.paused and not self.code_changed:
                    self._unpause_quietly()
                    message += " The code did not change; the DAG was unpaused."
                elif self.paused:
                    message += (f" The DAG {DAG_ID} stays paused until a deployment succeeds "
                                "(fix the cause and re-run the workflow).")
                self.say(f"FAILED: {message}")
                self.record("failed", message)
                if self.progress is not None:
                    self.progress.finish("failed", message)
                if self.notify:
                    self.notify(self.environment, self.sha, message, self.run_url)
                raise
        self.record("succeeded")
        self.say(f"Deployed {self.sha[:12]} to {self.environment.name}.")
        if self.progress is not None:
            self.progress.finish("succeeded")

    def _unpause_quietly(self) -> None:
        try:
            self.airflow.set_paused(False)
            self.paused = False
        except Exception as error:
            self.say(f"Could not unpause {DAG_ID}: {error}")

    @contextmanager
    def lock(self):
        import fcntl  # Deployments run in WSL only; imported here so Windows can import the module.

        STATE_DIR.mkdir(parents=True, exist_ok=True)
        with open(STATE_DIR / f"deploy-{self.environment.name}.lock", "w") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise DeployError(f"Another {self.environment.name} deployment is running.") from None
            yield


def import_errors(output: str) -> list:
    """The JSON list of `airflow dags list-import-errors -o json`, whose stdout
    also carries Airflow's own warnings before it."""
    if "no data" in output.lower() and "[" not in output:
        return []
    lines = output.splitlines()
    for start in range(len(lines) - 1, -1, -1):
        if lines[start].lstrip().startswith(("[", "{")):
            try:
                found = json.loads("\n".join(lines[start:]))
            except ValueError:
                continue
            return found if isinstance(found, list) else [found]
    return [output] if output.strip() else []


def pg_dump_command(run, env: dict[str, str], database: str) -> list[str]:
    """A pg_dump at least as new as the server, in WSL or the Windows install."""
    host, port, user = env.get("AUTH_DB_HOST", "127.0.0.1"), env.get("AUTH_DB_PORT", "5432"), \
        env.get("AUTH_DB_USER", "postgres")
    server = run(["psql", "-X", "-w", "-At", "-h", host, "-p", port, "-U", user, "-d", database,
                  "-c", "SHOW server_version_num"], capture_output=True, text=True)
    if server.returncode != 0:
        raise DeployError(f"Cannot read the server version: {server.stderr.strip()[-300:]}")
    major = int(server.stdout.strip()) // 10000
    candidates = ["pg_dump"] + sorted(
        (str(p) for p in Path("/mnt/c/Program Files/PostgreSQL").glob("*/bin/pg_dump.exe")),
        reverse=True)
    for binary in candidates:
        try:
            version = run([binary, "--version"], capture_output=True, text=True)
        except OSError:
            continue
        words = (version.stdout or "").split()
        if version.returncode == 0 and words and int(words[-1].split(".")[0]) >= major:
            return [binary, "-h", host, "-p", port, "-U", user, "-w", "-Fc", database]
    raise DeployError(f"No pg_dump {major} or newer found (WSL or C:\\Program Files\\PostgreSQL). "
                      "Nothing was migrated.")


def pg_dump_env(command: list[str], env: dict[str, str]) -> dict[str, str]:
    """The Windows pg_dump cannot read ~/.pgpass: pass the password through WSLENV."""
    if not command[0].endswith(".exe"):
        return env
    password = pgpass_password(env, command[-1])
    if not password:
        raise DeployError("No ~/.pgpass password for the Windows pg_dump.")
    return env | {"PGPASSWORD": password,
                  "WSLENV": ":".join(filter(None, [env.get("WSLENV"), "PGPASSWORD/u"]))}


def pgpass_password(env: dict[str, str], database: str, path: Path = HOME / ".pgpass") -> str | None:
    import re

    want = (env.get("AUTH_DB_HOST", "127.0.0.1"), env.get("AUTH_DB_PORT", "5432"), database,
            env.get("AUTH_DB_USER", "postgres"))
    if not path.exists():
        return None
    for line in path.read_text(encoding="utf-8").splitlines():
        parts = re.split(r"(?<!\\):", line, maxsplit=4)
        if len(parts) == 5 and all(p in ("*", w) for p, w in zip(parts[:4], want)):
            return re.sub(r"\\(.)", r"\1", parts[4])
    return None


def http_ok(url: str) -> bool:
    try:
        with urlopen(Request(url, headers={"Accept": "application/json"}), timeout=10) as response:
            if response.status != 200:
                return False
            if url.endswith("/monitor/health"):
                health = json.loads(response.read())
                return all(health.get(part, {}).get("status") == "healthy"
                           for part in ("metadatabase", "scheduler"))
            return True
    except (URLError, HTTPError, OSError, ValueError):
        return False


def email_failure(environment: Environment, sha: str, message: str, run_url: str | None) -> None:
    from notifications import Notification, send_notification

    try:
        send_notification(Notification(
            kind="deploy_failed", reference_date=None, batch_id=None, status="failed",
            action=message,
            details={"Environment": environment.name, "Commit": sha,
                     "Workflow run": run_url or "manual"},
        ))
    except Exception as error:
        print(f"Could not send the failure email: {error}")


def main(argv=None) -> int:
    parser = ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--environment", required=True, choices=("dev", "prod"))
    parser.add_argument("--sha", required=True)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--run-url")
    parser.add_argument("--rollback", action="store_true",
                        help="go back to an earlier commit of the clone (rollback.yml)")
    args = parser.parse_args(argv)

    environment = environments()[args.environment]
    values = read_env_file(environment.env_file)

    def connect():
        import psycopg

        return psycopg.connect(
            host=values.get("AUTH_DB_HOST", "127.0.0.1"), port=values.get("AUTH_DB_PORT", "5432"),
            user=values.get("AUTH_DB_USER", "postgres"), dbname=environment.database,
            autocommit=True, connect_timeout=10)

    progress = Progress(environment.name, args.sha, "rollback" if args.rollback else "deploy",
                        args.run_url)
    deployment = Deployment(
        environment=environment, sha=args.sha, source=args.source.resolve(), run_url=args.run_url,
        rollback=args.rollback, progress=progress,
        airflow=Airflow.from_env(values), connect=connect, probe=http_ok, notify=email_failure,
        log=lambda line: print(line, flush=True),
    )
    try:
        deployment.execute()
    except Exception:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
