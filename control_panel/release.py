"""The Release page: one change from its pull request to production, live.

Two sources, both read only:

* GitHub's REST API, for the pull requests, their checks, the Deploy workflow
  runs, the release tag, and whether the branch was deleted. The repository is
  private, so the panel needs a fine-grained token with read access only
  (Actions, Contents, Metadata, Pull requests), kept outside Git in
  ``~/.config/card-authorization-pipeline/github-readonly.token``. Responses
  are cached by ETag, and a 304 answer does not count against the rate limit.
* The progress files ``deploy.py`` writes while it deploys
  (``~/.local/state/card-authorization-pipeline/deploy-<env>.progress.json``),
  which show each step seconds after it starts.

Nothing here writes anywhere: not to GitHub, not to a database.
"""

from dataclasses import dataclass, field
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import threading
import time
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

HOME = Path.home()
TOKEN_FILE = HOME / ".config" / "card-authorization-pipeline" / "github-readonly.token"
STATE_DIR = HOME / ".local" / "state" / "card-authorization-pipeline"
API = "https://api.github.com"
DEPLOY_WORKFLOW = "deploy.yml"
# Jobs of deploy.yml also report on the develop and main commits; they are
# their own stages, not checks of the promotion pull request.
DEPLOY_CHECKS = ("Deploy development", "Deploy production", "Tag the production release")


class GitHubUnavailable(RuntimeError):
    """No token, a refused token, or no network: the page shows local progress only."""


def repository_slug(github_url: str) -> str:
    """``owner/name`` from the repository's web address."""
    parts = github_url.rstrip("/").removesuffix(".git").split("/")
    return f"{parts[-2]}/{parts[-1]}"


def read_token(environ=os.environ, path: Path | None = None) -> str | None:
    if environ.get("AUTH_GITHUB_TOKEN"):
        return environ["AUTH_GITHUB_TOKEN"].strip()
    path = Path(environ.get("AUTH_GITHUB_TOKEN_FILE", str(path or TOKEN_FILE)))
    try:
        return path.read_text(encoding="utf-8").strip() or None
    except OSError:
        return None


@dataclass
class GitHub:
    """A small read-only REST client with an ETag cache."""

    repo: str
    token: str | None
    opener: Callable = urlopen
    ttl: float = 3.0
    clock: Callable = time.monotonic
    cache: dict = field(default_factory=dict)
    rate_remaining: int | None = None
    lock: threading.Lock = field(default_factory=threading.Lock)

    def get(self, path: str, **params):
        if not self.token:
            raise GitHubUnavailable(
                f"No GitHub token. Save a read-only token in {TOKEN_FILE} (see docs/release-page.md).")
        url = f"{API}/repos/{self.repo}/{path}" + (f"?{urlencode(params)}" if params else "")
        with self.lock:
            cached = self.cache.get(url)
            if cached and self.clock() - cached["at"] < self.ttl:
                return cached["body"]
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
                   "Authorization": f"Bearer {self.token}", "User-Agent": "card-authorization-panel"}
        if cached:
            headers["If-None-Match"] = cached["etag"]
        try:
            with self.opener(Request(url, headers=headers), timeout=10) as response:
                body = json.loads(response.read() or b"null")
                etag = response.headers.get("ETag")
                self._rate(response.headers)
        except HTTPError as error:
            if error.code == 304 and cached:
                body, etag = cached["body"], cached["etag"]
            elif error.code == 404:
                return None
            elif error.code in (401, 403):
                raise GitHubUnavailable(
                    f"GitHub refused the token ({error.code}). It needs read access to Actions, "
                    "Contents, Metadata, and Pull requests of this repository.") from None
            else:
                raise GitHubUnavailable(f"GitHub answered {error.code} for {path}.") from None
        except (URLError, TimeoutError, OSError) as error:
            raise GitHubUnavailable(f"Could not reach GitHub: {error}") from None
        with self.lock:
            self.cache[url] = {"at": self.clock(), "etag": etag or "", "body": body}
        return body

    def _rate(self, headers) -> None:
        remaining = headers.get("X-RateLimit-Remaining")
        if remaining is not None:
            self.rate_remaining = int(remaining)


# -- local --------------------------------------------------------------------

def read_progress(environment: str, folder: Path | None = None) -> dict | None:
    path = (folder or STATE_DIR) / f"deploy-{environment}.progress.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def local_progress(folder: Path | None = None) -> dict:
    return {name: read_progress(name, folder) for name in ("dev", "prod")}


def deployed_commit(repo: Path, run=subprocess.run) -> dict | None:
    """The commit a clone is on: what that environment runs."""
    try:
        result = run(["git", "-C", str(repo), "log", "-1", "--format=%H%x1f%s%x1f%cI"],
                     capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0 or not result.stdout.strip():
        return None
    sha, subject, when = result.stdout.strip().split("\x1f", 2)
    return {"sha": sha, "subject": subject, "committed_at": when}


# -- GitHub -------------------------------------------------------------------

def _pull(pr: dict) -> dict:
    return {
        "number": pr["number"], "title": pr["title"], "url": pr["html_url"],
        "state": pr["state"], "merged_at": pr.get("merged_at"), "created_at": pr["created_at"],
        "head": pr["head"]["ref"], "base": pr["base"]["ref"], "head_sha": pr["head"]["sha"],
        "merge_sha": pr.get("merge_commit_sha") if pr.get("merged_at") else None,
        "author": (pr.get("user") or {}).get("login"),
    }


def _checks(github: GitHub, sha: str) -> dict:
    """The CI jobs of a commit, from the pull-request workflow runs (Actions API).

    Fine-grained tokens have no Checks permission, so the check-runs endpoint
    is out of reach; each Actions job is the check of the same name.
    """
    body = github.get("actions/runs", head_sha=sha, event="pull_request", per_page=20) or {}
    runs = []
    for run in body.get("workflow_runs", []):
        jobs = (github.get(f"actions/runs/{run['id']}/jobs", per_page=50) or {}).get("jobs", [])
        runs += [
            {"name": job["name"], "status": job["status"], "conclusion": job.get("conclusion"),
             "url": job.get("html_url"), "started_at": job.get("started_at"),
             "completed_at": job.get("completed_at")}
            for job in jobs if job["name"] not in DEPLOY_CHECKS
        ]
    runs.sort(key=lambda run: run["name"])
    return {"status": _combined(runs), "runs": runs}


def _combined(runs: list[dict]) -> str:
    if not runs:
        return "waiting"
    if any(run["status"] != "completed" for run in runs):
        return "failed" if any(run["conclusion"] in ("failure", "timed_out") for run in runs) \
            else "running"
    if all(run["conclusion"] in ("success", "skipped", "neutral") for run in runs):
        return "succeeded"
    return "failed"


def _deploy_run(github: GitHub, branch: str, sha: str | None) -> dict | None:
    if not sha:
        return None
    body = github.get(f"actions/workflows/{DEPLOY_WORKFLOW}/runs", branch=branch,
                      head_sha=sha, per_page=1) or {}
    runs = body.get("workflow_runs") or []
    if not runs:
        return None
    run = runs[0]
    jobs = (github.get(f"actions/runs/{run['id']}/jobs", per_page=20) or {}).get("jobs", [])
    return {
        "url": run["html_url"], "status": run["status"], "conclusion": run.get("conclusion"),
        "started_at": run.get("run_started_at"), "updated_at": run.get("updated_at"),
        "jobs": [
            {"name": job["name"], "status": job["status"], "conclusion": job.get("conclusion"),
             "url": job.get("html_url"),
             "steps": [{"name": step["name"], "status": step["status"],
                        "conclusion": step.get("conclusion")} for step in job.get("steps", [])]}
            for job in jobs
        ],
    }


def _promotion_for(github: GitHub, owner: str, merged_at: str | None) -> dict | None:
    """The develop -> main pull request that carries a change merged into develop."""
    if not merged_at:
        return None
    pulls = github.get("pulls", base="main", head=f"{owner}:develop", state="all",
                       sort="created", direction="desc", per_page=10) or []
    candidates = [
        pr for pr in pulls
        if (pr["state"] == "open") or (pr.get("merged_at") and pr["merged_at"] >= merged_at)
    ]
    if not candidates:
        return None
    return _pull(min(candidates, key=lambda pr: pr["created_at"]))


def _release_for(github: GitHub, sha: str | None) -> dict | None:
    if not sha:
        return None
    for release in github.get("releases", per_page=10) or []:
        if release.get("target_commitish") == sha:
            return {"tag": release["tag_name"], "url": release["html_url"],
                    "published_at": release.get("published_at")}
    return None


def latest_release(github: GitHub) -> dict | None:
    releases = github.get("releases", per_page=10) or []
    if not releases:
        return None
    # The list is not reliably newest first; pick by creation time.
    release = max(releases, key=lambda item: item.get("created_at") or "")
    return {"tag": release["tag_name"], "url": release["html_url"],
            "target": release.get("target_commitish"), "published_at": release.get("published_at")}


def semver(tag: str) -> tuple[int, int, int] | None:
    """(major, minor, patch) for a ``vX.Y.Z`` tag, else None."""
    parts = tag[1:].split(".") if tag.startswith("v") else []
    if len(parts) != 3 or not all(part.isdigit() for part in parts):
        return None
    return tuple(int(part) for part in parts)


def label_versions(versions: dict, releases: list[dict]) -> None:
    """Name what each environment runs: its release tag, or the next one with -dev.

    Production runs a release (the tag that points at its commit). Development
    is either on that same commit or ahead of it, which the next release
    (one patch up, the default bump) will carry.
    """
    by_commit = {}
    for item in releases:  # A semantic tag wins over an older date tag on the same commit.
        commit, tag = item.get("target_commitish"), item["tag_name"]
        if commit not in by_commit or (semver(tag) and not semver(by_commit[commit])):
            by_commit[commit] = tag
    numbers = sorted(filter(None, (semver(item["tag_name"]) for item in releases)))
    major, minor, patch = numbers[-1] if numbers else (0, 9, -1)
    upcoming = f"v{major}.{minor}.{patch + 1}" if numbers else "v1.0.0"
    for name, version in versions.items():
        if not version:
            continue
        tag = by_commit.get(version["sha"])
        version["version"] = tag or (f"{upcoming}-dev" if name == "dev" else None)


def _branch_deleted(github: GitHub, name: str) -> bool:
    return github.get(f"branches/{name}") is None


def recent_pulls(github: GitHub, limit: int = 8) -> list[dict]:
    pulls = github.get("pulls", base="develop", state="all", sort="created", direction="desc",
                       per_page=limit) or []
    return [_pull(pr) for pr in pulls]


def change_flow(github: GitHub, number: int | None = None) -> dict | None:
    """Every stage of one change, from its pull request into develop to the release."""
    owner = github.repo.split("/")[0]
    if number is None:
        pulls = recent_pulls(github, 1)
        if not pulls:
            return None
        pr = pulls[0]
    else:
        raw = github.get(f"pulls/{number}")
        if raw is None:
            return None
        pr = _pull(raw)
    flow = {"pull": pr, "checks": _checks(github, pr["head_sha"])}
    flow["dev_deploy"] = _deploy_run(github, "develop", pr["merge_sha"])
    promotion = _promotion_for(github, owner, pr["merged_at"])
    flow["promotion"] = promotion
    flow["promotion_checks"] = _checks(github, promotion["head_sha"]) if promotion else None
    flow["prod_deploy"] = _deploy_run(github, "main", promotion and promotion["merge_sha"])
    flow["release"] = _release_for(github, promotion and promotion["merge_sha"])
    flow["branch_deleted"] = _branch_deleted(github, pr["head"]) if pr["merged_at"] else None
    return flow


def release_view(github: GitHub, dev_repo: Path, prod_repo: Path, number: int | None = None,
                 run=subprocess.run) -> dict:
    view = {
        "repo": github.repo,
        "versions": {"dev": deployed_commit(dev_repo, run), "prod": deployed_commit(prod_repo, run)},
        "github": {"connected": False, "detail": None},
        "pulls": [], "flow": None, "latest_release": None,
        "checked_at": datetime.now().astimezone().isoformat(timespec="seconds"),
    }
    try:
        view["pulls"] = recent_pulls(github)
        view["flow"] = change_flow(github, number)
        view["latest_release"] = latest_release(github)
        label_versions(view["versions"], github.get("releases", per_page=60) or [])
        view["github"] = {"connected": True, "detail": None, "rate_remaining": github.rate_remaining}
    except GitHubUnavailable as error:
        view["github"]["detail"] = str(error)
    return view
