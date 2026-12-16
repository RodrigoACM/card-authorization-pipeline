"""Local control panel: portfolio links, service status and restarts, batch
triggers, and the versioned decline-rate rule.

    python -m uvicorn control_panel.app:app --host 127.0.0.1 --port 8090

It binds to the loopback only and has no login, like the other local tools.
Write requests must carry the X-Control-Panel header, which a page on another
site cannot send without a CORS preflight that this app never answers.
"""

from datetime import date
import os
from pathlib import Path
from urllib.error import URLError

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from generator import SCENARIOS

from . import recent, release, rules, tableau, trace
from .batches import EXPECTED, BatchRequestError, BatchSender
from .config import ALLOWED_DATABASE, Settings, TargetNotAllowed
from .services import ServiceManager, UnknownService

STATIC = Path(__file__).resolve().parent / "static"
ALLOWED_HOSTS = {"127.0.0.1", "localhost"}


class BatchRequest(BaseModel):
    reference_date: date
    scenario: str = "normal"
    replace: bool = False
    delivery: str = "api"


class RuleRequest(BaseModel):
    threshold: str = Field(examples=["0.55"])
    effective_from: date


def require_panel_header(request: Request) -> None:
    if request.headers.get("x-control-panel") != "1":
        raise HTTPException(status_code=403, detail="Missing X-Control-Panel header.")


def create_app(settings: Settings | None = None, services: ServiceManager | None = None,
               sender: BatchSender | None = None, recent_reader=recent.recent_batches,
               open_workbook=tableau.open_workbook,
               deployments_reader=recent.recent_deployments, trace_reader=trace,
               github: release.GitHub | None = None, state_dir: Path | None = None,
               prod_repository: Path | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    github = github or release.GitHub(release.repository_slug(settings.github_url),
                                      release.read_token())
    prod_repository = prod_repository or Path(
        os.environ.get("AUTH_PROD_DIR", "/mnt/c/Projetos/Pipeline-prod"))
    services = services or ServiceManager()
    sender = sender or BatchSender(settings)
    app = FastAPI(title="Card Authorization Control Panel", version="1.0")
    write = [Depends(require_panel_header)]

    @app.middleware("http")
    async def loopback_hosts_only(request: Request, call_next):
        # Refuses DNS-rebinding requests that reach the loopback under another name.
        host = (request.headers.get("host") or "").rsplit(":", 1)[0].strip("[]")
        if host not in ALLOWED_HOSTS and host != "testserver":
            return JSONResponse({"detail": "Unknown host."}, status_code=400)
        response = await call_next(request)
        if request.url.path.startswith("/api/"):
            response.headers.setdefault("Cache-Control", "no-store")
        return response

    @app.exception_handler(TargetNotAllowed)
    async def target_not_allowed(request, error):
        return JSONResponse({"detail": str(error)}, status_code=409)

    @app.get("/", include_in_schema=False)
    def index():
        # Always revalidate, so a pulled update shows on the next plain reload.
        return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})

    @app.get("/diagram", include_in_schema=False)
    def diagram():
        # How the pipeline works: flow, Airflow tasks, dbt lineage, and Git flow.
        return FileResponse(STATIC / "diagram.html", headers={"Cache-Control": "no-cache"})

    @app.get("/trace", include_in_schema=False)
    def trace_page():
        # One batch, layer by layer: totals, decisions, rows, tests, and lineage.
        return FileResponse(STATIC / "trace.html", headers={"Cache-Control": "no-cache"})

    @app.get("/release", include_in_schema=False)
    def release_page():
        # One change from its pull request to production, live.
        return FileResponse(STATIC / "release.html", headers={"Cache-Control": "no-cache"})

    @app.get("/favicon.svg", include_in_schema=False)
    @app.get("/favicon.ico", include_in_schema=False)
    def favicon():
        return FileResponse(STATIC / "favicon.svg", media_type="image/svg+xml")

    @app.get("/api/overview")
    def overview():
        return {
            "database": settings.database,
            "allowed_database": ALLOWED_DATABASE,
            "connection_id": settings.connection_id,
            "landing_dir": str(settings.landing_dir),
            "scenarios": list(SCENARIOS),
            "expected": EXPECTED,
            "links": [
                {"label": "How it works (diagram)", "url": "/diagram"},
                {"label": "GitHub repository", "url": settings.github_url},
                {"label": "Airflow", "url": "http://127.0.0.1:8080"},
                {"label": "dbt docs and lineage", "url": "http://127.0.0.1:8081"},
                {"label": "Mailpit test inbox", "url": "http://127.0.0.1:8025"},
                {"label": "Ingestion API docs", "url": "http://127.0.0.1:8000/docs"},
                {"label": "Tableau: Daily report", "url": settings.tableau_url,
                 "workbook": "daily"},
                {"label": "Tableau: Pipeline health", "url": settings.tableau_url,
                 "workbook": "health"},
            ],
        }

    @app.get("/api/tableau")
    def tableau_status():
        return tableau.status(settings.tableau_workbooks, settings.tableau_extract)

    @app.post("/api/tableau/open", dependencies=write)
    def tableau_open(workbook: str = "daily"):
        if workbook not in settings.tableau_workbooks:
            raise HTTPException(status_code=404, detail=f"Unknown workbook: {workbook}")
        try:
            return {"opened": open_workbook(settings.tableau_workbooks[workbook])}
        except tableau.TableauUnavailable as error:
            raise HTTPException(status_code=502, detail=str(error)) from None

    @app.get("/api/services")
    def service_status():
        return services.status()

    @app.post("/api/services/{key}/restart", dependencies=write)
    def restart_service(key: str):
        try:
            services.restart(key)
        except UnknownService:
            raise HTTPException(status_code=404, detail=f"Unknown service {key!r}.") from None
        except RuntimeError as error:
            raise HTTPException(status_code=502, detail=str(error)) from None
        return {"restarting": key}

    @app.post("/api/services/restart-all", dependencies=write)
    def restart_all():
        try:
            services.restart_all()
        except RuntimeError as error:
            raise HTTPException(status_code=502, detail=str(error)) from None
        return {"restarting": "all"}

    @app.get("/api/services/{key}/logs", response_class=PlainTextResponse)
    def service_logs(key: str):
        try:
            return services.logs(key)
        except UnknownService:
            raise HTTPException(status_code=404, detail=f"Unknown service {key!r}.") from None

    @app.post("/api/batches", dependencies=write)
    def send_batch(request: BatchRequest):
        try:
            return sender.send(request.reference_date, request.scenario, request.replace,
                               request.delivery)
        except BatchRequestError as error:
            raise HTTPException(status_code=422, detail=str(error)) from None
        except (URLError, OSError) as error:
            raise HTTPException(
                status_code=502, detail=f"The ingestion API did not answer: {error}"
            ) from None

    @app.get("/api/batches/recent")
    def recent_view():
        try:
            return recent_reader(settings)
        except TargetNotAllowed:
            raise
        except Exception as error:  # The database may simply be down.
            raise HTTPException(
                status_code=502, detail=f"Could not read the audit tables: {error}"
            ) from None

    @app.get("/api/deployments")
    def deployments_view():
        try:
            return deployments_reader(settings)
        except TargetNotAllowed:
            raise
        except Exception as error:  # The database may simply be down.
            raise HTTPException(
                status_code=502, detail=f"Could not read the deployment history: {error}"
            ) from None

    @app.get("/api/release")
    def release_flow(pr: int | None = None):
        return release.release_view(github, settings.repository, prod_repository, pr)

    @app.get("/api/release/local")
    def release_local():
        return release.local_progress(state_dir)

    def read_trace(function, *args, **kwargs):
        try:
            return function(*args, **kwargs)
        except (TargetNotAllowed, HTTPException):
            raise
        except trace.NotFound as error:
            raise HTTPException(status_code=404, detail=str(error)) from None
        except Exception as error:  # The database may simply be down.
            raise HTTPException(status_code=502, detail=f"Could not read the trace: {error}") from None

    @app.get("/api/trace/{batch_id}")
    def trace_view(batch_id: str):
        return read_trace(trace_reader.batch_trace, settings, batch_id)

    @app.get("/api/trace/{batch_id}/layers/{layer}")
    def trace_layer(batch_id: str, layer: str, page: int = 0):
        return read_trace(trace_reader.layer_page, settings, batch_id, layer, page)

    @app.get("/api/dbt/tests")
    def dbt_tests_view():
        return read_trace(trace_reader.dbt_tests, settings)

    @app.get("/api/lineage/{layer}/{column}")
    def lineage_view(layer: str, column: str):
        return read_trace(trace_reader.column_lineage, settings, layer, column)

    @app.get("/api/rules")
    def rule_view(on: date | None = None):
        all_rules = rules.read_rules(settings.seeds_dir / "alert_rules.csv")
        landed = rules.latest_landed_date(settings.landing_dir)
        day = on or landed or date.today()
        return {
            "rules": all_rules,
            "date": day.isoformat(),
            "rule_in_effect": rules.rule_for(all_rules, day),
            "latest_landed_date": landed.isoformat() if landed else None,
        }

    @app.post("/api/rules", dependencies=write)
    def add_rule(request: RuleRequest):
        settings.ensure_development_target()
        try:
            updated = rules.add_version(
                settings.seeds_dir / "alert_rules.csv", request.threshold, request.effective_from,
                not_before=rules.latest_landed_date(settings.landing_dir),
            )
        except rules.RuleChangeError as error:
            raise HTTPException(status_code=422, detail=str(error)) from None
        return {"rules": updated}

    return app


app = create_app()
