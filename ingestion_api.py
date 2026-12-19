"""Local API that validates the batch envelope, lands the original JSON and
notifies Airflow once the complete file is in place."""

from hashlib import sha256
import os
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from fastapi.openapi.docs import get_swagger_ui_html
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

from airflow_trigger import BatchNotifier, DisabledNotifier, TriggerStatus, notifier_from_env
from contract import AuthorizationBatch
from landing import write_once


# The API's tab icon: the pipeline's blue and orange split with an inbound arrow.
FAVICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">
<defs><clipPath id="c"><rect x="2" y="2" width="60" height="60" rx="14"/></clipPath></defs>
<g clip-path="url(#c)"><rect width="64" height="64" fill="#1b6dff"/><path d="M64 0V64H0Z" fill="#ff8a1f"/></g>
<path d="M32 14V40M21 30L32 41L43 30" fill="none" stroke="#fff" stroke-width="5"
 stroke-linecap="round" stroke-linejoin="round"/>
<path d="M18 48H46" stroke="#fff" stroke-width="5" stroke-linecap="round"/>
</svg>"""


class BatchReceipt(BaseModel):
    batch_id: str
    reference_date: str
    row_count: int
    authorization_count: int
    content_sha256: str
    status: Literal["landed", "already_landed"]
    pipeline_trigger: TriggerStatus


# The API listens on the loopback only. Checking the Host header as well
# refuses DNS-rebinding requests from a web page that reach 127.0.0.1 under
# another name, as the control panel does.
ALLOWED_HOSTS = {"127.0.0.1", "localhost", "testserver"}


def create_app(landing_dir: Path, notifier: BatchNotifier | None = None) -> FastAPI:
    notifier = notifier or DisabledNotifier()
    app = FastAPI(title="Card Authorization Ingestion", version="1.1", docs_url=None)

    @app.middleware("http")
    async def loopback_hosts_only(request: Request, call_next):
        host = (request.headers.get("host") or "").rsplit(":", 1)[0].strip("[]")
        if host not in ALLOWED_HOSTS:
            return JSONResponse({"detail": "Unknown host."}, status_code=400)
        return await call_next(request)

    @app.get("/docs", include_in_schema=False)
    def docs():
        return get_swagger_ui_html(
            openapi_url=app.openapi_url, title=f"{app.title} · docs",
            swagger_favicon_url="/favicon.svg",
        )

    @app.get("/favicon.svg", include_in_schema=False)
    @app.get("/favicon.ico", include_in_schema=False)
    def favicon():
        return Response(FAVICON_SVG, media_type="image/svg+xml")

    @app.post(
        "/batches",
        status_code=201,
        responses={
            200: {"model": BatchReceipt, "description": "Identical batch already landed"},
            409: {"description": "Batch ID already exists with different content"},
        },
    )
    async def land_batch(
        batch: AuthorizationBatch, request: Request, response: Response
    ) -> BatchReceipt:
        content = await request.body()
        path = landing_dir / f"{batch.batch_id}.json"
        try:
            created = await run_in_threadpool(write_once, path, content)
        except FileExistsError:
            raise HTTPException(
                status_code=409, detail="Batch ID already exists with different content."
            ) from None

        digest = sha256(content).hexdigest()
        # The file is complete and visible before Airflow hears about it. An
        # identical replay notifies again, which recovers a missed trigger
        # without starting a second run for the same content, or starts a
        # retry run when the earlier run of this content failed.
        trigger = await run_in_threadpool(
            notifier.notify, batch.batch_id, batch.reference_date, digest
        )
        if not created:
            response.status_code = 200
        return BatchReceipt(
            batch_id=batch.batch_id,
            reference_date=batch.reference_date,
            row_count=batch.row_count,
            authorization_count=batch.authorization_count,
            content_sha256=digest,
            status="landed" if created else "already_landed",
            pipeline_trigger=trigger,
        )

    return app


app = create_app(Path(os.getenv("AUTH_LANDING_DIR", "landing")), notifier_from_env())
