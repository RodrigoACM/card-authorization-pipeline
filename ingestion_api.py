"""Local API that validates the batch envelope, lands the original JSON and
notifies Airflow once the complete file is in place."""

from hashlib import sha256
import os
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

from airflow_trigger import BatchNotifier, DisabledNotifier, TriggerStatus, notifier_from_env
from contract import AuthorizationBatch
from landing import write_once


class BatchReceipt(BaseModel):
    batch_id: str
    reference_date: str
    row_count: int
    authorization_count: int
    content_sha256: str
    status: Literal["landed", "already_landed"]
    pipeline_trigger: TriggerStatus


def create_app(landing_dir: Path, notifier: BatchNotifier | None = None) -> FastAPI:
    notifier = notifier or DisabledNotifier()
    app = FastAPI(title="Card Authorization Ingestion", version="1.1")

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
        # without starting a second run for the same content.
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
