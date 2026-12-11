"""Local API that validates the batch envelope and lands the original JSON."""

from datetime import date
from hashlib import sha256
import os
from pathlib import Path
from typing import Annotated, Literal, Self

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, model_validator
from starlette.concurrency import run_in_threadpool

from landing import write_once


class AuthorizationRow(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    hour: int = Field(ge=0, le=23)
    brand: Literal["Viva", "Blaster Card"]
    response_code: str = Field(pattern=r"^[0-9]{2}$")
    status: Literal["approved", "declined", "timeout"]
    authorization_count: int = Field(gt=0)
    authorized_amount_cents: int = Field(ge=0)


class AuthorizationBatch(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    batch_id: str
    reference_date: str = Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
    format_version: Annotated[int, Field(ge=1, le=1)]
    row_count: int = Field(ge=1, le=336)
    authorization_count: int = Field(gt=0)
    records: list[AuthorizationRow] = Field(min_length=1, max_length=336)

    @model_validator(mode="after")
    def check_manifest(self) -> Self:
        date.fromisoformat(self.reference_date)
        if self.batch_id != f"authorizations-{self.reference_date}":
            raise ValueError("batch_id must be authorizations-<reference_date>")
        if self.row_count != len(self.records):
            raise ValueError("row_count does not match records")
        if self.authorization_count != sum(row.authorization_count for row in self.records):
            raise ValueError("authorization_count does not match records")
        return self


class BatchReceipt(BaseModel):
    batch_id: str
    reference_date: str
    row_count: int
    authorization_count: int
    content_sha256: str
    status: Literal["landed", "already_landed"]


def create_app(landing_dir: Path) -> FastAPI:
    app = FastAPI(title="Card Authorization Ingestion", version="1.0")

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

        if not created:
            response.status_code = 200
        return BatchReceipt(
            batch_id=batch.batch_id,
            reference_date=batch.reference_date,
            row_count=batch.row_count,
            authorization_count=batch.authorization_count,
            content_sha256=sha256(content).hexdigest(),
            status="landed" if created else "already_landed",
        )

    return app


app = create_app(Path(os.getenv("AUTH_LANDING_DIR", "landing")))
