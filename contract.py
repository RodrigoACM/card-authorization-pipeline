"""Authorization batch contract v2, shared by the API and the Bronze loader."""

from datetime import date
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

BATCH_ID_PATTERN = r"^authorizations-[0-9]{4}-[0-9]{2}-[0-9]{2}$"
FORMAT_VERSION = 2
CARD_BRANDS = ("Viva", "Blaster Card")
CARD_VARIANTS = ("International", "Gold", "Platinum", "Black/Infinite")
RESPONSE_CODES = 7
MAX_ROWS = 24 * len(CARD_BRANDS) * len(CARD_VARIANTS) * RESPONSE_CODES


class AuthorizationRow(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    hour: int = Field(ge=0, le=23)
    brand: Literal["Viva", "Blaster Card"]
    card_variant: Literal["International", "Gold", "Platinum", "Black/Infinite"]
    response_code: str = Field(pattern=r"^[0-9]{2}$")
    status: Literal["approved", "declined", "timeout"]
    authorization_count: int = Field(gt=0)
    requested_amount_cents: int = Field(ge=0)
    max_requested_amount_cents: int = Field(ge=0)

    @model_validator(mode="after")
    def check_amounts(self) -> Self:
        # The largest request cannot exceed the group total, nor be below its average.
        if self.max_requested_amount_cents > self.requested_amount_cents:
            raise ValueError("max_requested_amount_cents exceeds requested_amount_cents")
        if self.max_requested_amount_cents * self.authorization_count < self.requested_amount_cents:
            raise ValueError("max_requested_amount_cents is below the group's average request")
        return self


class AuthorizationBatch(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    batch_id: str
    reference_date: str = Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
    format_version: Annotated[int, Field(ge=FORMAT_VERSION, le=FORMAT_VERSION)]
    row_count: int = Field(ge=1, le=MAX_ROWS)
    authorization_count: int = Field(gt=0)
    records: list[AuthorizationRow] = Field(min_length=1, max_length=MAX_ROWS)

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
