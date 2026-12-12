from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field


class PredictRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int = Field(ge=0)


class ValidationIssue(BaseModel):
    loc: tuple[str | int, ...]
    msg: str
    type: str


class ValidationErrorResponse(BaseModel):
    detail: list[ValidationIssue]


class ErrorResponse(BaseModel):
    detail: str


MAX_ID = 2**63 - 1
PositiveId = Annotated[int, Field(strict=True, gt=0, le=MAX_ID)]


class AsyncPredictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    item_id: PositiveId


class ModerationAccepted(BaseModel):
    task_id: int
    status: Literal["pending"]


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None
