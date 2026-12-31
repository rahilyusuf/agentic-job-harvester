"""Raw job persistence and validated 768-value embedding contracts."""

from __future__ import annotations

import enum
from datetime import datetime
from typing import Annotated

from pydantic import (
    BaseModel,
    Field,
    HttpUrl,
    TypeAdapter,
    ValidationError,
    field_validator,
)

EMBEDDING_DIMENSIONS = 768
_embedding_vector = TypeAdapter(Annotated[
    list[Annotated[float, Field(strict=True, allow_inf_nan=False)]],
    Field(min_length=EMBEDDING_DIMENSIONS, max_length=EMBEDDING_DIMENSIONS),
])


def validate_embedding_vector(value: object) -> list[float]:
    """Require 768 finite numbers; never coerce strings/bools or expose input in errors."""
    try:
        return _embedding_vector.validate_python(value)
    except ValidationError:
        raise ValueError("Invalid embedding vector: expected 768 finite numbers") from None


class JobStatus(str, enum.Enum):
    """State machine for a job record's lifecycle."""

    NEW_RAW = "NEW_RAW"
    EMBEDDING_QUEUED = "EMBEDDING_QUEUED"
    EMBEDDING_DONE = "EMBEDDING_DONE"
    SCORED = "SCORED"
    TIER2_PENDING = "TIER2_PENDING"
    COMPLETE = "COMPLETE"
    SKIPPED = "SKIPPED"


class RawJob(BaseModel):
    """Represents a job record as ingested — minimal validation, preserves source data."""

    model_config = {"str_strip_whitespace": True}

    job_id: str = Field(..., description="ATS UUID or MD5(job_url)")
    source: str = Field(..., description="Apify actor ID or n8n workflow name")
    scraped_at: datetime = Field(default_factory=datetime.utcnow)
    job_url: HttpUrl
    title: str
    company: str
    location: str | None = None
    description: str = Field(..., min_length=50)
    salary_raw: str | None = None
    employment_type_raw: str | None = None
    posted_at: datetime | None = None
    status: JobStatus = JobStatus.NEW_RAW
    ats_platform: str | None = Field(
        default=None, description="lever | workable | greenhouse | unknown"
    )

    @field_validator("job_id")
    @classmethod
    def job_id_non_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("job_id cannot be empty")
        return v.strip()
