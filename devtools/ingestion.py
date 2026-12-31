"""Read-only fixed-fixture normalization preview."""

from fastapi import APIRouter, Depends

from devtools.dependencies import load_fixture
from devtools.schemas import (
    PreviewResponse,
    SelectedJob,
    SelectionRequest,
)
from services.normalizers.batch import NormalizedBatch, normalize_batch

router = APIRouter(prefix="/ingestion")


def fixture_batch(items: list[object] = Depends(load_fixture)) -> NormalizedBatch:
    return normalize_batch(items)


@router.post("/preview", response_model=PreviewResponse)
async def preview(
    request: SelectionRequest,
    batch: NormalizedBatch = Depends(fixture_batch),
) -> PreviewResponse:
    return PreviewResponse(
        received=batch.received,
        normalized=batch.normalized,
        rejected=batch.rejected,
        unique=len(batch.jobs),
        in_batch_duplicates=batch.in_batch_duplicates,
        selected=[
            SelectedJob(
                job_id=job.job_id,
                title=job.title,
                company=job.company,
                location=job.location,
            )
            for job in batch.jobs[: request.limit]
        ],
    )
