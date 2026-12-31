"""Concrete BigQuery adapter for ingestion embedding persistence."""

from __future__ import annotations

import logging
from datetime import datetime

from google.cloud import bigquery

from config.settings import get_settings
from schemas.job_models import validate_embedding_vector
from utils.retry import async_retry
from utils.time import utcnow

logger = logging.getLogger(__name__)


class EmbeddingRepository:
    """BigQuery adapter for job_embeddings table with native vector search."""

    def __init__(
        self,
        bq_client: bigquery.Client | None = None,
        dataset: str | None = None,
    ) -> None:
        settings = get_settings()
        self._client = bq_client or bigquery.Client(project=settings.gcp_project_id)
        self._dataset = dataset or settings.bq_dataset
        self._project = settings.gcp_project_id
        self._table = f"{self._project}.{self._dataset}.job_embeddings"
        self._raw_table = f"{self._project}.{self._dataset}.raw_job_postings"

    @async_retry(max_attempts=3, base_delay=1.0)
    async def upsert_embedding(
        self,
        job_id: str,
        embedding: list[float],
        embedded_at: datetime | None = None,
    ) -> None:
        """Insert or update a 768-dim embedding for a job.

        MERGE replaces an existing artifact; legacy concurrent processing remains
        best-effort and does not acquire a processing claim.
        """
        embedding = validate_embedding_vector(embedding)

        query = f"""
            MERGE `{self._table}` T
            USING (SELECT @job_id AS job_id) S
            ON T.job_id = S.job_id
            WHEN MATCHED THEN
              UPDATE SET embedding = @embedding, embedded_at = @embedded_at
            WHEN NOT MATCHED THEN
              INSERT (job_id, embedding, embedded_at)
              VALUES (@job_id, @embedding, @embedded_at)
        """
        self._client.query_and_wait(query, job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("job_id", "STRING", job_id),
                bigquery.ArrayQueryParameter("embedding", "FLOAT64", embedding),
                bigquery.ScalarQueryParameter("embedded_at", "TIMESTAMP", embedded_at or utcnow()),
            ]
        ))
        logger.info("Upserted embedding for job_id=%s", job_id)

    async def get_embedding(self, job_id: str) -> list[float] | None:
        """Fetch the embedding vector for a job_id."""
        query = f"""
            SELECT embedding FROM `{self._table}`
            WHERE job_id = @job_id
            LIMIT 1
        """
        rows = list(self._client.query_and_wait(query, job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("job_id", "STRING", job_id)]
        )))
        if not rows:
            return None
        return list(rows[0].embedding)
