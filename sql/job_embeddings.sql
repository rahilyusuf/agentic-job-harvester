-- sql/job_embeddings.sql
-- BigQuery DDL for job_embeddings table.
-- Stores 768-dimensional text-embedding-004 vectors for downstream consumers.
-- The existing table description is preserved for schema compatibility.

CREATE TABLE IF NOT EXISTS `${GCP_PROJECT_ID}.${BQ_DATASET}.job_embeddings` (
    job_id       STRING    NOT NULL,
    embedding    ARRAY<FLOAT64>,           -- REPEATED; ARRAY columns cannot use NOT NULL
    embedded_at  TIMESTAMP NOT NULL,
)
CLUSTER BY job_id
OPTIONS (
    description = "Pre-computed 768-dim embeddings for all EMBEDDING_DONE jobs. Used by Tier 1 VECTOR_SEARCH."
);
