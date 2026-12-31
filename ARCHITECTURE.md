# Ingestion architecture

## Scope and evidence

This repository implements Apify ingestion, normalization, BigQuery raw persistence,
Pub/Sub publication, publication recovery, and Vertex embedding generation. Job
intelligence and agent orchestration are owned by a separate repository. Source and
offline tests establish local behavior; they do not establish effective cloud IAM,
live schema, deployed revision, or publication ledger behavior in UAT.

## Ingestion flow

`services.apify_receiver:app` accepts authenticated Apify webhooks, checks actor/run
provenance, fetches dataset items, normalizes the approved actor payload, sanitizes
external text, and deduplicates by canonical logical job ID. Raw inserts use
`repositories/raw_jobs_repo.py`. Confirmed new IDs are published to the configured
Pub/Sub topic. `/reconcile` and `/jobs/reconcile` recover unpublished work subject to
their existing authentication and eligibility rules. Raw job identity does not reset
after the 90-day freshness window. Recrawls do not overwrite retained original content
or status. Existing streaming inserts are best effort under concurrent delivery.
Historical `JobStatus` values remain in the schema so existing BigQuery rows can be
read without a data migration; ingestion does not create intelligence evaluations.

The optional publication ledger (`PUBLICATION_LEDGER_ENABLED`, default false) writes
raw rows and publication intentions in one BigQuery transaction. Its states are
`PENDING`, `IN_FLIGHT`, `PUBLISHED`, and `UNKNOWN`; processing claims use a separate
lease. Claim limits, timeouts, retry windows, uncertain transaction resolution, and
at least once publication behavior are described in
[the rollout contract](docs/ingestion-publications.md). The ledger has not been
validated against live BigQuery and is not enabled by this cleanup.

## Embedding flow

`services.embedding_worker:app` receives Pub/Sub push messages through the existing
Cloud Run ingress and authentication boundary. The worker reads a unique raw job,
formats its embedding text as title, company, location (or empty), and the first
2,000 description characters separated by spaces, calls
`gateway.client.generate_embedding`, and writes a 768 element finite vector through
the BigQuery embedding repository. Duplicate, busy, failed, retryable, and DLQ paths
retain their existing ACK/status behavior. The direct Vertex adapter uses
`text-embedding-004`, the existing 10,000 character adapter input cap, the prediction
API, and `us-central1` endpoint and publisher model path. The prediction request
contains a `content` field and does not set an explicit task type.
Direct Vertex embeddings are the approved ingestion architecture.

## Boundaries

- `config/settings.py` loads ingestion settings. Only the receiver-specific getter
  resolves an absent Apify token from Secret Manager, without mutating the shared
  settings object used by the worker. Worker startup does not need
  chat, Telegram, E2B, Langfuse, or Apify credentials.
- `observability/ingestion_logging.py` emits structured, redacted ingestion events;
  `observability/diagnostics.py` supplies safe diagnostic values. Neither captures
  model prompts or raw secret values.
- `devtools/` adds protected local-only read-only metadata and fixture preview routes.
  Its composed app inherits production webhook and reconciliation handlers, and those
  handlers retain their write and publication side effects.
- `sql/` declares intended BigQuery tables. Existing Terraform resource files remain
  intact. No migration or cloud mutation is part of this cleanup.

## Validation status

The operator previously verified a live embedding UAT happy path, duplicate handling,
and DLQ forwarding. That historical evidence is recorded separately in
[the UAT runbook](docs/cloud-run-embedding-uat.md). This repository cleanup performs
offline tests only. Publication ledger live behavior remains unverified.
