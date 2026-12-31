# Ingestion security, privacy, and data guardrails

This file owns enforceable ingestion requirements under [AGENTS.md](../../AGENTS.md).
Source and offline tests do not establish live cloud configuration.

## G-1 — Authentication and provenance

Authenticate Apify webhooks before protected work. Validate actor identity, run,
dataset and status provenance against Apify. Preserve webhook replay and failure
handling. Reconciliation needs its existing secret and must not broaden its access.
Pub/Sub push remains protected by Cloud Run ingress and Invoker IAM; a successful
HTTP handler test does not replace caller authentication.

## G-2 — Secrets and privacy

Do not commit credentials or real environment files. Resolve an absent Apify token
only at the receiver boundary through Secret Manager. Secret lookup failure must
not authorize ingestion. The embedding worker must not require irrelevant Apify,
chat, Telegram, sandbox, or tracing credentials.

Never log raw scraped descriptions, embedding request bodies, tokens, credential
URLs, or untrusted exception text. Keep structured diagnostic fields allowlisted
and redact secrets in errors and logs. Local diagnostics must return only metadata;
normalization preview must not expose full descriptions.

## G-3 — Validation and data boundaries

Validate untrusted webhook and dataset payloads with the shared normalization and
Pydantic contracts before persistence. Sanitize external job fields with
`services/normalizers/sanitization.py`. Escape delimiter breakouts and apply the
existing field caps and coarse pattern removal without changing stored meaning
incidentally. Treat stored external text as untrusted.

Keep parameterized SQL values and validate configured SQL identifiers. Do not claim
a write succeeded until its outcome is confirmed. Unknown or partial outcomes must
remain distinguishable from confirmed inserts.

## G-4 — Identity and publication

Deduplicate by canonical lifetime logical job ID. Ninety days is a freshness window,
not an identity reset. Recrawls preserve original content and status. The legacy
streaming path is best effort for concurrent inserts; strict durable identity
requires the opt-in ledger for all writers. Do not silently enable it.

Publish only confirmed new IDs. Preserve the publication ledger's state transitions,
claims, windows, retry limits, checkpoint behavior and reconciliation semantics.
Publication is at least once; a broker success before checkpoint may duplicate.
Do not automatically republish UNKNOWN or exhausted claims.

## G-5 — Embedding lifecycle

Use the existing direct Vertex adapter in `gateway/client.py` for embeddings. Keep
`text-embedding-004`, 768 finite dimensions, the worker's text format, prediction
request, input cap, and region behavior. Preserve worker ACK, retry, idempotency,
processing lease and DLQ behavior. Do not call Vertex from repositories or schemas.

## G-6 — Observability and local tools

Retain structured ingestion logging, secret redaction, exception safety and
diagnostics. The local `/dev` routes require explicit development mode, enable
flag, a strong secret and loopback access; they must not operate in Cloud Run.
Local metadata checks are read only and must validate approved resource IDs.
The local app inherits production webhook and reconciliation handlers; their normal
authentication and side effects remain in force.

## G-7 — Cloud and rollout boundaries

Keep Terraform resource declarations and historical resources intact during source
cleanup. Do not infer effective IAM or deployed behavior from manifests. A later
worker deployment may accept the exact reviewed legacy environment only in its
pre-deployment metadata check; post-deployment validation requires the new
environment. All image, service account, ingress, IAM and resource checks stay
mandatory. No receiver deployment is part of this cleanup.
