# Project structure

| Path | Responsibility |
|---|---|
| `services/apify_receiver.py` | Apify webhook, authentication, provenance, ingestion and reconciliation |
| `services/normalizers/` | Actor-specific normalization, sanitization and batch deduplication |
| `services/ingestion_publications.py`, `services/publication_dispatcher.py` | Publication intent, dispatch and recovery |
| `services/embedding_worker.py` | Authenticated Pub/Sub push handling, retries and embedding lifecycle |
| `gateway/client.py` | Direct Vertex `text-embedding-004` prediction adapter |
| `repositories/` | BigQuery raw jobs, embeddings, publication ledger and interfaces |
| `schemas/` | Raw job and publication contracts |
| `observability/` | Structured ingestion logs and safe diagnostics |
| `config/settings.py` | Ingestion settings and receiver-only Apify token lookup |
| `devtools/` | Local-only metadata diagnostics and normalization preview |
| `scripts/` | Offline verification, UAT artifact preparation and explicit maintenance tools |
| `sql/` | Intended raw, embedding and publication table DDL |
| `infra/terraform/` | Preserved historical and UAT cloud resource declarations |
| `infra/uat/`, `infra/*Dockerfile` | UAT service template and separate receiver/worker images |
| `.github/workflows/` | Guarded CI and UAT worker deployment workflow |
| `tests/` | Offline ingestion, worker, privacy, infrastructure and local tooling regressions |

The production images copy only their required source modules. The local `devtools`
launcher composes inherited production routes, whose webhook and reconciliation
handlers retain their production side effects.
