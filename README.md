# Agentic Job Harvester

This repository ingests Apify job data, normalizes and deduplicates postings, stores
raw jobs in BigQuery, publishes embedding work through Pub/Sub, and generates
`text-embedding-004` vectors with direct Vertex AI prediction. Job intelligence lives
in a separate repository.

## Entry points

- `services.apify_receiver:app`: authenticated Apify webhook and reconciliation.
- `services.embedding_worker:app`: Pub/Sub push consumer and embedding persistence.
- `python -m devtools`: local-only diagnostics and normalization preview. Its app also
  exposes the inherited production webhook and reconciliation handlers, which can
  write to BigQuery and publish to Pub/Sub if called.

The publication ledger is opt-in and has no verified live behavior. The legacy path
and its recovery windows remain in place. See [architecture](ARCHITECTURE.md),
[publication rollout](docs/ingestion-publications.md), and
[UAT evidence](docs/cloud-run-embedding-uat.md).

## Local validation

Use Python 3.11 and the fully hashed Linux locks for CI and images. The guarded
offline suite is `python -B scripts/run_offline_tests.py -p pytest_asyncio.plugin`.
It blocks network use and deselects tests marked `integration`. See
[the CI workflow](.github/workflows/ci.yml) for the exact installation and checks.

Start with [AGENTS.md](AGENTS.md) for repository instructions and
[PROJECT_STRUCTURE.md](PROJECT_STRUCTURE.md) for the source inventory. Running the
receiver or calling its production routes can resolve secrets and mutate cloud data.
No local command in this README provisions or deploys resources.
