# Stack and configuration evidence

This file owns dependency and configuration guidance under [AGENTS.md](../../AGENTS.md).

`requirements.txt` declares the direct runtime packages. The fully hashed
`requirements-runtime.txt` and `requirements-ci.txt` are Linux amd64/Python 3.11
locks. CI adds pytest, pytest-asyncio, Ruff, SQLGlot and PyYAML through
`requirements-ci.in`. Transitive Google SDK, protobuf, HTTP and numerical packages
can still appear in the locks even when they are not direct application dependencies.
Do not infer a direct dependency from a locked transitive package.

The ingestion runtime uses BigQuery, Pub/Sub, Secret Manager (receiver only),
AI Platform (worker embedding), FastAPI, Uvicorn, Pydantic and HTTPX. It has no
direct dependency on LiteLLM, Instructor, ADK, Langfuse, E2B, Firestore, Telegram
or NumPy. Direct Vertex prediction is the approved embedding path. The adapter
owns `text-embedding-004`, 768 dimension validation, the existing request format,
and `us-central1` prediction endpoint. Keep the worker's embedding input format
in `services/embedding_worker.py`.

`config/settings.py` owns ingestion settings. Receiver-specific token lookup is
separate from worker settings. Defaults include dataset `job_intelligence`,
BigQuery location `US`, region `us-central1`, and topic
`job-embedding-queue`; deployed values require live verification. The UAT
worker manifest and workflow use `job_intelligence_uat` and the reviewed service
contract. The first post-cleanup deployment accepts the exact legacy environment
only in the pre-deployment metadata check. The post-deployment check requires
the reduced environment.

Images use digest-pinned Python 3.11 slim, hashed runtime installs and selective
source copies. A lock or Dockerfile alone does not prove build, size, startup or
runtime permissions. Local Docker build, size and container smoke evidence is in
[the Stage 2E.1 review](../../docs/stage2e-ingestion-cleanup-review.md#local-docker-verification-2026-12-31).
See [the UAT runbook](../../docs/cloud-run-embedding-uat.md) for separate live
deployment evidence.
