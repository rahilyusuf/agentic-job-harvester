# Repository structure and ownership

This is the file-location inventory, not a claim that every listed component is
complete or deployed. [ARCHITECTURE.md](ARCHITECTURE.md) owns behavior/status contracts;
[conventions.md](.agents/rules/conventions.md) owns dependency boundaries;
[AGENTS.md](AGENTS.md) owns instruction precedence. Update this inventory when modules
are added, removed, or renamed.

## Application modules — Implemented source

| Directory | Files and responsibility |
|---|---|
| `agents/` | `base.py`: abstract Python base; `router_agent.py`, `scorer_agent.py`, `skeptic_agent.py`: Tier 1; `research_agent.py`, `company_agent.py`, `redflag_agent.py`, `skillgap_agent.py`: research/diligence; `reflection_agent.py`: feedback synthesis. No implemented ADK runtime classes. |
| `orchestration/` | `pipeline.py`: explicit Python Tier1/Tier2 calls and dataclass results; `hitl_controller.py`: action coordination; `input_sanitizer.py`: normalization/prompt-boundary helpers; `output_validator.py`: model revalidation. |
| `retrieval/` | `vector_matcher.py`: interface-based candidate retrieval; `regex_prefilter.py`: title gate, optional extraction checks, candidate budget. |
| `schemas/` | `job_models.py`, `routing_models.py`, `scoring_models.py`, `research_models.py`, `diligence_models.py`, `reflection_models.py`, `profile_models.py`: Pydantic contracts. |
| `repositories/` | `interfaces.py`: protocols; `raw_jobs_repo.py`, `embeddings_repo.py`, `evaluated_repo.py`, `actions_repo.py`, `profiles_repo.py`: concrete BigQuery adapters. Named upserts/protocols have unresolved integrity gaps. |
| `gateway/` | `client.py`: Instructor chat wrapper and direct Vertex embedding adapter; `litellm_config.yaml`: configured chat aliases, fallbacks/callbacks/limits. Proxy embedding routing is not implemented. |
| `observability/` | `setup.py`: Langfuse initialization, flush, metadata and scoring helpers. `ingestion_logging.py`: correlated events and console/JSON formatting. `diagnostics.py`: relative source/failure frames and allowlisted dependency metadata. Langfuse privacy/correlation enforcement remains incomplete. |
| `tools/` | `search_tools.py`: Custom Search/page fetch; `cache_tools.py`: Firestore research cache; `history_tools.py`: current BigQuery history query; `e2b_tools.py`: sandbox execution. |
| `config/` | `settings.py`: environment/default settings and secret resolution. |
| `utils/` | `ids.py`, `retry.py`, `time.py`: generic identity, backoff and timestamp helpers. |

## Entry points and persistence

| Exact path | Implemented entry point / intended trigger |
|---|---|
| [services/apify_receiver.py](services/apify_receiver.py) | FastAPI `/webhook/apify`, `/health`, `/reconcile`, `/jobs/reconcile`; actor-event ingestion and publication recovery |
| [services/normalizers/apify_career_scraper.py](services/normalizers/apify_career_scraper.py) | Actor-specific item normalization, URL fallback and ingestion sanitization |
| [services/embedding_worker.py](services/embedding_worker.py) | FastAPI Pub/Sub push `/`, `/health`; consumes job embedding messages |
| [services/ingestion_publications.py](services/ingestion_publications.py) | Opt-in atomic-ingestion/publication composition |
| [services/publication_dispatcher.py](services/publication_dispatcher.py) | Bounded claim-first publishing and durable broker confirmation |
| [repositories/publications_repo.py](repositories/publications_repo.py) | DML-only publication and processing leases/checkpoints |
| [schemas/publication_models.py](schemas/publication_models.py) | Typed persistence outcomes, publication identity and claims |
| [sql/job_publications.sql](sql/job_publications.sql) | Sidecar ledger DDL; separate reviewed deployment required |
| [scripts/plan_publication_migration.py](scripts/plan_publication_migration.py) | Offline evidence-first manifest generation; never applies migration |
| [scripts/verify_publication_ledger.py](scripts/verify_publication_ledger.py) | Opt-in isolated GCP integration CLI; offline plan, separately confirmed provision/check/run/cleanup; excluded from production images |
| [docs/ingestion-publications.md](docs/ingestion-publications.md) | Rollout gates, legacy migration and reliability limits |
| [services/user_profile_service.py](services/user_profile_service.py) | FastAPI profile write endpoint and health route |
| [services/tier1_matcher_runner.py](services/tier1_matcher_runner.py) | Async `main()` and per-user runner; daily scheduling intent is Unverified |
| [services/telegram_webhook.py](services/telegram_webhook.py) | FastAPI Telegram callback and health routes |
| [services/reflection_runner.py](services/reflection_runner.py) | Async `main()`; weekly scheduling intent is Unverified |
| [sql/raw_job_postings.sql](sql/raw_job_postings.sql) | Intended raw job table DDL |
| [sql/job_embeddings.sql](sql/job_embeddings.sql) | Intended embeddings table/vector index DDL |
| [sql/job_evaluated.sql](sql/job_evaluated.sql) | Intended per-user evaluation table DDL |
| [sql/job_user_actions.sql](sql/job_user_actions.sql) | Intended action table DDL |
| [sql/user_profiles.sql](sql/user_profiles.sql) | Intended user profile table DDL |

A Python service file is not evidence of an independently deployed Cloud Run service.
A dedicated Tier 2 consumer and a Streamlit application are Planned, not present here.
Generic n8n support is also Planned.

## Infrastructure, operations and tests

- `.github/workflows/uat.yml` defines manual, dev-only WIF jobs behind the protected
  GitHub `uat` environment. `auth-only` is the default; Stage 2B adds explicit image
  publication and existing-service deployment choices. Privileged jobs alone can
  request OIDC tokens. The operator reports a successful worker deployment and
  ready UAT revision as of 2026-12-28; live embedding processing is unverified.
  `infra/setup_github_wif.sh` configures the dedicated pool/provider and service
  account with `--apply`, refusing existing target names. The operator runbook is
  `docs/gcp-workload-identity.md`. GitHub environment and branch protection were
  applied and API-verified on 2026-11-30; a successful manual token exchange was
  subsequently verified. Live policy inspection still needs GCP administrator access.
- `infra/uat/embedding-worker.yaml` fixes the worker's isolated runtime identity,
  environment, internal ingress, scale/concurrency limits and startup probe.
  `scripts/prepare_embedding_worker_uat.py` validates it and the two canonical DDL
  contracts, then writes offline review artifacts and an IAM proposal without cloud
  calls. `tests/infra/test_embedding_worker_uat.py` exercises resource isolation,
  placeholder startup and actual worker SQL targets. The Stage 2B runbook is
  `docs/cloud-run-embedding-uat.md`; provisioning and deployment remain separately gated.
- `infra/terraform/` declares the Stage 2C UAT repository, dataset/tables,
  runtime identity and IAM, plus Stage 2D UAT Pub/Sub resources in `pubsub.tf`.
  `pubsub.tf` reads the deployed Cloud Run URL and adds service-scoped Invoker IAM;
  it does not manage the Cloud Run service. The GCS state bucket has a separate
  administrator bootstrap in `infra/terraform/README.md`; the provider lockfile
  pins checksums. `docs/embedding-pubsub-uat.md` owns the supervised push/DLQ
  verification procedure. Stage 2D remains a declaration pending live review.
- `requirements-runtime.txt` is the hashed Linux/Python 3.11 runtime-only lock,
  constrained to CI package versions. The worker Dockerfile uses it and an amd64
  Python base digest, then copies only required packages. SQLGlot is CI-only.
- `.github/workflows/ci.yml` defines Stage 1 CI for pull requests targeting `dev`
  and `main`: Ubuntu 24.04, Python 3.11, read-only repository permissions, hashed
  wheel-only dependency installation, `pip check`, a blocking Ruff serious-error
  subset, an advisory full Ruff report, and the guarded offline test runner.
  It supplies no cloud credentials and performs no builds or deployments. A
  successful GitHub-hosted run remains Unverified until the workflow runs there.
- `requirements-ci.in` includes the runtime manifest and pins pytest,
  pytest-asyncio, and Ruff. `requirements-ci.txt` locks their transitive dependencies
  with hashes for Linux x86_64/Python 3.11; it is not a production dependency lock
  or a Windows lock. CI consumes this file without regenerating it. Update the
  lock whenever its inputs change. Regenerate with `uv==0.9.18` installed in an
  isolated tooling environment:

  ```sh
  uv pip compile requirements-ci.in --python-version 3.11 --python-platform x86_64-manylinux_2_39 --generate-hashes --only-binary :all: --index-url https://pypi.org/simple --output-file requirements-ci.txt
  ```

  Validate with the workflow's install, dependency check, lint, and offline-test
  commands on Linux/Python 3.11. Existing Ruff debt is advisory; only
  `E9,F63,F7,F82` blocks CI. Pytest plugin autoload is disabled and pytest-asyncio
  is explicitly loaded. The offline runner excludes integration-marked tests and
  fails on forbidden dependency attempts, even when an attempted call is caught.
- `infra/` contains `apify_receiver.Dockerfile`, `embedding_worker.Dockerfile`,
  `tier1_matcher_runner.Dockerfile`, `telegram_webhook.Dockerfile`,
  `reflection_runner.Dockerfile`, and `cloudbuild.yaml`. There is no Dockerfile for
  every service module. Cloud Build contains active deploy steps; live deployment is Unverified.
- `scripts/` contains `local_bootstrap.py`, `backfill_embeddings.py`, and
  `seed_preference_rules.py`. These may mutate external state; they are not documentation checks.
- `scripts/run_offline_tests.py` installs network, credential and secret guards before
  pytest collection, supplies dummy process settings and excludes integration-marked
  tests. Per-run pytest artifacts stay in ignored `tmp/` directories.
- `tests/agents/`, `tests/orchestration/`, `tests/retrieval/`, `tests/repositories/`,
  and `tests/services/` hold corresponding regression tests. Existing service tests
  cover normalization, ingestion auth/provenance, publication failure/recovery and
  worker retries. Test presence does not imply a passing run or deployed verification.
- `tests/services/test_embedding_offline.py` verifies the embedding HTTP route through
  real gateway/repository adapters with synthetic Vertex responses and fake BigQuery
  clients, covering both publication-ledger modes without live resources.
- `requirements.txt` declares dependency ranges; `pyproject.toml` declares Python
  compatibility, package discovery and development-tool settings. Neither is proof
  of the installed environment.

## Governance inventory

```text
AGENTS.md                           instruction hierarchy and policy ownership
ARCHITECTURE.md                     implemented/planned/unverified design and contracts
PROJECT_STRUCTURE.md                this inventory
README.md                           project entry point
.agents/
  rules/
    conventions.md                  layer and implementation conventions
    guardrails.md                   canonical security/privacy/cost requirements
    stack.md                        dependency and model configuration evidence
    remediation-backlog.md          informational unresolved findings and decisions
  skills/
    pipeline-orchestration/SKILL.md  current Python pipeline procedures
    bq-vector-search/SKILL.md        retrieval/vector/index procedures
    e2b-sandboxing/SKILL.md          generated-code sandbox procedures
    input-sanitization/SKILL.md      external-content trust boundaries
    langfuse-tracing/SKILL.md        privacy-safe tracing/correlation procedures
    litellm-instructor/SKILL.md      gateway/structured-output procedures
  workflows/
    add-agent.md                    adding an authorized Python agent
    debug-score-debate.md           investigating debate behavior
```

The root duplicate sanitization skill and misleading ADK-named skill/workflow have
been replaced in this documentation alignment. Skills own procedures, not another
copy of policy, schema, model mapping, or lifecycle contracts.
