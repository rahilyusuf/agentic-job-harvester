# Stage 2E.1 ingestion cleanup review

## Approved scope and sequence

The user approved direct Vertex embeddings for ingestion and local cleanup only.
The sequence was: audit and baseline; remove intelligence imports and services;
retain ingestion contracts; reduce local diagnostics to read-only routes; support
the exact UAT worker environment transition; regenerate hashed locks; run offline
regressions and isolated source checks. Terraform resources, historical cloud
resources, IAM, live data, deployments, Git history and the receiver deployment
were outside this change. No cloud commands, commits, pushes or merges were run.

## Dependency and file decisions

| Path | Decision | Evidence and reason |
|---|---|---|
| `services/apify_receiver.py`, `services/normalizers/`, `services/ingestion_publications.py`, `services/publication_dispatcher.py` | Keep/refactor | Active webhook, normalization, deduplication, publication and reconciliation chain. Sanitizer moved into the normalizer package without changing its storage transform. |
| `repositories/raw_jobs_repo.py`, `repositories/publications_repo.py`, `repositories/embeddings_repo.py`, `repositories/interfaces.py` | Keep/refactor | Active BigQuery raw, ledger and embedding adapters; remove only retrieval and intelligence protocols. |
| `schemas/job_models.py`, `schemas/publication_models.py`, `sql/raw_job_postings.sql`, `sql/job_embeddings.sql`, `sql/job_publications.sql` | Keep/refactor | Active validation and intended DDL. The historical embedding table description remains byte-for-byte for UAT DDL compatibility; only obsolete index comments were removed. |
| `gateway/client.py`, `config/settings.py` | Refactor | Direct Vertex prediction remains identical; remove chat client and unrelated credential requirements. Apify token lookup occurs only through the receiver getter. |
| `services/embedding_worker.py`, `observability/ingestion_logging.py`, `observability/diagnostics.py` | Keep/refactor | Active Pub/Sub worker, safe structured logging, exception diagnostics and redaction. Remove Langfuse startup while configuring ingestion logs for the worker. |
| `devtools/` | Refactor | Preserve protected local metadata and fixture preview; remove `/dev/ingestion/execute` and its write adapter/schema/test paths. Inherited production handlers still have side effects. |
| `scripts/prepare_embedding_worker_uat.py`, `infra/uat/embedding-worker.yaml`, `.github/workflows/uat.yml` | Refactor | Exact legacy or new environment accepted in precheck only; new environment required in manifest and postcheck. Existing IAM, image, ingress, auth, service account and resource checks remain. |
| `infra/apify_receiver.Dockerfile`, `infra/embedding_worker.Dockerfile`, `.dockerignore` | Keep/refactor | Digest-pinned Python 3.11, hashed install, non-root user and selective source copies. Dockerignore continues to exclude local tooling, credentials and tests. |
| `.github/workflows/ci.yml`, `requirements*.txt`, `requirements-ci.in`, `pyproject.toml` | Refactor | Preserve guarded CI while removing legacy environment and package requirements; CI still runs dependency, serious Ruff and offline test gates. Local `devtools` is excluded from wheel packages. |
| `scripts/backfill_embeddings.py`, `scripts/plan_publication_migration.py`, `scripts/verify_publication_ledger.py`, `scripts/run_offline_tests.py` | Keep/refactor | Embedding maintenance, explicit ledger planning/harness and guarded tests remain. Removed irrelevant dummy credentials and relocated sanitizer hash source. |
| `infra/terraform/**`, `Input/**`, `docs/ingestion-publications.md`, `docs/gcp-workload-identity.md` | Keep/review | Terraform and fixture data untouched. Operational docs updated; ledger live behavior and effective IAM remain unverified. |
| `agents/**`, `orchestration/**`, `retrieval/**`, `tools/**`, intelligence `services/`, repositories, schemas, SQL, old tests and Dockerfiles | Remove | No retained ingestion entry point imports these after exports were narrowed. Historical code remains available through Git. |
| `gateway/litellm_config.yaml`, `observability/setup.py`, `infra/cloudbuild.yaml`, `installed-packages.txt`, obsolete diagrams and `.agents` intelligence skills/workflows | Remove | Chat proxy, Langfuse setup, active legacy Cloud Build deploy steps and historical intelligence guidance are outside this repository's runtime. |
| `.agents/rules/remediation-backlog.md` | Review/keep | Historical intelligence rows remain marked as such; open ingestion security and data findings remain visible. |

The current source layout is in [PROJECT_STRUCTURE.md](../PROJECT_STRUCTURE.md).
The full working-tree diff is available as the local `tmp/stage2e-review.diff`
artifact. Git history at `1400d8819df84aadd49a8436471ed77164d74ef9`
still contains, for example, `agents/router_agent.py`.

## Dependency reduction

Direct runtime declarations fell from **18 to 9**. Fully hashed Linux amd64
Python 3.11 runtime distributions fell from **140 to 55**; CI distributions fell
from **146 to 63**. LiteLLM, Instructor, Google ADK, Langfuse, E2B, Firestore,
NumPy and Telegram packages are absent from the reduced lock. `google-genai`
remains a **transitive** dependency of `google-cloud-aiplatform`, not an
application import or direct declaration. Secret Manager remains for receiver
Apify token resolution; worker startup needs no Apify or intelligence credential.

## Test inventory and verification

The original commit has 21 test modules. Seven intelligence or Langfuse modules
were intentionally removed: router, scorer debate, orchestration sanitizer,
pipeline, regex prefilter, vector matcher and obsolete observability privacy.
The other 14 modules remain; the new storage sanitizer module brings the final
inventory to 15. Retained ingestion logging, receiver, normalizer, worker,
publication, diagnostics, local access and UAT tests continue to run. New cases
cover the storage sanitizer, removed local write route, logging restoration,
exact old/new UAT precheck, drift rejection and strict postcheck migration.

The original commit snapshot collected **780 tests: 773 selected, 7 live integration
tests deselected** under the cached Python 3.11 CI environment. The original full
run had 772 passes and one Windows subprocess import timeout in the old devtools
test; it made zero forbidden network attempts. That same test passed when rerun
alone (1 passed, zero forbidden attempts), indicating a timing-sensitive baseline
import under the full Windows run. An earlier baseline using Python 3.14
environment, excluding the SQLGlot-dependent infra module, had 733 passes and the
same 7 deselections.

The cleaned tree's complete guarded suite ran in a disposable Python 3.11
environment installed from the reduced CI lock: **665 passed, 7 live integration
tests deselected, zero forbidden network attempts**. The seven live GCP tests
are deselected by the guard; there are no other intentional skips. The
serious Ruff gate and GitHub Actions `actionlint` check passed.
`uv pip check` passed after adding pytest's Windows-only `colorama` dependency to
that disposable Windows environment; the Linux lock correctly excludes it.
Both source payloads imported from isolated directories with no `devtools`, agents
or scripts. The isolated worker completed lifespan startup with no legacy secrets.
The later container verification below confirmed the Dockerfile runtime controls.

## Regression risks and later acceptance

### Stage 2E.1 review follow-up (2026-12-31)

The UAT pre-deployment validator now rejects duplicate environment names before
comparing the exact allowed maps and their paired entry counts. Eight new cases
cover a new environment padded with each possible duplicate name to the legacy
length; strict post-deployment rejection is asserted as well. Receiver settings
tests now cover an existing environment token, an absent token, a successful
mock Secret Manager lookup, and failures during client construction and access.
The receiver-specific lookup returns a separate settings copy so a resolved token
does not populate the shared worker settings cache. All secret access remains mocked
under the guarded offline suite. The complete follow-up Python 3.11 run passed
**678 tests**, deselected the same **7 live integration tests**, and made **zero
forbidden dependency attempts**. The build-only workflow passed `actionlint` but
was not executed.

### Local Docker verification (2026-12-31)

The current working tree at `86ff428c4e48d0d6cff62d5d082f54d76db2274c`
included eight staged cleanup follow-up files and no unstaged or untracked files
when the builds started. Docker Desktop's `desktop-linux` context connected to a
Linux x86_64 engine (Docker Server 29.10.2). Both Dockerfiles built successfully
for `linux/amd64` from this working tree. The existing comparison image was
preserved. Sizes below use the same `docker image inspect .Size` metric: image
bytes before storage compression, including layers shared with other images.

| Image | Image ID | Size (bytes) | Size (MiB) |
|---|---|---:|---:|
| Existing `embedding-worker-uat:local` | `sha256:5654320f155440fa8f09ecb30977723b892efd4b3c85e5b373694a13024733d7` | 1,414,871,840 | 1,349.33 |
| Cleaned `stage2e-worker:verify-86ff428-20261231` | `sha256:d93808bdcc4c87485db7ce696d8099f9b57712a0928a6f7c719271d8f143ab6d` | 567,286,764 | 541.01 |
| Cleaned `stage2e-receiver:verify-86ff428-20261231` | `sha256:285eca78fc3af29fa93fb4295fd6fd01c9864d0d27bfd38043f2f3d40b91c277` | 567,378,613 | 541.09 |

The cleaned worker is 847,585,076 bytes (59.9%) smaller than the preserved
worker comparison image by this metric. Both new containers started with
`--network none` and only dummy local environment values. The worker required
no Apify or intelligence credentials. Health checks returned `{"status":"ok"}`
for both services. Runtime UID was 1000, with `appuser` set in each image.
`python -m pip check` reported no broken requirements in either container.
Installed distributions matched all 55 runtime lock packages plus only the three
base image tools (`pip`, `setuptools`, `wheel`): 58 distributions per image.
LiteLLM, Instructor, Langfuse, Google ADK, E2B, Firestore, Telegram, NumPy and
CI-only packages were absent. The worker image omitted receiver and normalizer
sources; the receiver image omitted gateway and worker sources. Neither contained
tests, devtools, scripts, local input data, agent instructions or credential files.
Both verification containers were removed after checking their exact IDs; all
three image tags remain. No Apify endpoint was called and no cloud command,
authentication, image push or deployment was performed. The
[build-only workflow](../.github/workflows/docker-verify.yml) uses the same smoke
logic and passed `actionlint`, but was not run on GitHub Actions.

1. The first later UAT deployment must see either exact reviewed legacy metadata
   or exact new metadata before replace, and exact new metadata afterward. Remove
   legacy precheck compatibility only after successful new-only live metadata
   verification. The workflow's other safety checks remain mandatory.
2. The local Docker build and smoke gate is complete as recorded above. A future
   GitHub Actions build-only run can independently reproduce it without cloud
   authentication or deployment.
3. Keep the publication ledger disabled until a separately approved live validation
   and rollout. Reconciliation authentication, SQL safety and effective cloud IAM
   remain backlog findings; this cleanup does not claim to fix them.
4. A later deployment or live test is separate from Stage 2E.1. The operator's
   previously verified live embedding happy path, duplicate handling and DLQ
   forwarding are documented in the UAT runbooks and were not repeated here.
