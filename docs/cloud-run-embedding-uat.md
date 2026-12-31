# Stage 2B: embedding worker UAT

## Current boundary

The operator reports Stage 2C provisioned, the deployment workflow successful, and
`embedding-worker-uat-00002-dhp` ready in `us-central1` as of 2026-12-28.
The operator also reports separate prior live verification of (1) successful embedding
processing, (2) duplicate delivery handling, and (3) DLQ forwarding. Those results
precede Stage 2E.1 and were not repeated during the local cleanup. Effective IAM and
publication ledger live behavior remain **unverified by this repository cleanup**.
The historical first-deployment steps below are retained for reference; the
[Pub/Sub runbook](embedding-pubsub-uat.md) describes its own validation scope.

## Stage 2E.1 deployment compatibility

The existing UAT revision has seven reviewed placeholder environment variables for
Langfuse, LiteLLM, Telegram, E2B and Apify. The next worker manifest omits them.
The UAT workflow's **pre-deployment** service check accepts only the exact reviewed
legacy environment or the exact new environment; it still checks service identity,
image policy, resources, service account, ingress, authentication, and IAM policy.
The **post-deployment** check accepts only the new environment. Unexpected variables,
values, or duplicate names fail both checks, including a new environment padded with
duplicate entries to the legacy entry count. This compatibility can be removed after a successful
deployment and a confirmed new-only service metadata check on the live UAT service.
Stage 2E.1 does not perform that deployment or live metadata check.

Fixed target: project `agentic-job-harvester-v2` (`697483422223`), region
`us-central1`, service `embedding-worker-uat`, Docker repository `job-harvester-uat`,
runtime `embedding-worker-uat@agentic-job-harvester-v2.iam.gserviceaccount.com`,
dataset `job_intelligence_uat` in `US`. Stage 2B did not create Pub/Sub resources;
Stage 2D now declares them for independent review.

The existing Stage 2A successful manual authentication run is
[46615175481](https://github.com/rahilyusuf/agentic-job-harvester/actions/runs/46615175481).
It does not prove deployment permissions or worker behavior.

Stage 2C declared the initial UAT infrastructure in
[Terraform](../infra/terraform/README.md). The manual creation commands below remain
the Stage 2B reviewed reference and must not be run alongside Terraform; doing both
would create name collisions and unmanaged IAM changes. The operator's report is the
current deployment evidence; repository files alone do not verify live resources.

## Prepare and review artifacts offline

Install the hashed CI tools in an isolated Python 3.11 environment. Then run from
the reviewed repository root, using a new output directory on each preparation:

```bash
python -m pip install --require-hashes --only-binary=:all: -r requirements-ci.txt
python -B scripts/prepare_embedding_worker_uat.py --output-dir tmp/uat-review
```

Review `bigquery.sql`, `iam-plan.json`, `embedding-worker.yaml`, `worker.env`, and
`review.json`. The generator cannot provision, grant IAM, deploy, or invoke a service.
It refuses existing output directories. It parses BigQuery SQL and requires exactly
the approved two CREATE TABLE contracts, rejecting historical or unexpected
resources, additional statements, CTAS, schema drift, and unresolved substitutions.
Local parsing and contract validation are not server-side BigQuery validation.

`sql/job_embeddings.sql` uses `embedding ARRAY<FLOAT64>`: BigQuery ARRAY columns
are REPEATED and cannot have a column-level NOT NULL modifier. This syntax correction
does not relax the existing application requirement for exactly 768 finite numbers.
The generator retains canonical raw partitioning/clustering and creates no vector index.

After a separately approved image publication, prepare again with the exact digest:

```bash
python -B scripts/prepare_embedding_worker_uat.py --output-dir tmp/uat-image-review \
  --image 'us-central1-docker.pkg.dev/agentic-job-harvester-v2/job-harvester-uat/embedding-worker@sha256:REPLACE_WITH_64_HEX_DIGEST'
```

The placeholder is deliberately invalid until replaced. The generator rejects mutable
tags, other registries, and other projects. A preparation without `--image` contains
`__IMAGE_DIGEST__` and is a review template, not a deployable manifest.

`review.json` records source and artifact SHA-256 values. Before any later execution,
verify these against both the reviewed files and the same source checkout:

```bash
python3 - tmp/uat-image-review <<'PY'
import hashlib, json, sys
from pathlib import Path
review = Path(sys.argv[1])
data = json.loads((review / 'review.json').read_text())
for name, expected in data['source_sha256'].items():
    assert hashlib.sha256(Path(name).read_bytes()).hexdigest() == expected, name
for name, expected in data['artifact_sha256'].items():
    assert hashlib.sha256((review / name).read_bytes()).hexdigest() == expected, name
print('Reviewed sources and artifacts unchanged')
PY
```

Checksums are byte-exact; use the same line endings as the reviewed checkout when
comparing sources across Windows and Linux. They detect drift, but do not replace
human approval or authenticate the review.
The workflow summary records the commit, pushed digest and artifact checksums so an
operator can reproduce and compare the review from the same checkout.

## Permission contract and evidence limits

The worker's default legacy path actually performs:

| Operation | Target | Required permissions covered by the proposed grants |
|---|---|---|
| Raw job SELECT | UAT raw table | `bigquery.jobs.create`, `bigquery.tables.getData` |
| Status UPDATE, including failure reset | UAT raw table | query creation, table read and `bigquery.tables.updateData` |
| Embedding MERGE, matched UPDATE and unmatched INSERT | UAT embedding table | query creation, table read and data update |
| Table metadata | The two UAT tables | `bigquery.tables.get` |
| Shared raw adapter streaming insert | UAT raw table | `bigquery.tables.updateData`; this method is not invoked by the worker |

Propose `roles/bigquery.jobUser` on the project and `roles/bigquery.dataEditor`
on **each of the two tables**, not on the project or historical dataset. Query-job
creation does not grant historical table data access. As the job owner the runtime
can inspect its own jobs; it needs no project-wide Job Viewer grant. Existing offline
adapter tests are not SQL emulation or evidence of effective live IAM.

The current SDK constructs `PredictionServiceClient` from
`google.cloud.aiplatform_v1beta1`, targets `us-central1-aiplatform.googleapis.com`,
and calls `predict` on
`projects/agentic-job-harvester-v2/locations/us-central1/publishers/google/models/text-embedding-004`.
The proposed custom role contains only `aiplatform.endpoints.predict` and
`serviceusage.services.use`. It grants no model deployment, training, tuning, or
administration rights. Prediction-only permission is not a per-model spending cap.
The operator's earlier live happy path establishes one successful inference at that
time. Future entitlement, quota and availability were not reverified in this cleanup.
Direct Vertex embeddings are the approved ingestion architecture; preserve the model,
dimensions, request format and region contract.

The deployer gets repository-scoped Artifact Registry Writer, Service Account User
on this runtime account only, and Cloud Run Developer on this existing service only.
Cloud Run Developer includes `run.routes.invoke` on that service. Internal ingress and
Invoker IAM still apply, so this permission does not make the service public. Review
and explicitly approve this invocation permission with the service-scoped deployer grant.
It gets no project-wide Cloud Run role, application data role, Secret Accessor,
Editor, Owner, or new Token Creator grant. The same-project Cloud Run service agent
retrieves images; the runtime does not need Artifact Registry access.
The [Stage 2C Terraform root](../infra/terraform/README.md) also declares a
project-level custom role with only `resourcemanager.projects.get` for the existing
GitHub deployer to resolve project metadata; it grants no application data access.

Before approval, an administrator must inspect inherited roles, groups, conditional
bindings, authorized views and dataset/table ACLs. Generated narrow grants alone do
not prove the runtime has no other effective access. Do not claim historical
isolation is live-verified until that audit succeeds. Do not execute negative data
queries merely to validate this repository change.

## Stage 2B manual Cloud Shell reference: superseded by Stage 2C Terraform

These commands record the reviewed Stage 2B proposal, not an automatic setup script.
Use the [Stage 2C Terraform procedure](../infra/terraform/README.md) for first
provisioning. Do not execute this manual block after choosing Terraform ownership.
Nothing here is run by the artifact generator.

```bash
PROJECT_ID="agentic-job-harvester-v2"
PROJECT_NUMBER="697483422223"
REGION="us-central1"
REPOSITORY="job-harvester-uat"
SERVICE="embedding-worker-uat"
DATASET="job_intelligence_uat"
RUNTIME="${SERVICE}@${PROJECT_ID}.iam.gserviceaccount.com"
DEPLOYER="github-uat-deployer@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud projects describe "$PROJECT_ID" --format='yaml(projectId,projectNumber)'
gcloud artifacts repositories describe "$REPOSITORY" --project="$PROJECT_ID" --location="$REGION"
gcloud iam service-accounts describe "$RUNTIME" --project="$PROJECT_ID"
bq show --format=prettyjson "${PROJECT_ID}:${DATASET}"
gcloud run services describe "$SERVICE" --project="$PROJECT_ID" --region="$REGION"
gcloud iam service-accounts get-iam-policy "$DEPLOYER" --project="$PROJECT_ID"
gcloud iam workload-identity-pools providers describe github-dev --project="$PROJECT_ID" \
  --location=global --workload-identity-pool=github-uat
```

Confirm project number, WIF restrictions and GitHub environment protection. Treat
PERMISSION_DENIED as a blocker, not absence. Create only after confirmed NOT_FOUND;
review existing resources and custom roles before reuse. Never rerun Stage 2A setup
to change a working provider. The earlier audit could not inspect registry or WIF IAM.

The creation steps below record the Stage 2B manual proposal for reference only.
Use the Stage 2C Terraform procedure for first provisioning. Do not execute this
block alongside Terraform; partially completed provisioning needs review.

```bash
set -euo pipefail
test "$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')" = "$PROJECT_NUMBER"
gcloud services enable artifactregistry.googleapis.com run.googleapis.com \
  bigquery.googleapis.com aiplatform.googleapis.com --project="$PROJECT_ID"

gcloud artifacts repositories create "$REPOSITORY" --project="$PROJECT_ID" \
  --location="$REGION" --repository-format=docker --immutable-tags \
  --labels=environment=uat --description="UAT service images"
gcloud iam service-accounts create embedding-worker-uat --project="$PROJECT_ID" \
  --display-name="Embedding worker UAT runtime"
bq --project_id="$PROJECT_ID" mk --dataset --location=US --label=environment:uat \
  --description="Isolated UAT job intelligence" "${PROJECT_ID}:${DATASET}"

# Use the exact reviewed, checksum-verified artifact; never regenerate into this pipe.
bq --project_id="$PROJECT_ID" --location=US query --use_legacy_sql=false \
  < tmp/uat-review/bigquery.sql

gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:${RUNTIME}" \
  --role=roles/bigquery.jobUser --condition=None
for TABLE in raw_job_postings job_embeddings; do
  bq add-iam-policy-binding --member="serviceAccount:${RUNTIME}" \
    --role=roles/bigquery.dataEditor "${PROJECT_ID}:${DATASET}.${TABLE}"
done
gcloud iam roles create uatEmbeddingPredictor --project="$PROJECT_ID" \
  --title="UAT embedding prediction" --stage=GA \
  --permissions=aiplatform.endpoints.predict,serviceusage.services.use
gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:${RUNTIME}" \
  --role="projects/${PROJECT_ID}/roles/uatEmbeddingPredictor" --condition=None
gcloud artifacts repositories add-iam-policy-binding "$REPOSITORY" --project="$PROJECT_ID" \
  --location="$REGION" --member="serviceAccount:${DEPLOYER}" --role=roles/artifactregistry.writer
gcloud iam service-accounts add-iam-policy-binding "$RUNTIME" --project="$PROJECT_ID" \
  --member="serviceAccount:${DEPLOYER}" --role=roles/iam.serviceAccountUser
```

No data is loaded. Do not create publications tables, indexes, topics, subscriptions,
push identities, or real integration secrets. Inspect resulting IAM and empty-table
schemas before proceeding to another approval gate.

## First deployment: separate verification and approval

Only after explicit publication approval, manually dispatch `publish-image` from
`dev`, approve the `uat` environment job, and record the digest. It does not deploy.
Prepare `tmp/uat-image-review` with that digest from the same reviewed commit.
Inspect and verify its checksums before separately approving the first deployment.

An operator must bootstrap once; service-scoped CI IAM cannot authorize first creation.

Before granting the deployer [Cloud Run Developer](https://docs.cloud.google.com/iam/docs/roles-permissions/run#run.developer)
on this service, explicitly approve and record its included `run.routes.invoke`
permission. The deployer can invoke the service from an allowed source without a
separate Invoker role. Internal ingress and the Invoker IAM check still apply; this
grant does not make the service public. If the deployer must have no invocation
permission, skip this binding and submit a service-scoped custom deployment role
without `run.routes.invoke` for review.

```bash
gcloud run services replace tmp/uat-image-review/embedding-worker.yaml \
  --project="$PROJECT_ID" --region="$REGION"
gcloud run services update "$SERVICE" --project="$PROJECT_ID" --region="$REGION" \
  --invoker-iam-check
gcloud run services describe "$SERVICE" --project="$PROJECT_ID" --region="$REGION" \
  --format=json > /tmp/uat-service.json
gcloud run services get-iam-policy "$SERVICE" --project="$PROJECT_ID" --region="$REGION" \
  --format=json > /tmp/uat-policy.json
python -B scripts/prepare_embedding_worker_uat.py --check-service /tmp/uat-service.json \
  --check-policy /tmp/uat-policy.json

# Grant only after the private service passes inspection and invocation permission review.
gcloud run services add-iam-policy-binding "$SERVICE" --project="$PROJECT_ID" \
  --region="$REGION" --member="serviceAccount:${DEPLOYER}" --role=roles/run.developer
```

Require no allUsers/allAuthenticatedUsers binding and no disabled Invoker IAM check.
Review inherited project invocation rights separately. Normal CI has no setIamPolicy
grant and never changes invocation IAM.

## Manual releases and verification

The existing `.github/workflows/uat.yml` remains manual and dev-only; its path and
WIF restrictions do not change. `auth-only` stays the default. `publish-image` and
`deploy-worker` are explicitly selected operations behind the protected `uat`
environment. There is no push or merge trigger and no arbitrary target input.
Only the active worker release is allowed by its concurrency group.

Each worker run installs hashed CI tools, runs the guarded offline suite, generates
review artifacts, builds linux/amd64, and checks network-disabled, credential-free,
non-root startup. It builds before WIF credential files exist, authenticates before
push, and reauthenticates before deployment. Images use full commit/run/attempt tags
in an immutable-tag repository and deployments use the pushed digest, never latest.
`deploy-worker` fails if the service is absent or metadata/IAM violates the boundary;
it does not bootstrap or provision. It verifies configuration and readiness afterward.
The exported-service check accepts Cloud Run's optional `name: http1` and
`protocol: TCP` defaults on its single port 8080; the source manifest remains strict.

The manifest uses internal ingress, enabled-by-default Invoker IAM, min 0/max 1 at
both levels, concurrency 1, 1 CPU/1Gi memory, request-based billing, no CPU boost,
300s timeout and an HTTP startup probe. It routes 100% to the latest ready revision.
Probe/startup/revision readiness is **not evidence that embedding processing works**.
GitHub-hosted runners cannot directly invoke an internal-ingress service. No HTTP
processing, BigQuery data query or Vertex inference is performed by deployment checks.

Placeholders prevent unrelated secret resolution; they do not authenticate requests.
Only the worker app is launched, with no other business routes. Offline tests forbid
Secret Manager, Vertex, BigQuery and telemetry client construction during startup.
Production receiver authentication still fails closed without its separate webhook
secret. Cloud Run ingress and Invoker IAM protect the worker's processing route.
The runtime gets no Firestore, Pub/Sub, or Secret Manager role. Keep telemetry off.

Local verification commands:

```bash
actionlint .github/workflows/ci.yml .github/workflows/uat.yml
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python -B scripts/run_offline_tests.py -p pytest_asyncio.plugin
docker build --platform linux/amd64 -f infra/embedding_worker.Dockerfile -t embedding-worker-uat:local .
# Run the workflow's network-none startup and package/file inspection steps locally.
```

Docker Desktop's Linux engine was unavailable during initial implementation. Report
Docker verification as blocked until a real build and startup check succeeds. Do not
infer image behavior solely from the Dockerfile or host tests.

Runtime lock regeneration with isolated `uv==0.9.18` tooling:

```bash
uv pip compile requirements.txt --constraint requirements-ci.txt --python-version 3.11 \
  --python-platform x86_64-manylinux_2_36 --generate-hashes --only-binary :all: \
  --index-url https://pypi.org/simple --output-file requirements-runtime.txt
```

CI adds SQLGlot only for offline SQL inspection; it is absent from runtime dependencies.
If frozen CI versions have no compatible runtime wheels, stop for dependency review.
Do not silently upgrade runtime packages or copy CI development tools into the image.

## Costs, logging and rollback

Use stdout/stderr INFO logs and managed Cloud Run collection, not a new exporter or
Logging Writer grant. Do not log tokens, environment dumps, request bodies or prompts.
Labels identify UAT resources. Configure a small project budget alert before processing
tests; instance caps and budget alerts are not spending caps or exactly-once guarantees.
With no traffic or subscription, normal costs are image storage and deployment startup;
model inference and BigQuery processing have not been tested or authorized.

Immutable tagged artifacts cannot be automatically deleted by registry cleanup policies.
Review registry storage monthly; do not promise automatic keep-last-five deletion.
Preserve previous deployed digests/revision names for separately approved rollback:

```bash
# First verify this revision belongs to this UAT service and its reviewed image/config.
gcloud run services update-traffic embedding-worker-uat \
  --project=agentic-job-harvester-v2 --region=us-central1 \
  --to-revisions=REPLACE_WITH_VERIFIED_UAT_REVISION=100
```

Rollback is not executed by repository validation. After rollback, the release
metadata validator intentionally rejects split/old traffic until the next deployment
has been explicitly reviewed; an operator must resolve that state, not weaken checks.

References: [BigQuery DDL](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/data-definition-language),
[query permissions](https://docs.cloud.google.com/bigquery/docs/running-queries),
[IAM roles](https://docs.cloud.google.com/bigquery/docs/access-control),
[Vertex prediction](https://docs.cloud.google.com/vertex-ai/docs/reference/rpc/google.cloud.aiplatform.v1),
[Cloud Run ingress](https://docs.cloud.google.com/run/docs/securing/ingress),
[Invoker IAM](https://docs.cloud.google.com/run/docs/securing/managing-access),
[registry cleanup](https://docs.cloud.google.com/artifact-registry/docs/repositories/cleanup-policy).
