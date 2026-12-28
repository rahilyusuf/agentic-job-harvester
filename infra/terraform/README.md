# UAT infrastructure: Stage 2C and Stage 2D

This root is fixed to project `agentic-job-harvester-v2`. Stage 2C declares the UAT
Docker repository, `job_intelligence_uat` with exactly two worker tables, the runtime
service account, the additive IAM grants in the
[Stage 2B runbook](../../docs/cloud-run-embedding-uat.md), and a deployer project
metadata lookup grant. Stage 2D adds the isolated UAT Pub/Sub resources in
[pubsub.tf](pubsub.tf). The operator reports Stage 2C provisioned and the worker
ready on revision `embedding-worker-uat-00002-dhp` as of 2026-12-28. This root does
not manage historical resources, WIF, the existing deployer account, Cloud Run
service lifecycle, APIs, a vector index, or the publication ledger.

The earlier runbook includes imperative GCP creation commands; running them after
Terraform would create name collisions or grants outside this state. Its
service-scoped Cloud Run Developer grant belongs after the first deployment. The
root `.gitignore` previously excluded `.terraform.lock.hcl`; it now keeps the
provider lockfile trackable while ignoring state, credentials, and plans.

The canonical schemas are [raw postings](../../sql/raw_job_postings.sql) and
[embeddings](../../sql/job_embeddings.sql). The JSON schemas retain field order,
types, and required modes. `REPEATED FLOAT64` represents `ARRAY<FLOAT64>`; the
application enforces the 768 finite value requirement. The raw table retains
daily `scraped_at` partitioning, 365-day partition expiry, no required partition
filter, and `status, company` clustering. The embeddings table retains `job_id`
clustering and no partition or index. Review both SQL files and the Stage 2B
generator allowlist before changing these Terraform schemas.

## Stage 2D Pub/Sub proposal

The new source topic `job-embedding-queue-uat` has one authenticated push
subscription, `job-embedding-push-uat`. A data source reads the existing
`embedding-worker-uat` service and uses its default HTTPS `run.app` URL with `/` as
the push endpoint. The OIDC audience is the service URL without `/`. There is no
payload unwrapping; the worker receives the standard Pub/Sub JSON envelope. The
`pubsub-push-uat` identity gets `roles/run.invoker` on this Cloud Run service only.
The Pub/Sub service agent gets `roles/iam.serviceAccountOpenIdTokenCreator` on that push
identity only. Google documents `iam.serviceAccounts.getOpenIdToken` as required;
the service agent may already inherit it, but this explicit narrow binding makes
token generation independent of an unverified inherited role. Audit the inherited
role before apply and omit the proposed binding if an approved review concludes it
is redundant. The grant cannot mint OAuth access tokens or sign arbitrary data;
no project-wide Token Creator role is proposed.

The dead-letter topic `job-embedding-dlq-uat` has a pull subscription
`job-embedding-dlq-sub-uat` for operator triage. The Pub/Sub service agent gets
`roles/pubsub.publisher` on that topic and `roles/pubsub.subscriber` on the source
push subscription. These additive member bindings allow forwarding and source
acknowledgment; they grant no application publisher role. The source subscription
follows the push identity, Invoker, token, DLQ topic Publisher, and DLQ subscription
in the Terraform graph. Its own Subscriber binding must follow its creation; publish
nothing until the whole apply and IAM review finish.

The 310-second push acknowledgment deadline is also Pub/Sub's HTTP request timeout;
it exceeds Cloud Run's existing 300-second timeout by 10 seconds, avoiding a normal
request timing out at Pub/Sub first. A 10–600 second exponential retry backoff
limits rapid repeated Vertex/BigQuery calls; Pub/Sub push backoff may further delay
delivery. Five delivery attempts is a best-effort DLQ threshold, not an exact count.
Both subscriptions explicitly retain unacknowledged messages for seven days and
never expire for inactivity (`ttl = ""`); acknowledged messages are not retained.
Topic-level retention is not enabled, so acknowledged source messages are not
kept for replay at the topic.
The DLQ pull deadline is 60 seconds for supervised triage. These settings do not
provide exactly-once processing in the legacy worker.

Before a later supervised plan, an administrator must verify `pubsub.googleapis.com`
and `run.googleapis.com` are enabled, the fixed project number is `697483422223`,
the named UAT topics/subscriptions/push identity are absent, and the existing Cloud
Run service URL, internal ingress, Invoker check, runtime identity and 300-second
timeout are as reviewed. Confirm the Pub/Sub service agent exists before binding
its IAM members; if it is absent, stop for administrator review of service identity
creation. Inventory errors are blockers, not evidence of absence.
The apply principal needs Pub/Sub topic/subscription and IAM management permissions,
Cloud Run service IAM policy access, and effective `iam.serviceAccounts.actAs` on
`pubsub-push-uat` to create or update an authenticated push subscription. Because
the identity does not exist before this change, an administrator can use existing
effective authority for the first apply, or separately bootstrap the identity and
an account-scoped `actAs` grant before completing the remaining resources. Review
any out-of-band bootstrap against Terraform state; do not create a project-wide
`actAs` grant for this stage. Remove a temporary account-scoped grant afterward.
The GitHub deployer and worker runtime receive no new permissions.

With Stage 2C resources already in the same Terraform state, the expected Stage 2D
plan is **nine creates and zero updates, replacements or deletes**:

```text
google_pubsub_topic.embedding_uat
google_pubsub_topic.embedding_dlq_uat
google_service_account.pubsub_push_uat
google_service_account_iam_member.pubsub_push_oidc_creator
google_cloud_run_service_iam_member.pubsub_push_invoker
google_pubsub_topic_iam_member.dlq_service_agent_publisher
google_pubsub_subscription.embedding_dlq_uat
google_pubsub_subscription.embedding_push_uat
google_pubsub_subscription_iam_member.source_service_agent_subscriber
```

`data.google_project.uat` and `data.google_cloud_run_service.embedding_worker_uat`
are reads, not managed creates. Review a later saved plan against the list above;
reject a missing/different service URL, project number, IAM member, resource name,
or any action on Stage 2C/historical resources. Cloud plan/apply is outside this
repository change. The [Stage 2D runbook](../../docs/embedding-pubsub-uat.md)
contains the supervised live verification procedure.

## Separate state bucket bootstrap

The GCS backend requires its bucket to exist before `terraform init`. A GCP
administrator must approve and run this **once** in Cloud Shell. Confirm the active
admin account, project number, global bucket-name availability, and inherited IAM
first. Stop on an existing name, `PERMISSION_DENIED`, or any unexpected result.
The IAM replacement below targets only the newly created bucket; the temporary
policy file stays outside Git.

```bash
set -euo pipefail
PROJECT_ID=agentic-job-harvester-v2
PROJECT_NUMBER=697483422223
BUCKET=agentic-job-harvester-v2-terraform-state-uat
ADMIN_EMAIL=REPLACE_WITH_APPROVED_ADMIN_EMAIL
test "$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')" = "$PROJECT_NUMBER"
test "$(gcloud auth list --filter='status:ACTIVE' --format='value(account)')" = "$ADMIN_EMAIL"
CHECK_FILE="$(mktemp)"
if gcloud storage buckets describe "gs://$BUCKET" --project="$PROJECT_ID" >"$CHECK_FILE" 2>&1; then
  echo 'State bucket already exists; stop for review.' >&2
  exit 1
fi
if grep -Eqi 'PERMISSION_DENIED|permission denied|FORBIDDEN|UNAUTHENTICATED|(^|[^0-9])(401|403)([^0-9]|$)' "$CHECK_FILE"; then
  cat "$CHECK_FILE" >&2
  echo 'Bucket inventory was denied; stop for administrator review.' >&2
  exit 1
fi
if ! grep -Eqi 'NOT_FOUND|Not found:|(^|[^0-9])404([^0-9]|$)' "$CHECK_FILE"; then
  cat "$CHECK_FILE" >&2
  echo 'Bucket inventory failed; do not treat this as absence.' >&2
  exit 1
fi
rm -f "$CHECK_FILE"
gcloud storage buckets create "gs://$BUCKET" --project="$PROJECT_ID" \
  --location=us-central1 --default-storage-class=STANDARD \
  --uniform-bucket-level-access --pap --labels=environment=uat,purpose=terraform-state
gcloud storage buckets update "gs://$BUCKET" --versioning
POLICY_FILE="$(mktemp)"
chmod 600 "$POLICY_FILE"
cat > "$POLICY_FILE" <<EOF
{"bindings":[{"role":"roles/storage.admin","members":["user:${ADMIN_EMAIL}"]}]}
EOF
gcloud storage buckets set-iam-policy "gs://$BUCKET" "$POLICY_FILE"
rm -f "$POLICY_FILE"
gcloud storage buckets describe "gs://$BUCKET" \
  --format='yaml(name,location,storageClass,versioning,iamConfiguration,labels)'
gcloud storage buckets get-iam-policy "gs://$BUCKET"
```

Only the approved admin gets a direct bucket binding. Project, folder, and
organization grants may still allow inherited access; an administrator must audit
those separately. No GitHub deployer or worker state access is proposed. Protect
the bucket and retained state generations. Review version-storage cost periodically.
The [GCS backend](https://developer.hashicorp.com/terraform/language/backend/gcs)
supports locking and recommends object versioning.

## Authentication and local checks

Use Terraform **1.10.5** and the committed lockfile. `gcloud` CLI credentials and
Application Default Credentials (ADC) are separate. On a workstation, authorize
the same administrator account for both; Cloud Shell can use its active account.
Do not use a service-account key. Run from the repository root:

```bash
set -euo pipefail
PROJECT_ID=agentic-job-harvester-v2
ADMIN_EMAIL=REPLACE_WITH_APPROVED_ADMIN_EMAIL
unset GOOGLE_APPLICATION_CREDENTIALS GOOGLE_CREDENTIALS GOOGLE_OAUTH_ACCESS_TOKEN GOOGLE_BACKEND_CREDENTIALS GOOGLE_BACKEND_ACCESS_TOKEN GOOGLE_BACKEND_IMPERSONATE_SERVICE_ACCOUNT GOOGLE_IMPERSONATE_SERVICE_ACCOUNT
gcloud auth login "$ADMIN_EMAIL"
gcloud config set project "$PROJECT_ID"
gcloud auth application-default login "$ADMIN_EMAIL" --project="$PROJECT_ID"
test "$(gcloud auth list --filter='status:ACTIVE' --format='value(account)')" = "$ADMIN_EMAIL"
gcloud projects describe "$PROJECT_ID" --format='yaml(projectId,projectNumber)'
cd infra/terraform
terraform version
terraform fmt -check -recursive
terraform init -backend=false -lockfile=readonly
terraform validate
```

`init -backend=false` downloads the pinned provider without accessing the state
bucket or creating state. When generating the lockfile initially, omit
`-lockfile=readonly` once, review the result, then use it for later runs. Keep
`.terraform/`, state, credentials, and generated plans out of Git.

## Historical Stage 2C first plan and apply

The following first-apply example records the Stage 2C review gate. Stage 2C is
operator-reported provisioned; do not run this example for Stage 2D. A later Stage
2D plan must use the existing state and the nine-create inventory above.

An administrator must verify that `artifactregistry.googleapis.com` and
`bigquery.googleapis.com` appear in the enabled-service list for the fixed project
before planning. The check below stops if listing fails or either API is missing;
do not interpret an inventory error as a disabled API. If an API is missing, stop
and obtain administrator approval for each exact API. Only then may an administrator
replace `APPROVED_MISSING_API` with that name and run
`gcloud services enable APPROVED_MISSING_API --project=agentic-job-harvester-v2`.
Then rerun the enabled-service check before planning. The runbook also names
`run.googleapis.com` and `aiplatform.googleapis.com` for later deployment and
inference; verify and approve those separately before those stages. This root
does not manage project services. Administrators must also approve the custom role,
project-level job creation and custom-role bindings, two table grants, repository
Writer, Service Account User, and the deployer project lookup grant. Audit
inherited IAM, authorized views, and dataset ACLs before claiming effective
isolation. Do not infer absence from
`PERMISSION_DENIED`.

After state bucket bootstrap and approvals, from `infra/terraform`:

```bash
set -euo pipefail
PROJECT_ID=agentic-job-harvester-v2
ADMIN_EMAIL=REPLACE_WITH_APPROVED_ADMIN_EMAIL
unset GOOGLE_APPLICATION_CREDENTIALS GOOGLE_CREDENTIALS GOOGLE_OAUTH_ACCESS_TOKEN GOOGLE_BACKEND_CREDENTIALS GOOGLE_BACKEND_ACCESS_TOKEN GOOGLE_BACKEND_IMPERSONATE_SERVICE_ACCOUNT GOOGLE_IMPERSONATE_SERVICE_ACCOUNT
test "$(gcloud auth list --filter='status:ACTIVE' --format='value(account)')" = "$ADMIN_EMAIL"
gcloud auth application-default login "$ADMIN_EMAIL" --project="$PROJECT_ID"
test "$(gcloud projects describe agentic-job-harvester-v2 --format='value(projectNumber)')" = 697483422223
ENABLED_APIS="$(gcloud services list --enabled --project="$PROJECT_ID" --format='value(config.name)')"
for API in artifactregistry.googleapis.com bigquery.googleapis.com; do
  if ! grep -Fxq "$API" <<< "$ENABLED_APIS"; then
    echo "$API is not reported enabled; stop for administrator review." >&2
    exit 1
  fi
done
expect_absent() {
  local check_file
  check_file="$(mktemp)"
  if "$@" >"$check_file" 2>&1; then
    cat "$check_file" >&2
    echo 'Expected an absent UAT resource; stop for review.' >&2
    exit 1
  fi
  if grep -Eqi 'PERMISSION_DENIED|permission denied|FORBIDDEN|UNAUTHENTICATED|(^|[^0-9])(401|403)([^0-9]|$)' "$check_file"; then
    cat "$check_file" >&2
    echo 'Inventory was denied; stop for administrator review.' >&2
    exit 1
  fi
  if ! grep -Eqi 'NOT_FOUND|Not found:|(^|[^0-9])404([^0-9]|$)' "$check_file"; then
    cat "$check_file" >&2
    echo 'Inventory failed; do not treat this as absence.' >&2
    exit 1
  fi
  rm -f "$check_file"
}
expect_absent gcloud artifacts repositories describe job-harvester-uat --project=agentic-job-harvester-v2 --location=us-central1
expect_absent bq show --format=prettyjson agentic-job-harvester-v2:job_intelligence_uat
expect_absent gcloud iam service-accounts describe embedding-worker-uat@agentic-job-harvester-v2.iam.gserviceaccount.com --project=agentic-job-harvester-v2
expect_absent gcloud iam roles describe uatEmbeddingPredictor --project=agentic-job-harvester-v2
EXISTING_ROLES="$(gcloud iam roles list --project=agentic-job-harvester-v2 --show-deleted --filter='name:uatEmbeddingPredictor' --format='value(name)')"
test -z "$EXISTING_ROLES"
expect_absent gcloud iam roles describe uatDeployerProjectLookup --project=agentic-job-harvester-v2
EXISTING_LOOKUP_ROLES="$(gcloud iam roles list --project=agentic-job-harvester-v2 --show-deleted --filter='name:uatDeployerProjectLookup' --format='value(name)')"
test -z "$EXISTING_LOOKUP_ROLES"
gcloud iam service-accounts describe github-uat-deployer@agentic-job-harvester-v2.iam.gserviceaccount.com --project=agentic-job-harvester-v2
gcloud iam service-accounts get-iam-policy github-uat-deployer@agentic-job-harvester-v2.iam.gserviceaccount.com --project=agentic-job-harvester-v2
gcloud iam workload-identity-pools providers describe github-dev --project=agentic-job-harvester-v2 --location=global --workload-identity-pool=github-uat
# Inspect existing WIF and inherited IAM under the Stage 2B runbook before continuing.
terraform init -lockfile=readonly
terraform fmt -check -recursive
terraform validate
mkdir -p ../../tmp
PLAN=../../tmp/stage2c-uat.tfplan
terraform plan -out="$PLAN"
terraform show "$PLAN"
terraform show -json "$PLAN" | jq -r '.resource_changes[] | select(.mode == "managed") | [.address, (.change.actions | join(","))] | @tsv'
terraform show -json "$PLAN" | jq -e '[.resource_changes[] | select(.mode == "managed" and .change.actions != ["create"])] | length == 0'
terraform show -json "$PLAN" | jq -e '[.resource_changes[] | select(.mode == "managed" and .change.actions == ["create"])] | length == 14'
EXPECTED_ADDRESSES=../../tmp/stage2c-expected-addresses.txt
ACTUAL_ADDRESSES=../../tmp/stage2c-actual-addresses.txt
cat > "$EXPECTED_ADDRESSES" <<'EOF'
google_artifact_registry_repository.uat
google_bigquery_dataset.uat
google_bigquery_table.raw_job_postings
google_bigquery_table.job_embeddings
google_service_account.runtime
google_project_iam_custom_role.uat_embedding_predictor
google_project_iam_custom_role.uat_deployer_project_lookup
google_project_iam_member.runtime_bigquery_job_user
google_bigquery_table_iam_member.runtime_raw_editor
google_bigquery_table_iam_member.runtime_embeddings_editor
google_project_iam_member.runtime_predictor
google_project_iam_member.deployer_project_lookup
google_artifact_registry_repository_iam_member.deployer_writer
google_service_account_iam_member.deployer_runtime_user
EOF
sort "$EXPECTED_ADDRESSES" > "$EXPECTED_ADDRESSES.sorted"
terraform show -json "$PLAN" | jq -r '.resource_changes[] | select(.mode == "managed") | .address' | sort > "$ACTUAL_ADDRESSES"
diff -u "$EXPECTED_ADDRESSES.sorted" "$ACTUAL_ADDRESSES"
# Only after human approval of this exact saved plan:
read -r -p 'Type APPROVE-STAGE2C-14-CREATES after reviewing the exact targets and grants: ' APPROVAL
test "$APPROVAL" = APPROVE-STAGE2C-14-CREATES
terraform apply "$PLAN"
```

Expected for a first apply: **14 creates; zero updates, replacements, or deletes**:

```text
google_artifact_registry_repository.uat
google_bigquery_dataset.uat
google_bigquery_table.raw_job_postings
google_bigquery_table.job_embeddings
google_service_account.runtime
google_project_iam_custom_role.uat_embedding_predictor
google_project_iam_custom_role.uat_deployer_project_lookup
google_project_iam_member.runtime_bigquery_job_user
google_bigquery_table_iam_member.runtime_raw_editor
google_bigquery_table_iam_member.runtime_embeddings_editor
google_project_iam_member.runtime_predictor
google_project_iam_member.deployer_project_lookup
google_artifact_registry_repository_iam_member.deployer_writer
google_service_account_iam_member.deployer_runtime_user
```

If the original twelve resources are already in Terraform state, do not run the
first-apply block. Plan against that state and review only the two new lookup role
addresses as creates before any separately approved apply.

The deployer data source should read the existing identity. Reject any unexpected
target or action, including every update, replacement, and deletion. Name
collisions, state drift, missing APIs, and IAM errors require investigation before
apply. Replan after configuration, backend, identity, or inventory changes. The
saved plan is local and ignored by Git. `prevent_destroy` and BigQuery
`deletion_protection` guard Terraform deletion, but do not prevent out-of-band
actions or the reviewed 365-day raw partition expiration.

The Stage 2C runbook defers service-scoped `roles/run.developer` until a digest-pinned
Cloud Run service exists and its included `run.routes.invoke` permission receives
separate approval. Stage 2C granted no Cloud Run role; Stage 2D proposes only
service-scoped Invoker for its push identity.

## Cost and deletion risk

| Resource | Cost driver | Deletion risk |
|---|---|---|
| State bucket (outside root) | Standard object storage, retained versions, soft delete, operations | State loss or lock disruption; preserve bucket and generations |
| Docker repository | Image storage and data transfer after publication; empty repository has no image bytes | Loss of release digests; Terraform destroy blocked |
| UAT dataset | Empty dataset has no data storage; later queries/storage bill | Dataset and table loss; Terraform destroy blocked |
| `raw_job_postings` | Storage and queries after loading | Data loss; destroy blocked; partitions expire after 365 days |
| `job_embeddings` | Storage and queries after loading | Embedding loss; destroy blocked |
| Runtime service account | IAM API use has no direct charge | Identity disruption; Terraform destroy blocked |
| `uatEmbeddingPredictor` custom role | No direct IAM charge; later Vertex predictions are billed | Prediction permission disruption; Terraform destroy blocked |
| `uatDeployerProjectLookup` custom role | No direct IAM charge | Deployer loses project metadata lookup if removed; Terraform destroy blocked |
| Runtime project `bigquery.jobUser` member | No direct IAM charge; future queries are billed | Worker cannot create query jobs if removed |
| Runtime raw-table `bigquery.dataEditor` member | No direct IAM charge | Worker cannot read or update UAT raw rows if removed |
| Runtime embeddings-table `bigquery.dataEditor` member | No direct IAM charge | Worker cannot merge UAT embeddings if removed |
| Runtime project custom-role member | No direct IAM charge; future inference is billed | Worker cannot call Vertex prediction if removed |
| Deployer repository `artifactregistry.writer` member | No direct IAM charge; stored images are billed | GitHub workflow cannot push images if removed |
| Deployer project lookup member | No direct IAM charge | Deployer cannot read project metadata if removed |
| Deployer runtime `iam.serviceAccountUser` member | No direct IAM charge | GitHub workflow cannot deploy using this runtime identity if removed |
| UAT Pub/Sub topics and subscriptions | Publish/delivery throughput, retained unacknowledged bytes older than 24 hours, and possible regional data transfer | Backlog or DLQ evidence loss; Terraform destroy blocked |
| Push identity and four narrow IAM members | No direct IAM charge; delivered requests can incur Cloud Run, BigQuery and Vertex costs | Push auth or DLQ forwarding stops if removed |

Check current [Cloud Storage](https://cloud.google.com/storage/pricing),
[Artifact Registry](https://cloud.google.com/artifact-registry/pricing),
[BigQuery](https://cloud.google.com/bigquery/pricing), and
[IAM](https://cloud.google.com/iam/pricing),
[Pub/Sub](https://cloud.google.com/pubsub/pricing),
[Cloud Run](https://cloud.google.com/run/pricing), and
[Vertex AI](https://cloud.google.com/vertex-ai/pricing) prices before approval.
