#!/usr/bin/env bash
# Stage 2A only. Run in Cloud Shell after configuring the protected uat environment.
set -euo pipefail

if [[ $# -ne 1 || "$1" != "--apply" ]]; then
  echo "Usage: bash infra/setup_github_wif.sh --apply" >&2
  echo "Read docs/gcp-workload-identity.md and protect the GitHub uat environment first." >&2
  exit 2
fi

PROJECT_ID="agentic-job-harvester-v2"
PROJECT_NUMBER="697483422223"
POOL_ID="github-uat"
PROVIDER_ID="github-dev"
DEPLOY_SA_ID="github-uat-deployer"
DEPLOY_SA="${DEPLOY_SA_ID}@${PROJECT_ID}.iam.gserviceaccount.com"
POOL_RESOURCE="projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${POOL_ID}"
PROVIDER_RESOURCE="${POOL_RESOURCE}/providers/${PROVIDER_ID}"

# Fail before mutations when the target is wrong, inventory is inaccessible, or
# names already exist. Never silently reuse an unreviewed trust configuration.
test "$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')" = "$PROJECT_NUMBER"
EXISTING_POOL="$(gcloud iam workload-identity-pools list \
  --project="$PROJECT_ID" --location=global --show-deleted \
  --filter="name=${POOL_RESOURCE}" --format='value(name)')"
EXISTING_SA="$(gcloud iam service-accounts list \
  --project="$PROJECT_ID" --filter="email=${DEPLOY_SA}" --format='value(email)')"
if [[ -n "$EXISTING_POOL" || -n "$EXISTING_SA" ]]; then
  echo "A target pool or service account already exists. Stop and inspect it; do not overwrite it." >&2
  exit 1
fi

gcloud services enable iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com \
  --project="$PROJECT_ID"

gcloud iam service-accounts create "$DEPLOY_SA_ID" \
  --project="$PROJECT_ID" --display-name="GitHub UAT deployer"

gcloud iam workload-identity-pools create "$POOL_ID" \
  --project="$PROJECT_ID" --location=global --display-name="GitHub UAT"

MAPPING="google.subject=assertion.sub"
MAPPING+=",attribute.repository_id=assertion.repository_id"
MAPPING+=",attribute.repository_owner_id=assertion.repository_owner_id"
MAPPING+=",attribute.repository=assertion.repository"
MAPPING+=",attribute.ref=assertion.ref"
MAPPING+=",attribute.environment=assertion.environment"
MAPPING+=",attribute.event_name=assertion.event_name"
MAPPING+=",attribute.workflow_ref=assertion.workflow_ref"

CONDITION="attribute.repository_id == '1370295185'"
CONDITION+=" && attribute.repository_owner_id == '109583227'"
CONDITION+=" && attribute.repository == 'rahilyusuf/agentic-job-harvester'"
CONDITION+=" && attribute.ref == 'refs/heads/dev'"
CONDITION+=" && attribute.environment == 'uat'"
CONDITION+=" && attribute.event_name == 'workflow_dispatch'"
CONDITION+=" && attribute.workflow_ref == 'rahilyusuf/agentic-job-harvester/.github/workflows/uat.yml@refs/heads/dev'"

gcloud iam workload-identity-pools providers create-oidc "$PROVIDER_ID" \
  --project="$PROJECT_ID" --location=global --workload-identity-pool="$POOL_ID" \
  --display-name="GitHub dev UAT" \
  --issuer-uri="https://token.actions.githubusercontent.com" \
  --allowed-audiences="$PROVIDER_RESOURCE" \
  --attribute-mapping="$MAPPING" --attribute-condition="$CONDITION"

gcloud iam service-accounts add-iam-policy-binding "$DEPLOY_SA" \
  --project="$PROJECT_ID" --role="roles/iam.workloadIdentityUser" \
  --member="principalSet://iam.googleapis.com/${POOL_RESOURCE}/attribute.repository_id/1370295185"

gcloud iam workload-identity-pools providers describe "$PROVIDER_ID" \
  --project="$PROJECT_ID" --location=global --workload-identity-pool="$POOL_ID" \
  --format='yaml(name,oidc,attributeMapping,attributeCondition,state)'
gcloud iam service-accounts get-iam-policy "$DEPLOY_SA" --project="$PROJECT_ID"
gcloud iam service-accounts keys list \
  --iam-account="$DEPLOY_SA" --project="$PROJECT_ID" --managed-by=user

echo "Stage 2A configuration applied. Verify the output against docs/gcp-workload-identity.md."
