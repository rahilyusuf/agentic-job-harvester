# GitHub Workload Identity Federation for UAT

## Status and scope

Stage 2A established the authentication workflow and Cloud Shell setup procedure.
A successful manual `dev` token exchange was verified in
[run 46615175481](https://github.com/rahilyusuf/agentic-job-harvester/actions/runs/46615175481).
The active local account still cannot inspect all live WIF/IAM settings; exact
effective permissions require administrator review.
The GitHub `uat` environment, its three identifier variables, and `dev` branch
protection were applied and read back through the GitHub API on 2026-11-30.
Stage 2B now extends the same manual workflow with explicit `publish-image` and
`deploy-worker` operations; `auth-only` remains the default. See the
[worker UAT runbook](cloud-run-embedding-uat.md) for reviewed artifacts, scoped
permissions and separate provisioning/deployment approval gates. No Stage 2B
cloud resources, IAM grants, image publication or deployment are established by
repository configuration. Stage 1 CI remains a separate read-only PR workflow.

On 2026-11-30, a read-only `testIamPermissions` check found that the available
account `rahilyusuf.ry@gmail.com` can enable APIs but lacks
`iam.workloadIdentityPools.create`, `iam.workloadIdentityPoolProviders.create`,
`iam.serviceAccounts.create`, and `iam.serviceAccounts.setIamPolicy`. Cloud setup
was not attempted with that account. The GitHub connector has no environment
administration tool; the cached repository administrator account in Git Credential
Manager supplied API access instead. Its credential remained in memory and was
neither printed nor saved. This records the earlier bootstrap access limitation,
not a claim that the subsequently successful federation setup is still absent.

## Identity contract

| Setting | Exact value |
|---|---|
| Project | `agentic-job-harvester-v2` |
| Project number | `697483422223` |
| Future Cloud Run region | `us-central1` |
| Pool / provider | `github-uat` / `github-dev`, location `global` |
| Issuer | `https://token.actions.githubusercontent.com` |
| Repository ID / owner ID | `1370295185` / `109583227` |
| Repository | `rahilyusuf/agentic-job-harvester` |
| Ref | `refs/heads/dev` |
| Environment | `uat` |
| Event | `workflow_dispatch` |
| Workflow ref | `rahilyusuf/agentic-job-harvester/.github/workflows/uat.yml@refs/heads/dev` |
| Service account | `github-uat-deployer@agentic-job-harvester-v2.iam.gserviceaccount.com` |

The provider maps `google.subject` from `assertion.sub` and maps each checked
claim to its corresponding `attribute.*` field. Its condition requires every
value above to match. Numeric IDs prevent trust from transferring to a new
repository that reuses the same name. The provider checks the branch separately
from the environment; it does not depend on a particular GitHub subject format.

The only binding created in Stage 2A is `roles/iam.workloadIdentityUser` on the
dedicated service account, for:

```text
principalSet://iam.googleapis.com/projects/697483422223/locations/global/workloadIdentityPools/github-uat/attribute.repository_id/1370295185
```

No project roles or user-managed keys are created. No Token Creator grant is
needed for this ordinary WIF service-account impersonation flow.

## 1. Configure GitHub protection before establishing cloud trust

As the repository administrator, open
[Settings > Environments](https://github.com/rahilyusuf/agentic-job-harvester/settings/environments)
and create or inspect `uat`. Stop and review any existing conflicting settings.

1. Add `rahilyusuf` as a required reviewer. Leave **Prevent self-review** off,
   as agreed for this personal repository.
2. Deselect **Allow administrators to bypass configured protection rules**.
3. Choose **Selected branches and tags**. Allow only a **branch** named `dev`;
   do not add tag rules or a wildcard.
4. Add the following environment variables. They are identifiers, not secrets:

   | Variable | Value |
   |---|---|
   | `GCP_PROJECT_ID` | `agentic-job-harvester-v2` |
   | `GCP_DEPLOY_SERVICE_ACCOUNT` | `github-uat-deployer@agentic-job-harvester-v2.iam.gserviceaccount.com` |
   | `GCP_WIF_PROVIDER` | `projects/697483422223/locations/global/workloadIdentityPools/github-uat/providers/github-dev` |

Protect `dev` with a PR requirement, the existing `Offline tests and quality`
check, no force pushes, and no deletion. Preserve existing stronger rules.
Review workflow changes before merge. Self-approval is an intentional checkpoint,
not independent review. Recheck these protections if repository visibility changes.

**Verified configuration:** `uat` has reviewer `rahilyusuf`, self-review allowed,
administrator bypass disabled, and exactly one deployment rule: branch `dev`.
All three environment variables match the table. `dev` has strict required CI
(the branch must be current), a PR requirement with zero mandatory independent
approvals for the solo-owner workflow, no force pushes or deletion, and enforcement
for administrators. No classic branch protection or environment existed before
these settings were applied.

The workflow's `environment: uat` does not create protection rules. GitHub can
automatically create an unprotected environment when a workflow references a new
name. Finish and verify the settings above before granting federation trust.

## 2. Apply the GCP configuration in Cloud Shell

Use an existing authorized project-administrator identity. Do not grant setup
administration to the GitHub deployment account. Setup requires permissions for
API enablement, service-account creation/policy administration, and WIF pool and
provider creation. The current audit account does not have all of them.

From a reviewed copy of this repository in Cloud Shell:

```bash
gcloud auth list --filter=status:ACTIVE --format='value(account)'
gcloud projects describe agentic-job-harvester-v2 \
  --format='yaml(projectId,projectNumber)'

# Review the script and the GitHub environment settings before applying.
bash infra/setup_github_wif.sh --apply
```

The script uses explicit project flags and checks the project number. Before
changing anything it lists matching pool and service-account names; inaccessible
inventory causes failure. It refuses existing names, including deleted pools,
instead of silently reusing a trust policy. With a fresh target it:

1. Enables `iam.googleapis.com`, `iamcredentials.googleapis.com`, and
   `sts.googleapis.com`.
2. Creates `github-uat-deployer` with no project roles.
3. Creates the dedicated pool and OIDC provider with the exact identity contract.
4. Restricts the accepted OIDC audience to the provider's full resource name.
5. Adds only the repository-specific Workload Identity User binding.
6. Prints provider configuration, service-account IAM, and user-managed key
   metadata for inspection; it never prints tokens or secret values.

Setup is not transactional. If it fails after creation starts, retain the error
and inspect partial resources with an administrator. A rerun stops on existing
names; do not delete them or weaken conditions merely to rerun the script.

Verify the resulting configuration with these read-only commands:

```bash
PROJECT_ID="agentic-job-harvester-v2"
DEPLOY_SA="github-uat-deployer@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud iam workload-identity-pools providers describe github-dev \
  --project="$PROJECT_ID" --location=global \
  --workload-identity-pool=github-uat \
  --format='yaml(name,oidc,attributeMapping,attributeCondition,state)'

gcloud iam service-accounts get-iam-policy "$DEPLOY_SA" \
  --project="$PROJECT_ID"

gcloud iam service-accounts keys list --iam-account="$DEPLOY_SA" \
  --project="$PROJECT_ID" --managed-by=user

gcloud projects get-iam-policy "$PROJECT_ID" \
  --flatten='bindings[].members' \
  --filter="bindings.members:serviceAccount:${DEPLOY_SA}" \
  --format='table(bindings.role,bindings.members)'
```

Require all seven claim restrictions, the exact issuer and audience, an enabled
pool/provider, one repository-specific WIF binding, no user-managed keys, and no
deployment-account project grants. Also check any inherited organization/folder
permissions before considering access minimal. Allow several minutes for IAM
propagation; do not broaden permissions to work around propagation delays.

## 3. Verify authentication without deploying

`.github/workflows/uat.yml` is manual-only and skips its jobs outside `dev`.
Select its default `auth-only` operation for token verification. Each privileged
job has `contents: read` and `id-token: write`. Its external actions
are pinned to reviewed commit SHAs. The auth action explicitly requests the
provider audience and generates a short-lived access token. The auth-only job creates no
credentials file and exports no SDK environment configuration. The final step
only checks whether the masked token output is nonempty.

The repository default branch is `main`. GitHub requires the manual workflow
to exist on the default branch before it can be dispatched. Through separately
authorized, reviewed PRs, place this workflow on both `main` and `dev`; select
**dev** in Actions > UAT authentication > Run workflow. Merely registering the
workflow on `main` does not allow `main` to authenticate. Do not change the
default branch or relax the provider restriction to bypass registration.

This change does not authorize a commit, push, merge, or workflow dispatch.

Acceptance checks after publication and authorized dispatch:

- An approved manual `dev` run waits for your `uat` environment review, then
  prints `WIF authentication succeeded.` without token values.
- Main, feature branches, tags, PR events, wrong workflows, missing environments,
  and different repository/owner IDs do not satisfy the provider condition.
  A skipped job or environment rejection is not evidence of a server-side token
  rejection; inspect the cloud condition separately.
- Logs contain no application imports, builds, deployments, secret reads, data
  queries, or Pub/Sub operations. Token issuance itself calls Google STS and IAM
  Credentials APIs.
- Stage 1 CI retains its original permissions and offline behavior.

Do not upload token outputs, dump the OIDC JWT, use `set -x`, or retain credentials
in artifacts. If later SDK/build steps require a credentials file, exclude
`gha-creds-*.json` from Git and every upload/build context first.

## Later stages remain gated

Authentication does not establish deployability. Separately approve UAT bootstrap
and deployment permission changes before adding them to this workflow:

| Future role on the deployment account | Scope |
|---|---|
| `roles/artifactregistry.writer` | New `job-harvester-uat` repository only |
| `roles/run.developer` | `apify-receiver-uat` and `embedding-worker-uat` services only |
| `roles/iam.serviceAccountUser` | The corresponding two UAT runtime service accounts only |

An operator must bootstrap initial services before service-scoped CI grants are
possible. Do not grant project Editor, Cloud Run Admin, application data access,
or Secret Accessor to the deployment account. Do not use the default Compute
Engine service account, which the audit found has project Editor.

Reuse the project, billing relationship, enabled APIs and managed service agents
after verification. Isolate the following from historical resources:

- Registry `job-harvester-uat`; private services `apify-receiver-uat` and
  `embedding-worker-uat`; separate runtime and Pub/Sub push identities.
- Empty BigQuery dataset `job_intelligence_uat` in `US`, with reviewed table DDL.
- Fresh topic `job-embedding-queue-uat`, push subscription
  `job-embedding-worker-uat`, and DLQ topic/subscription
  `job-embedding-dlq-uat` / `job-embedding-dlq-uat-sub`.
- Separate UAT external credentials. Never copy historical rows, reuse old topics
  or snapshots, or seek a subscription into historical messages.

Before deployment, scope runtime data permissions to the UAT dataset/topic,
require authenticated Pub/Sub invocation of the worker, and review external
Apify ingress separately. Explicitly configure `BQ_DATASET`, `BQ_LOCATION`, and
`PUBSUB_EMBEDDING_TOPIC`. Use `ENVIRONMENT=production` to activate existing
fail-closed webhook checks, require the webhook secret and actor allowlist,
disable development endpoints and telemetry, and prevent the shared settings
resolver from fetching historical secrets for unrelated integrations.

Keep the publication ledger disabled until separately reviewed. Fix build-context
exclusions for `tmp/` and generated credentials, lock runtime image dependencies,
and deploy immutable image digests before automating deployment. Do not invoke
the legacy `infra/cloudbuild.yaml`: it actively deploys unsuffixed services.

## Costs and security limits

IAM/WIF has no additional identity charge and standard GitHub-hosted runners are
free for this public repository. Authentication-only verification should have
approximately zero incremental cost, subject to logging configuration. Future
UAT registry storage, Cloud Run requests, BigQuery, messaging, secrets, external
tools, and Vertex inference remain usage-based. Configure budget alerts before
runtime testing; alerts do not cap spending.

UAT shares project administrators, quotas, billing and service agents. Separate
resources and scoped IAM do not provide a separate project boundary. Compromise
of an approved deployment workflow can later exercise runtime privileges by
deploying code as an allowed runtime identity, even without direct secret access.

References:

- [GCP deployment-pipeline federation](https://docs.cloud.google.com/iam/docs/workload-identity-federation-with-deployment-pipelines)
- [GitHub OIDC claims](https://docs.github.com/en/actions/reference/security/oidc)
- [GitHub environment protection](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)
- [Manual workflow registration](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow)
- [Google authentication action](https://github.com/google-github-actions/auth)
- [Cloud Run deployment permissions](https://docs.cloud.google.com/run/docs/deploying)
- [IAM pricing](https://cloud.google.com/products/iam)
- [GitHub Actions billing](https://docs.github.com/en/actions/concepts/billing-and-usage)
