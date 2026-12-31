# Stage 2D: UAT embedding Pub/Sub

## Boundary and review gate

This is the supervised Stage 2D procedure. The operator reports that its live happy
path, duplicate handling and DLQ forwarding scenarios were subsequently verified.
Those historical results were not repeated during Stage 2E.1, and publication ledger
live behavior remains unverified. Stage 2D is declared
in [Terraform](../infra/terraform/pubsub.tf); no plan, apply, message publication,
BigQuery write, Cloud Run request, or Vertex call is performed by repository review.
The operator reports Stage 2C provisioned and `embedding-worker-uat-00002-dhp`
ready in `us-central1` as of 2026-12-28. The existing worker has internal ingress,
Invoker IAM, a 300-second request timeout, and the publication ledger disabled.
This document's steps remain the reproducible procedure, not new live validation.

The Terraform root owns only `job-embedding-queue-uat`,
`job-embedding-push-uat`, `pubsub-push-uat`, `job-embedding-dlq-uat`,
`job-embedding-dlq-sub-uat` and their scoped IAM members. It reads the existing
Cloud Run service and project number. The deployment workflow still owns the service
lifecycle; historical topics, datasets, WIF and the worker runtime identity are
outside Stage 2D. The push endpoint is the service's default `run.app` URL plus
`/`, with an OIDC audience equal to the base service URL and the normal wrapped
Pub/Sub JSON envelope. Internal ingress and Invoker IAM remain required.

Before a separately authorized plan/apply, verify the project and service URL,
service revision/configuration, enabled Pub/Sub and Cloud Run APIs, existing state,
resource absence, and effective IAM. The apply principal needs
effective `iam.serviceAccounts.actAs` on the new push identity to configure
authenticated push. The first apply can use an administrator's existing authority;
otherwise bootstrap the identity and an account-scoped `actAs` grant separately,
with state review before continuing. Do not add project-wide `actAs` for this stage.
The service agent's OIDC token grant is separate.
The service agent is `service-697483422223@gcp-sa-pubsub.iam.gserviceaccount.com`.
Confirm it exists and inspect its inherited `iam.serviceAccounts.getOpenIdToken`
permission; stop for administrator review if the service identity is absent. The proposed
explicit `roles/iam.serviceAccountOpenIdTokenCreator` member applies only to
`pubsub-push-uat`. Its DLQ Publisher applies only to the DLQ topic, and its
Subscriber applies only to the source subscription. Do not publish until all
resources and IAM members have been applied and reviewed. The
[Terraform README](../infra/terraform/README.md#stage-2d-pubsub-proposal) lists
the expected nine creates and cost drivers.

## Supervised happy-path verification

Use a separately approved operator identity with limited UAT BigQuery query/write,
Pub/Sub Publisher on the UAT source topic, and log read permissions. Confirm that
the project, active account, dataset, topic, subscription, service URL and IAM are
the reviewed targets. Use a fresh synthetic ID. Run the following only after the
Stage 2D apply and IAM review have completed:

```bash
set -euo pipefail
PROJECT_ID=agentic-job-harvester-v2
JOB_ID="uat-stage2d-$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM"
test "$(gcloud config get-value project)" = "$PROJECT_ID"
gcloud auth list --filter='status:ACTIVE' --format='value(account)'
gcloud run services describe embedding-worker-uat --project="$PROJECT_ID" \
  --region=us-central1 --format='value(status.url)'
gcloud pubsub subscriptions describe job-embedding-push-uat \
  --project="$PROJECT_ID" --format='json(topic,pushConfig,ackDeadlineSeconds,deadLetterPolicy)'
```

Verify the displayed service URL is the default HTTPS `run.app` URL, the push
endpoint is that URL plus `/`, the audience is the base URL, and the OIDC email is
`pubsub-push-uat@agentic-job-harvester-v2.iam.gserviceaccount.com`. Inspect the
Invoker and Pub/Sub service-agent IAM policies before proceeding. A denied
inventory/read or any mismatch is a stop condition.

Insert exactly one synthetic raw job. The URL and description below are artificial;
do not use real candidate or employer data. Record the generated `JOB_ID`:

```bash
bq --project_id="$PROJECT_ID" query --use_legacy_sql=false --location=US \
  --parameter="job_id:STRING:$JOB_ID" <<'SQL'
ASSERT (SELECT COUNT(*) FROM `agentic-job-harvester-v2.job_intelligence_uat.raw_job_postings`
        WHERE job_id = @job_id) = 0 AS 'Synthetic job ID already exists';
INSERT `agentic-job-harvester-v2.job_intelligence_uat.raw_job_postings`
  (job_id, source, scraped_at, job_url, title, company, description, status)
VALUES
  (@job_id, 'stage2d-supervised', CURRENT_TIMESTAMP(),
   'https://example.com/uat-stage2d-synthetic', 'Synthetic ML Engineer',
   'UAT Example',
   'Synthetic UAT posting to verify one embedding worker delivery and its duplicate skip.',
   'NEW_RAW');
SQL
gcloud pubsub topics publish job-embedding-queue-uat --project="$PROJECT_ID" \
  --message="{\"job_id\":\"$JOB_ID\"}"
```

Record the publish message ID and time. Look for a Cloud Run POST `/` request with
HTTP 204 and an application log `Embedded job_id=<JOB_ID> dims=768`. A 503 or 500
means Pub/Sub should retry; investigate before changing a job or publishing again.
Logs may arrive after the request. Use the request timestamp and revision to
correlate them; a request log alone does not prove persistence.

```bash
gcloud logging read \
  'resource.type="cloud_run_revision" AND resource.labels.service_name="embedding-worker-uat" AND httpRequest.requestMethod="POST"' \
  --project="$PROJECT_ID" --freshness=30m --limit=30 \
  --format='table(timestamp,resource.labels.revision_name,httpRequest.status,httpRequest.requestUrl)'
gcloud logging read \
  "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"embedding-worker-uat\" AND SEARCH(\"$JOB_ID\")" \
  --project="$PROJECT_ID" --freshness=30m --limit=30 \
  --format='table(timestamp,resource.labels.revision_name,textPayload,jsonPayload.message)'
```

Run this query after the success log. Expected values are `raw_rows=1`,
`done_rows=1`, `embedding_row_count=1`, `dimensions=768`, and
`non_finite_values=0`. Record `embedded_at` for the duplicate check.

```bash
bq --project_id="$PROJECT_ID" query --use_legacy_sql=false --location=US \
  --parameter="job_id:STRING:$JOB_ID" <<'SQL'
WITH raw AS (
  SELECT status FROM `agentic-job-harvester-v2.job_intelligence_uat.raw_job_postings`
  WHERE job_id = @job_id
), embeddings AS (
  SELECT embedded_at, ARRAY_LENGTH(embedding) AS dimensions,
    (SELECT COUNTIF(IS_NAN(v) OR IS_INF(v)) FROM UNNEST(embedding) AS v) AS non_finite
  FROM `agentic-job-harvester-v2.job_intelligence_uat.job_embeddings`
  WHERE job_id = @job_id
)
SELECT
  (SELECT COUNT(*) FROM raw) AS raw_rows,
  (SELECT COUNTIF(status = 'EMBEDDING_DONE') FROM raw) AS done_rows,
  (SELECT COUNT(*) FROM embeddings) AS embedding_row_count,
  (SELECT MIN(dimensions) FROM embeddings) AS dimensions,
  (SELECT SUM(non_finite) FROM embeddings) AS non_finite_values,
  (SELECT MIN(embedded_at) FROM embeddings) AS embedded_at;
SQL
```

Republish the same completed `JOB_ID` once, record the second message ID and
time, and repeat both log checks and the query. Expect another HTTP 204 and an
application log `already processed`, no new `Embedded job_id=` log for this
delivery, one embedding row, and unchanged `embedded_at`.

```bash
gcloud pubsub topics publish job-embedding-queue-uat --project="$PROJECT_ID" \
  --message="{\"job_id\":\"$JOB_ID\"}"
```

This verifies one controlled completed duplicate skip. Legacy mode has no atomic
processing claim; concurrent deliveries, crashes and timeout windows can still
repeat inference or writes. Do not claim exactly-once processing.

## Separate retry and dead-letter exercise

Only after the happy path, use another fresh synthetic `job_id` **without** a raw
row. The worker's valid-but-missing-job path returns 503 before Vertex inference.
Publish it once to the UAT source topic and record the message ID. Observe repeated
Cloud Run 503 request logs and `Job not found for embedding` application logs.

```bash
FAILED_JOB_ID="uat-stage2d-missing-$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM"
bq --project_id="$PROJECT_ID" query --use_legacy_sql=false --location=US \
  --parameter="job_id:STRING:$FAILED_JOB_ID" \
  'SELECT COUNT(*) AS raw_rows FROM `agentic-job-harvester-v2.job_intelligence_uat.raw_job_postings` WHERE job_id = @job_id'
# Proceed only when raw_rows is 0.
gcloud pubsub topics publish job-embedding-queue-uat --project="$PROJECT_ID" \
  --message="{\"job_id\":\"$FAILED_JOB_ID\"}"
```

The push acknowledgment deadline is 310 seconds; 10–600 second exponential
backoff and Pub/Sub push backoff can make this test take longer than five request
times. The configured five delivery attempts is approximate. After forwarding,
inspect `subscription/dead_letter_message_count` and pull from
`job-embedding-dlq-sub-uat` without auto-ack. Confirm the dead-letter attributes
name `job-embedding-push-uat` as the source and that the wrapped original data
decodes to the synthetic ID. Record the delivery count and any errors. An empty
pull result alone does not prove that forwarding failed; inspect the metric and
retry after the backoff window.

```bash
gcloud pubsub subscriptions pull job-embedding-dlq-sub-uat \
  --project="$PROJECT_ID" --limit=1 --format=json
```

Do not pass `--auto-ack`. A malformed
envelope is unsuitable for this exercise because the worker acknowledges it with
204. Do not replay or acknowledge the DLQ message until its evidence has been
recorded and the operator has decided how to triage it. Do not use a real job to
force retries.

## Cost and operational risk

Topics and IAM have no meaningful idle throughput charge, but publication and
delivery bytes, retained unacknowledged backlog older than 24 hours, Cloud Run
requests, BigQuery queries/storage, logs and successful Vertex predictions can
incur charges. The DLQ subscription is persistent and keeps unacknowledged
messages for seven days; topic-level retention is not enabled. Review the DLQ
before its retention limit. A 204 after a
malformed message discards it; non-2xx responses can cause repeated work. Keep
the existing worker scale cap and budget alert under review. Pub/Sub's delivery
attempt count and dead-letter forwarding are best effort.

References: [authenticated Pub/Sub push](https://cloud.google.com/pubsub/docs/authenticate-push-subscriptions),
[OIDC-only service-account role](https://cloud.google.com/iam/docs/service-account-permissions),
[dead-letter permissions and attempts](https://cloud.google.com/pubsub/docs/dead-letter-topics),
[subscription properties](https://cloud.google.com/pubsub/docs/subscription-properties),
[Pub/Sub pricing](https://cloud.google.com/pubsub/pricing).
