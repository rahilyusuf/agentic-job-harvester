# Stage 2D declares 2 topics, 2 subscriptions, 1 service account, and 4 IAM grants.
# Cloud Run remains owned by the deployment workflow.

# DATA LOOKUP: Read the existing project number to identify its Pub/Sub service agent.
# Data blocks read existing resources; they do not create new ones.
data "google_project" "uat" {
  project_id = local.project_id
}

# DATA LOOKUP: Read the already deployed worker and its default run.app URL.
data "google_cloud_run_service" "embedding_worker_uat" {
  project  = local.project_id
  location = local.region
  name     = local.runtime_id
}

# LOCAL VALUES: Reuse the service agent identity and worker URL in the blocks below.
locals {
  pubsub_service_agent = "serviceAccount:service-${data.google_project.uat.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
  worker_url           = trimsuffix(data.google_cloud_run_service.embedding_worker_uat.status[0].url, "/")
}

# TOPIC 1/2: Jobs published here are delivered to the embedding worker.
resource "google_pubsub_topic" "embedding_uat" {
  project = local.project_id
  name    = "job-embedding-queue-uat"
  labels  = local.uat_labels

  lifecycle {
    prevent_destroy = true
  }
}

# TOPIC 2/2: Failed messages are forwarded here after repeated delivery attempts.
resource "google_pubsub_topic" "embedding_dlq_uat" {
  project = local.project_id
  name    = "job-embedding-dlq-uat"
  labels  = local.uat_labels

  lifecycle {
    prevent_destroy = true
  }
}

# SERVICE ACCOUNT 1/1: This dedicated identity represents authenticated pushes
# to the UAT worker; it is not the worker's runtime identity.
resource "google_service_account" "pubsub_push_uat" {
  project      = local.project_id
  account_id   = "pubsub-push-uat"
  display_name = "UAT embedding Pub/Sub push identity"

  lifecycle {
    prevent_destroy = true
  }
}

# IAM GRANT 1/4: Let the Pub/Sub service agent mint OIDC tokens for the push
# service account only, so requests can authenticate to Cloud Run.
resource "google_service_account_iam_member" "pubsub_push_oidc_creator" {
  service_account_id = google_service_account.pubsub_push_uat.name
  role               = "roles/iam.serviceAccountOpenIdTokenCreator"
  member             = local.pubsub_service_agent
}

# IAM GRANT 2/4: Let the push service account invoke only this Cloud Run service.
resource "google_cloud_run_service_iam_member" "pubsub_push_invoker" {
  project  = data.google_cloud_run_service.embedding_worker_uat.project
  location = data.google_cloud_run_service.embedding_worker_uat.location
  service  = data.google_cloud_run_service.embedding_worker_uat.name
  role     = "roles/run.invoker"
  member   = google_service_account.pubsub_push_uat.member
}

# IAM GRANT 3/4: Let the Pub/Sub service agent publish failed messages to the
# UAT dead-letter topic only.
resource "google_pubsub_topic_iam_member" "dlq_service_agent_publisher" {
  project = local.project_id
  topic   = google_pubsub_topic.embedding_dlq_uat.name
  role    = "roles/pubsub.publisher"
  member  = local.pubsub_service_agent
}

# SUBSCRIPTION 1/2: Keep dead-letter messages available for supervised pull and
# triage. This subscription does not push messages to the worker.
resource "google_pubsub_subscription" "embedding_dlq_uat" {
  project                    = local.project_id
  name                       = "job-embedding-dlq-sub-uat"
  topic                      = google_pubsub_topic.embedding_dlq_uat.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"
  retain_acked_messages      = false
  labels                     = local.uat_labels

  expiration_policy {
    ttl = ""
  }

  lifecycle {
    prevent_destroy = true
  }
}

# SUBSCRIPTION 2/2: Deliver source-topic messages to POST / on the existing
# worker with an OIDC token and the standard wrapped Pub/Sub JSON envelope.
resource "google_pubsub_subscription" "embedding_push_uat" {
  project                    = local.project_id
  name                       = "job-embedding-push-uat"
  topic                      = google_pubsub_topic.embedding_uat.id
  ack_deadline_seconds       = 310
  message_retention_duration = "604800s"
  retain_acked_messages      = false
  labels                     = local.uat_labels

  # The endpoint includes /; the token audience is the base service URL.
  push_config {
    push_endpoint = "${local.worker_url}/"

    oidc_token {
      service_account_email = google_service_account.pubsub_push_uat.email
      audience              = local.worker_url
    }
  }

  # Space out failed deliveries instead of retrying them immediately.
  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  # Forward after approximately five unsuccessful deliveries.
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.embedding_dlq_uat.id
    max_delivery_attempts = 5
  }

  # Keep this subscription even when UAT is idle.
  expiration_policy {
    ttl = ""
  }

  lifecycle {
    prevent_destroy = true

    precondition {
      condition     = can(regex("^https://[a-z0-9-]+([.][a-z0-9-]+)*[.]run[.]app$", local.worker_url))
      error_message = "The existing worker must expose its default HTTPS run.app service URL."
    }
  }

  # Create authentication and the DLQ path before activating push delivery.
  depends_on = [
    google_service_account_iam_member.pubsub_push_oidc_creator,
    google_cloud_run_service_iam_member.pubsub_push_invoker,
    google_pubsub_topic_iam_member.dlq_service_agent_publisher,
    google_pubsub_subscription.embedding_dlq_uat,
  ]
}

# IAM GRANT 4/4: Let the Pub/Sub service agent acknowledge a source message
# after forwarding it to the DLQ. This grant follows subscription creation.
resource "google_pubsub_subscription_iam_member" "source_service_agent_subscriber" {
  project      = local.project_id
  subscription = google_pubsub_subscription.embedding_push_uat.name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_service_agent
}
