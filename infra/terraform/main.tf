locals {
  project_id = "agentic-job-harvester-v2"
  region     = "us-central1"
  dataset_id = "job_intelligence_uat"
  runtime_id = "embedding-worker-uat"
  uat_labels = { environment = "uat" }
}

provider "google" {
  project = local.project_id
  region  = local.region
}

# Stage 2A already owns this account and its Workload Identity Federation policy.
data "google_service_account" "deployer" {
  project    = local.project_id
  account_id = "github-uat-deployer"
}

resource "google_artifact_registry_repository" "uat" {
  project       = local.project_id
  location      = local.region
  repository_id = "job-harvester-uat"
  description   = "UAT service images"
  format        = "DOCKER"
  labels        = local.uat_labels

  docker_config {
    immutable_tags = true
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_bigquery_dataset" "uat" {
  project                    = local.project_id
  dataset_id                 = local.dataset_id
  location                   = "US"
  description                = "Isolated UAT job intelligence"
  labels                     = local.uat_labels
  delete_contents_on_destroy = false

  lifecycle {
    prevent_destroy = true
  }
}

# These schemas mirror the reviewed sql/ DDL. Any schema change requires
# updating the canonical SQL and the Stage 2B generator's allowlist as well.
resource "google_bigquery_table" "raw_job_postings" {
  project                  = local.project_id
  dataset_id               = google_bigquery_dataset.uat.dataset_id
  table_id                 = "raw_job_postings"
  description              = "Raw job postings as ingested from Apify/n8n scrapers. One row per unique job_id."
  schema                   = file("${path.module}/schemas/raw_job_postings.json")
  clustering               = ["status", "company"]
  deletion_protection      = true
  require_partition_filter = false
  labels                   = local.uat_labels

  time_partitioning {
    type          = "DAY"
    field         = "scraped_at"
    expiration_ms = 31536000000
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_bigquery_table" "job_embeddings" {
  project             = local.project_id
  dataset_id          = google_bigquery_dataset.uat.dataset_id
  table_id            = "job_embeddings"
  description         = "Pre-computed 768-dim embeddings for all EMBEDDING_DONE jobs. Used by Tier 1 VECTOR_SEARCH."
  schema              = file("${path.module}/schemas/job_embeddings.json")
  clustering          = ["job_id"]
  deletion_protection = true
  labels              = local.uat_labels

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_service_account" "runtime" {
  project      = local.project_id
  account_id   = local.runtime_id
  display_name = "Embedding worker UAT runtime"

  lifecycle {
    prevent_destroy = true
  }
}
