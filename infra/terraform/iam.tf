# Each grant is an additive member binding from docs/cloud-run-embedding-uat.md.
resource "google_project_iam_member" "runtime_bigquery_job_user" {
  project = local.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.runtime.member
}

resource "google_bigquery_table_iam_member" "runtime_raw_editor" {
  project    = local.project_id
  dataset_id = google_bigquery_table.raw_job_postings.dataset_id
  table_id   = google_bigquery_table.raw_job_postings.table_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.runtime.member
}

resource "google_bigquery_table_iam_member" "runtime_embeddings_editor" {
  project    = local.project_id
  dataset_id = google_bigquery_table.job_embeddings.dataset_id
  table_id   = google_bigquery_table.job_embeddings.table_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.runtime.member
}

resource "google_project_iam_custom_role" "uat_embedding_predictor" {
  project     = local.project_id
  role_id     = "uatEmbeddingPredictor"
  title       = "UAT embedding prediction"
  stage       = "GA"
  permissions = ["aiplatform.endpoints.predict", "serviceusage.services.use"]

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_project_iam_member" "runtime_predictor" {
  project = local.project_id
  role    = google_project_iam_custom_role.uat_embedding_predictor.name
  member  = google_service_account.runtime.member
}

resource "google_project_iam_custom_role" "uat_deployer_project_lookup" {
  project     = local.project_id
  role_id     = "uatDeployerProjectLookup"
  title       = "UAT deployer project metadata reader"
  description = "Allows the UAT deployment CLI to resolve project metadata."
  stage       = "GA"

  permissions = [
    "resourcemanager.projects.get"
  ]

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_project_iam_member" "deployer_project_lookup" {
  project = local.project_id
  role    = google_project_iam_custom_role.uat_deployer_project_lookup.name
  member  = data.google_service_account.deployer.member
}

resource "google_artifact_registry_repository_iam_member" "deployer_writer" {
  project    = local.project_id
  location   = google_artifact_registry_repository.uat.location
  repository = google_artifact_registry_repository.uat.repository_id
  role       = "roles/artifactregistry.writer"
  member     = data.google_service_account.deployer.member
}

resource "google_service_account_iam_member" "deployer_runtime_user" {
  service_account_id = google_service_account.runtime.name
  role               = "roles/iam.serviceAccountUser"
  member             = data.google_service_account.deployer.member
}
