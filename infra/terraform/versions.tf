terraform {
  required_version = "= 1.10.5"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "= 6.47.0"
    }
  }

  # This bucket is created separately by an administrator. Do not init the
  # backend until its security settings and IAM have been reviewed.
  backend "gcs" {
    bucket = "agentic-job-harvester-v2-terraform-state-uat"
    prefix = "stage-2c/uat"
  }
}
