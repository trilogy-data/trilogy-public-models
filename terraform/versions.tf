terraform {
  required_version = ">= 1.5"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "5.45.2"
    }
  }

  # Versioned, created by hand (see README.md), not managed here.
  backend "gcs" {
    bucket = "preqldata-tfstate"
    prefix = "public-buckets"
  }
}

provider "google" {
  project = var.project_id
}
