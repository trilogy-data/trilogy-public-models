# The public bucket the models, studio and the tree explorer read from
# (https://storage.googleapis.com/trilogy_public_models/...). Its downloads are
# billed as internet egress, so every request is logged to the usage-log bucket
# below: hourly CSVs naming the object, the bytes sent and the client.
#
# Only the bucket's own settings live here. Its IAM bindings (public read,
# CI writers, the platform's publish grant) are managed where they are
# granted and are not read or changed by this configuration.
resource "google_storage_bucket" "public_models" {
  name          = "trilogy_public_models"
  location      = "US"
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "inherited"

  # The bucket has a hierarchical namespace. That is fixed at creation, and
  # provider 5.45.2 has no field for it, so it is not declared here.

  soft_delete_policy {
    retention_duration_seconds = 604800
  }

  # Browsers and DuckDB-WASM range-read the parquet files cross-origin.
  cors {
    origin = ["*"]
    method = ["GET", "HEAD", "OPTIONS"]
    response_header = [
      "Range",
      "Content-Type",
      "Content-Length",
      "Content-Range",
      "Content-Encoding",
      "Accept-Ranges",
      "ETag",
      "Last-Modified",
    ]
    max_age_seconds = 3600
  }

  logging {
    log_bucket        = google_storage_bucket.public_models_usage_logs.name
    log_object_prefix = "trilogy_public_models"
  }

  lifecycle {
    prevent_destroy = true
  }
}

# Files the scheduled jobs read and no web page does. The jobs run in us-east1,
# and reads from a bucket in the same region carry no transfer charge, where
# reads from the US multi-region bucket above do. Anything a browser loads
# stays in the multi-region bucket. Object paths match the ones above, so a
# file's URL differs only in the bucket name.
#
# Public read: the jobs fetch these files by plain HTTPS URL.
resource "google_storage_bucket" "job_data" {
  name          = "trilogy_job_data_us_east1"
  location      = "US-EAST1"
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "inherited"

  soft_delete_policy {
    retention_duration_seconds = 604800
  }

  logging {
    log_bucket        = google_storage_bucket.public_models_usage_logs.name
    log_object_prefix = "trilogy_job_data_us_east1"
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_storage_bucket_iam_member" "job_data_public_read" {
  bucket = google_storage_bucket.job_data.name
  role   = "roles/storage.objectViewer"
  member = "allUsers"
}

resource "google_storage_bucket" "public_models_usage_logs" {
  name          = "trilogy_public_models_usage_logs"
  location      = "US"
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  lifecycle_rule {
    condition {
      age = var.usage_log_retention_days
    }
    action {
      type = "Delete"
    }
  }
}

# The identity Cloud Storage writes usage logs as.
resource "google_storage_bucket_iam_member" "usage_log_writer" {
  bucket = google_storage_bucket.public_models_usage_logs.name
  role   = "roles/storage.objectCreator"
  member = "group:cloud-storage-analytics@google.com"
}

# The platform-reporting tenant (trilogy-cloud's prod reporting org) reads the
# logs through a BigQuery external table for its daily usage report.
resource "google_storage_bucket_iam_member" "usage_log_reader" {
  for_each = toset(var.usage_log_readers)

  bucket = google_storage_bucket.public_models_usage_logs.name
  role   = "roles/storage.objectViewer"
  member = each.value
}
