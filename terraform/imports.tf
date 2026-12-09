# All three existed before this configuration; these adopt them into state.
import {
  to = google_storage_bucket.public_models
  id = "trilogy_public_models"
}

import {
  to = google_storage_bucket.public_models_usage_logs
  id = "trilogy_public_models_usage_logs"
}

import {
  to = google_storage_bucket_iam_member.usage_log_writer
  id = "b/trilogy_public_models_usage_logs roles/storage.objectCreator group:cloud-storage-analytics@google.com"
}
