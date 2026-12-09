variable "project_id" {
  description = "The project that holds the public data buckets."
  type        = string
  default     = "preqldata"
}

variable "usage_log_retention_days" {
  description = "Days a usage log object is kept. The logs carry client IP addresses."
  type        = number
  default     = 30
}

variable "usage_log_readers" {
  description = "Principals that may read the usage logs."
  type        = list(string)
  default = [
    "serviceAccount:t-ebe013c5601e-prod@trilogy-data-prod.iam.gserviceaccount.com",
  ]
}
