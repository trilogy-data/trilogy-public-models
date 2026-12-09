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
