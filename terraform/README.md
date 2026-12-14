# Public bucket infrastructure

Terraform for the `preqldata` project's public data buckets: `trilogy_public_models`,
the jobs' `trilogy_job_data_us_east1`, and their usage logs.

| Resource | What it is |
|---|---|
| `google_storage_bucket.public_models` | The public bucket's own settings: location, CORS, soft delete, usage logging |
| `google_storage_bucket.job_data` | Files scheduled jobs read and no web page does, in us-east1 beside the jobs |
| `google_storage_bucket_iam_member.job_data_public_read` | Public read on it: the jobs fetch by plain HTTPS URL |
| `google_storage_bucket.public_models_usage_logs` | Hourly usage-log CSVs (object, bytes, client IP), deleted after 30 days |
| `google_storage_bucket_iam_member.usage_log_writer` | Lets Cloud Storage write those logs |
| `google_storage_bucket_iam_member.usage_log_reader` | Lets `var.usage_log_readers` read them: trilogy-cloud's platform-reporting tenant, for its daily usage report |

`trilogy_public_models`' IAM bindings (public read, CI writers, the platform's publish
grant) are not managed here, and nothing here reads or changes them.

## Which bucket a file goes in

- **A browser loads it:** `trilogy_public_models`, US multi-region.
- **Only scheduled jobs read it:** `trilogy_job_data_us_east1`. Reads from us-east1 carry no
  transfer charge there; reads from the multi-region bucket do.

Paths are the same in both, so moving a file changes only the bucket in its URL.

## Why the usage logs exist

Downloads from this bucket are billed as internet egress, and the billing export does
not name buckets or objects; these logs do.

```bash
gcloud storage ls gs://trilogy_public_models_usage_logs/
# trilogy_public_models_usage_YYYY_MM_DD_HH_00_00_<id>_v0
# trilogy_job_data_us_east1_usage_...
```

Each CSV row has `c_ip`, `cs_method`, `cs_object`, `sc_bytes` and `cs_user_agent`. To
query them, load them into BigQuery with the
[published schema](https://storage.googleapis.com/pub/cloud_storage_usage_schema_v0.json).

## Running it

State is in `gs://preqldata-tfstate` (versioned, created by hand, not managed here).

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

There is no CI apply. The provider pin matches trilogy-cloud's (`hashicorp/google`
5.45.2), and the lock file is committed.
