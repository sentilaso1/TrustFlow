variable "region" {
  description = "AWS region for all resources."
  type        = string
  default     = "us-east-1"
}

variable "project" {
  description = "Short project name used as a prefix for resource names."
  type        = string
  default     = "trustflow"
}

variable "aws_profile" {
  description = "Optional named AWS CLI profile used by the provider."
  type        = string
  default     = null
}

variable "landing_retention_days" {
  description = "Days before objects under landing/ expire."
  type        = number
  default     = 14
}

variable "athena_scan_cutoff_bytes" {
  description = "Per-query data scanned limit for the Athena workgroup (default 1 GiB)."
  type        = number
  default     = 1073741824
}

variable "landing_max_object_bytes" {
  description = "Largest landing/ object (bytes) the landing-check Lambda will inspect (default 2 GiB)."
  type        = number
  default     = 2147483648
}

variable "glue_workers" {
  description = "Number of G.1X workers for the Glue validation job (minimum 2)."
  type        = number
  default     = 2
}

variable "glue_timeout_minutes" {
  description = "Glue validation job timeout in minutes."
  type        = number
  default     = 15
}

variable "glue_artifacts_dir" {
  description = "Directory holding glue_entry.py and trustflow_lib.zip built by scripts/build_glue_artifacts.py. Null means <repo>/dist/glue."
  type        = string
  default     = null
}
