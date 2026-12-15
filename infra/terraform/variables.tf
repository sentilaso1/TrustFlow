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
