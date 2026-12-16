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

variable "enable_redshift" {
  description = "Create the Redshift Serverless namespace/workgroup. Off by default; enable only for a real load and destroy right after."
  type        = bool
  default     = false
}

variable "redshift_database" {
  description = "Initial database name in the Redshift Serverless namespace."
  type        = string
  default     = "trustflow"
}

variable "redshift_base_rpu" {
  description = "Baseline Redshift Serverless capacity in RPUs."
  type        = number
  default     = 8

  validation {
    condition     = var.redshift_base_rpu >= 4
    error_message = "redshift_base_rpu must be at least 4."
  }
}

variable "redshift_max_rpu" {
  description = "Upper bound on autoscaled RPUs; caps the cost of a single heavy query."
  type        = number
  default     = 8

  validation {
    condition     = var.redshift_max_rpu >= 4
    error_message = "redshift_max_rpu must be at least 4."
  }
}

variable "redshift_daily_rpu_hours_limit" {
  description = "Daily RPU-hours budget; compute is deactivated when it is exceeded."
  type        = number
  default     = 4

  validation {
    condition     = var.redshift_daily_rpu_hours_limit >= 1
    error_message = "redshift_daily_rpu_hours_limit must be at least 1."
  }
}

variable "redshift_publicly_accessible" {
  description = "Expose the Redshift Serverless endpoint publicly so dbt can connect on port 5439. Requires redshift_allowed_cidrs."
  type        = bool
  default     = false
}

variable "redshift_allowed_cidrs" {
  description = "CIDR blocks allowed to reach the Redshift endpoint on tcp/5439 when redshift_publicly_accessible is true."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for cidr in var.redshift_allowed_cidrs : !contains(["0.0.0.0/0", "::/0"], trimspace(cidr))])
    error_message = "redshift_allowed_cidrs must not contain 0.0.0.0/0 or ::/0; list specific client CIDRs instead."
  }

  validation {
    condition     = alltrue([for cidr in var.redshift_allowed_cidrs : can(cidrhost(cidr, 0))])
    error_message = "Every entry in redshift_allowed_cidrs must be a valid CIDR block."
  }
}

variable "alert_emails" {
  description = "Email addresses subscribed to the alerts SNS topic (each must confirm the subscription)."
  type        = list(string)
}

variable "accept_rate_threshold" {
  description = "Alarm when a run's accepted-row ratio drops below this value (0..1)."
  type        = number
  default     = 0.95

  validation {
    condition     = var.accept_rate_threshold >= 0 && var.accept_rate_threshold <= 1
    error_message = "accept_rate_threshold must be between 0 and 1."
  }
}

variable "glue_duration_alarm_seconds" {
  description = "Alarm when a validation run takes longer than this many seconds."
  type        = number
  default     = 600
}
