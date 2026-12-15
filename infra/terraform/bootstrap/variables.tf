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

variable "alert_emails" {
  description = "Email addresses that receive budget notifications."
  type        = list(string)

  validation {
    condition     = length(var.alert_emails) > 0
    error_message = "Provide at least one email address."
  }
}

variable "monthly_budget_usd" {
  description = "Monthly cost budget limit in USD (as a string)."
  type        = string
  default     = "1"
}

variable "github_repo" {
  description = "GitHub repository (owner/name) allowed to assume the deployer role."
  type        = string
  default     = "sentilaso1/TrustFlow"
}
