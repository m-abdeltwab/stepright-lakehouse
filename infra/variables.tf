variable "project_name" {
  description = "short lowercase alphanumeriv project name"
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{2,11}$", var.project_name))
    error_message = "project_name must be 3-12 lowercase letters/numbers starting with a letter."
  }

}

variable "environment" {
  description = "deployment environment: dev, uat, or prod."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "uat", "prod"], var.environment)
    error_message = "environment must be one of: dev, uat, prod"
  }
}

variable "location" {
  description = "Azure Region slug where All resources live"
  type        = string
  default     = "westeurope"
}

variable "owner" {
  description = "Owner name or team email attached as a FinOps cost tag."
  type        = string
}

variable "storage_account_suffix" {
  description = "3-6 lowercase alphanumeric chars for global ADLS Gen2 uniqueness (e.g. '482)"
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{3,6}$", var.storage_account_suffix))
    error_message = "storage_account_suffic must be 3-6 lowercase letters or digits."
  }
}

variable "storage_replication" {
  description = "LRS (cheapest - dev/learning), ZRS (prod), or GRS.GZRS (cross-region DR)."
  type        = string
  default     = "LRS"

  validation {
    condition     = contains(["LRS", "ZRS", "GRS", "GZRS"], var.storage_replication)
    error_message = "storage_replication must be one of: LRS, ZRS, GRS, GZRS."
  }

}

variable "storage_containers" {
  description = "ADLS Gen2 containers to create inside the Data Lake."
  type        = list(string)
  default     = ["unity-catalog-root", "landing", "staging"]

}

variable "grant_current_user_blob_contributor" {
  description = "Also grant your logged-in CLI user `storage Blobl Data Contributor` to avoid 403 uploads."
  type        = bool
  default     = true
}

variable "databricks_sku" {
  description = "Azure Databricks pricing tier. Must be 'premium' for unity Catalog & PII masking."
  type        = string
  default     = "premium"

  validation {
    condition     = contains(["standard", "premium", "trial"], var.databricks_sku)
    error_message = "databricks_sku must be one of: standard, premium, trial."
  }

}
