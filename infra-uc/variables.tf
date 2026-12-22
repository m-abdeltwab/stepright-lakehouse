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


variable "databricks_workspace_url" {
  description = "HTTPS URL of your Azure Databricks workspace (from Layer 1 `terraform ouput`)."
  type        = string

  validation {
    condition     = startswith(var.databricks_workspace_url, "https://")
    error_message = "databricks_workspace_url must start with 'https://'."
  }
}


variable "databricks_workspace_resource_id" {
  description = "Azure Resource ID of your Databricks workspace(from Layer 1 `terraform ouput`) "
  type        = string

  validation {
    condition     = can(regex("(?i)^/subscriptions/.+/providers/Microsoft\\.Databricks/workspaces/.+$", var.databricks_workspace_resource_id))
    error_message = "databricks_workspace_resource_id must be a valid Azure Databricks Workspace Resource ID."
  }
}
variable "storage_account_name" {
  description = "ADLS Gen2 Storage Account name (from Layer 1 `terraform output`)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{3,24}$", var.storage_account_name))
    error_message = "storage_account_name must be 3-24 lowercase letters or digits."
  }
}

variable "access_connector_id" {
  description = "Azure Resource ID of the Access Connector (from Layer 1 `terraform output`)."
  type        = string

  validation {
    condition     = can(regex("(?i)^/subscriptions/.+/providers/Microsoft\\.Databricks/accessConnectors/.+$", var.access_connector_id))
    error_message = "access_connector_id must be a valid Azure Databricks Access Connector Resource ID."
  }
}

variable "storage_containers" {
  description = "ADLS Gen2 containers to create inside the Data Lake."
  type        = list(string)
  default     = ["unity-catalog-root", "landing", "staging"]

}


variable "force_destroy" {
  description = "Allow `terraform destroy` to delete non-empty UC objects. true in dev sandboes, FALSE in prod!"
  type        = bool
  default     = false

}

variable "catalog_name" {
  description = "Unity Catalog name to create (typically matches environemnt: 'dev', 'uat', 'prod')."
  type        = string
  default     = "dev"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{1,30}$", var.catalog_name))
    error_message = "catalog_name must be 2-31 lowercase letters, numbers, or underscores starting with a letter."
  }
}

variable "schemas" {
  description = "Map of Medallion schema names -> descriptions inside the catalog"
  type        = map(string)
  default = {
    "landing"    = "Raw incoming cloud files (External Volumes ONLY — zero Delta tables!)"
    "bronze"     = "Raw ingested soruce tables and structural quarantine tables"
    "silver"     = "Cleaned, conformed, SCD1/SCD2 and PII-masked tables"
    "gold"       = "Business-ready analytical marts and Materialized Views"
    "monitoring" = "Data quality metrics, orphan checks and pipeline observability"




  }
}