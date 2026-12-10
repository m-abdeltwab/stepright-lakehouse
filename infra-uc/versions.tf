terraform {
  required_version = ">= 1.6.0"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.70"
    }
  }
}

provider "databricks" {
  host                        = var.databricks_workspace_url
  azure_workspace_resource_id = var.databricks_workspace_resource_id
  auth_type                   = "azure-cli"
}