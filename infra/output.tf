output "resource_group_name" {
  description = "Name of the created Azure Resource Group"
  value       = azurerm_resource_group.main.name
}

output "location" {
  description = "Azure Region hosting all resources."
  value       = azurerm_resource_group.main.location
}

output "storage_account_name" {
  description = "Globally unique ADLS Gen2 Storage name."
  value       = azurerm_storage_account.datalake.name
}

output "adls_abfss_urls" {
  description = "Ready-to-paste abfss://URLs for unity Catalog External Locations."
  value = {
    for container in var.storage_containers :
    container => "abfss://${container}@${azurerm_storage_account.datalake.name}.dfs.core.windows.net/"

  }
}

output "access_connector_id" {
  description = "Azure Resource ID of the Access Connector - paste into UC storage Credential."
  value       = azurerm_databricks_access_connector.uc.id

}

output "access_connector_principal_id" {
  description = "Entra ID Principal ID of the Acess Connector's Managed Identity."
  value       = azurerm_databricks_access_connector.uc.identity[0].principal_id

}

output "databricks_workspace_url" {
  description = "Direct HTTPS URL to open your new Azure Databricks workspace"
  value       = "https://${azurerm_databricks_workspace.main.workspace_url}"
}

output "databricks_workspace_resource_id" {
  description = "Azure Resource ID of the Databricks Workspace — needed by Stage 6 (infra-uc) Databricks Terraform provider."
  value       = azurerm_databricks_workspace.main.id
}
