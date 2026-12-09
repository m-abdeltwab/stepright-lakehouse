
data "azurerm_client_config" "current" {}

locals {
  name_prefix          = "${var.project_name}-${var.environment}"
  storage_account_name = "st${var.project_name}${var.storage_account_suffix}"

  common_tags = {
    project    = var.project_name
    env        = var.environment
    owner      = var.owner
    managed_by = "terraform"
  }
}


resource "azurerm_resource_group" "main" {
  name     = "rg-${local.name_prefix}"
  location = var.location
  tags     = local.common_tags
}

resource "azurerm_storage_account" "datalake" {
  name                     = local.storage_account_name
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = var.storage_replication
  account_kind             = "StorageV2"
  is_hns_enabled           = true
  min_tls_version          = "TLS1_2"
  tags                     = local.common_tags
}

resource "azurerm_storage_container" "containers" {
  for_each              = toset(var.storage_containers)
  name                  = each.value
  storage_account_id    = azurerm_storage_account.datalake.id
  container_access_type = "private"
}

resource "azurerm_databricks_access_connector" "uc" {
  name                = "ac-${local.name_prefix}-uc"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location

  identity {
    type = "SystemAssigned"
  }

  tags = local.common_tags
}

# Databricks Acess Connector -> Read/Write ADLS Gen2 files
resource "azurerm_role_assignment" "uc_adls_contributor" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.uc.identity[0].principal_id

}

# Your logged-in Azure Cli
resource "azurerm_role_assignment" "current_user_adls_contributor" {
  count                = var.grant_current_user_blob_contributor ? 1 : 0
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_databricks_workspace" "main" {
  name                        = "dbw-${local.name_prefix}"
  resource_group_name         = azurerm_resource_group.main.name
  location                    = azurerm_resource_group.main.location
  sku                         = var.databricks_sku
  managed_resource_group_name = "rg-${local.name_prefix}-databricks-managed"
  tags                        = local.common_tags

}