# Storage Credential Warapping your Aure Access Connector's Managed Identity
resource "databricks_storage_credential" "adls" {
  name          = "sc_${var.project_name}${var.environment}_adls"
  force_destroy = var.force_destroy

  azure_managed_identity {
    access_connector_id = var.access_connector_id
  }

  comment = "PAsswordless Azure Managed Identity credential for ${var.project_name} (${var.environment}) - managed by Terraform"

}


# External Location mapping each ADLS Gen2 container to the Storage Credential
resource "databricks_external_location" "containers" {
  for_each = toset(var.storage_containers)

  name            = "ext-${var.project_name}_${var.environment}_${replace(each.value, "-", "_")}"
  url             = "abfss://${each.value}@${var.storage_account_name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.adls.name
  force_destroy   = var.force_destroy
  comment         = "ADLS Gen2 container '${each.value}' for ${var.project_name} (${var.environment}) - managed by Terraform"

}

# Environment Catalog backed by the dedicated `unity-catalog-root` External Location
resource "databricks_catalog" "env" {
  name          = var.catalog_name
  storage_root  = "${trimsuffix(databricks_external_location.containers["unity-catalog-root"].url, "/")}/${var.catalog_name}"
  force_destroy = var.force_destroy
  comment       = "${var.project_name} (${var.environment}) Lakehouse catalog - managed By Terraform"
}

# Medallion + Monitoring Schemas inside the Catalog
resource "databricks_schema" "layers" {
  for_each      = var.schemas
  catalog_name  = databricks_catalog.env.name
  name          = each.key
  comment       = each.value
  force_destroy = var.force_destroy
}

# 2 External Volumes under `<catalog>.landing` (raw files isolated from `bronze` Delta tables!)
resource "databricks_volume" "raw" {
  name             = "raw"
  catalog_name     = databricks_catalog.env.name
  schema_name      = databricks_schema.layers["landing"].name
  volume_type      = "EXTERNAL"
  storage_location = "${trimsuffix(databricks_external_location.containers["landing"].url, "/")}/${var.catalog_name}"
  comment          = "Raw incoming source files watched by Auto Loader"
}


resource "databricks_volume" "staging" {
  name             = "staging"
  catalog_name     = databricks_catalog.env.name
  schema_name      = databricks_schema.layers["landing"].name
  volume_type      = "EXTERNAL"
  storage_location = "${trimsuffix(databricks_external_location.containers["staging"].url, "/")}/${var.catalog_name}"
  comment          = "Temporary batch staging dock before copying into raw"
}


