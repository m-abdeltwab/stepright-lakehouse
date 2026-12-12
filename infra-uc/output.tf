output "storage_credential_name" {
  description = "Created Unity Catalog Storage Credential name."
  value       = databricks_storage_credential.adls.name
}

output "external_locations" {
  description = "Map of container name -> Unity Catalog External Location name and URL."
  value = {
    for k, loc in databricks_external_location.containers :
    k => {
      name = loc.name
      url  = loc.url
    }
  }
}

output "catalog_name" {
  description = "Created Unity Catalog name."
  value       = databricks_catalog.env.name
}

output "schema_names" {
  description = "Created Lakehouse schema names."
  value       = keys(databricks_schema.layers)
}

output "volume_paths" {
  description = "Ready-to-use /Volumes/... paths."
  value = {
    raw     = "/Volumes/${databricks_catalog.env.name}/${databricks_schema.layers["landing"].name}/${databricks_volume.raw.name}"
    staging = "/Volumes/${databricks_catalog.env.name}/${databricks_schema.layers["landing"].name}/${databricks_volume.staging.name}"
  }
}