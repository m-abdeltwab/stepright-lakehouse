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