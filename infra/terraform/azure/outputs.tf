# Lo que necesitan el stack 2 (../databricks) y el workflow de despliegue (docs/infra.md).

output "resource_group_name" {
  value = azurerm_resource_group.main.name
}

output "lake_account_name" {
  value = azurerm_storage_account.lake.name
}

output "lake_uri" {
  description = "Raíz del lake para los jobs (--lake)."
  value       = "abfss://${azurerm_storage_container.lake.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net"
}

output "powerbi_uri" {
  description = "Destino de la exportación para Power BI (--export)."
  value       = "abfss://${azurerm_storage_container.powerbi.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net"
}

output "function_app_name" {
  value = azurerm_function_app_flex_consumption.main.name
}

output "databricks_workspace_id" {
  value = azapi_resource.databricks.id
}

output "databricks_workspace_url" {
  value = "https://${azapi_resource.databricks.output.properties.workspaceUrl}"
}

output "databricks_access_connector_id" {
  value = azurerm_databricks_access_connector.main.id
}

output "tenant_id" {
  description = "Va en el secret AZURE_TENANT_ID del repositorio."
  value       = data.azurerm_client_config.current.tenant_id
}

output "subscription_id" {
  description = "Va en el secret AZURE_SUBSCRIPTION_ID del repositorio."
  value       = data.azurerm_client_config.current.subscription_id
}

output "github_deploy_client_id" {
  description = "Va en el secret AZURE_CLIENT_ID del repositorio."
  value       = azurerm_user_assigned_identity.github.client_id
}
