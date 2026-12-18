# Workspace serverless de Azure Databricks (decisión del 2026-11-02, docs/infra.md): sin red
# propia ni NAT gateway. Databricks anunció que va a deprecar los workspaces clásicos con red
# administrada y que el SCC será obligatorio; con SCC y red administrada se crea un NAT gateway
# que se cobra por hora.
#
# azurerm_databricks_workspace no tiene computeMode: va con azapi y la API 2026-01-01, donde
# computeMode es "Serverless" o "Hybrid", se fija al crear y no admite managedResourceGroupId.
resource "azapi_resource" "databricks" {
  type      = "Microsoft.Databricks/workspaces@2026-01-01"
  name      = "dbw-${var.prefix}"
  parent_id = azurerm_resource_group.main.id
  location  = azurerm_resource_group.main.location

  body = {
    sku = {
      name = "premium"
    }
    properties = {
      computeMode = "Serverless"
    }
  }

  response_export_values = ["properties.workspaceUrl", "properties.workspaceId"]
  tags                   = local.tags
}

# Identidad con la que Unity Catalog lee y escribe el lake (storage credential del stack 2).
resource "azurerm_databricks_access_connector" "main" {
  name                = "dbac-${var.prefix}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location

  identity {
    type = "SystemAssigned"
  }

  tags = local.tags
}

resource "azurerm_role_assignment" "databricks_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.main.identity[0].principal_id
  principal_type       = "ServicePrincipal"
}
