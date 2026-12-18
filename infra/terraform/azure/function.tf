# Azure Function en Flex Consumption: el recolector GBFS y la descarga semanal de viajes
# (functions/function_app.py). Todo por identidad administrada, sin cadenas de conexión.

resource "azurerm_user_assigned_identity" "func" {
  name                = "id-${var.prefix}-func"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.tags
}

# Host de Functions por identidad ("manage-connections"): Storage Blob Data Owner es el mínimo
# para AzureWebJobsStorage, y Storage Table Data Contributor guarda los eventos de diagnóstico.
# Blob Data Owner también cubre el contenedor del paquete de despliegue.
resource "azurerm_role_assignment" "func_host_blob" {
  scope                = azurerm_storage_account.func.id
  role_definition_name = "Storage Blob Data Owner"
  principal_id         = azurerm_user_assigned_identity.func.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "func_host_table" {
  scope                = azurerm_storage_account.func.id
  role_definition_name = "Storage Table Data Contributor"
  principal_id         = azurerm_user_assigned_identity.func.principal_id
  principal_type       = "ServicePrincipal"
}

# Escribe bronze en el lake: solo el contenedor "lake".
resource "azurerm_role_assignment" "func_lake" {
  scope                = azurerm_storage_container.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.func.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_service_plan" "flex" {
  name                = "asp-${var.prefix}-flex"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  os_type             = "Linux"
  sku_name            = "FC1"
  tags                = local.tags
}

resource "azurerm_function_app_flex_consumption" "main" {
  name                = "func-${var.prefix}-${local.suffix}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  service_plan_id     = azurerm_service_plan.flex.id

  storage_container_type            = "blobContainer"
  storage_container_endpoint        = "${azurerm_storage_account.func.primary_blob_endpoint}${azurerm_storage_container.deploy.name}"
  storage_authentication_type       = "UserAssignedIdentity"
  storage_user_assigned_identity_id = azurerm_user_assigned_identity.func.id

  runtime_name           = "python"
  runtime_version        = "3.13"
  instance_memory_in_mb  = 2048 # la descarga de un CSV de viajes cabe entera en memoria (hasta 148 MB)
  maximum_instance_count = var.function_max_instances

  https_only = true
  # Se despliega con OIDC (deploy.yml): sin credenciales básicas de publicación.
  webdeploy_publish_basic_authentication_enabled = false

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.func.id]
  }

  app_settings = {
    # azurerm siempre inyecta AzureWebJobsStorage como cadena de conexión (con la clave vacía si
    # la cuenta no tiene claves), y el host la usa antes que los ajustes __*: el almacenamiento
    # del host queda Unhealthy y los temporizadores no corren (despliegue del 2026-11-04). Un
    # valor vacío del usuario la reemplaza. Costo: el plan siempre muestra este ajuste como
    # cambio, porque el provider lo quita al leer (hashicorp/terraform-provider-azurerm#33211).
    AzureWebJobsStorage              = ""
    AzureWebJobsStorage__accountName = azurerm_storage_account.func.name
    AzureWebJobsStorage__credential  = "managedidentity"
    AzureWebJobsStorage__clientId    = azurerm_user_assigned_identity.func.client_id
    # DefaultAzureCredential (ecobici.storage.AdlsStorage) usa esta identidad.
    AZURE_CLIENT_ID         = azurerm_user_assigned_identity.func.client_id
    ECOBICI_BACKEND         = "adls"
    ECOBICI_ADLS_ACCOUNT    = azurerm_storage_account.lake.name
    ECOBICI_ADLS_FILESYSTEM = azurerm_storage_container.lake.name
    ECOBICI_GBFS_SCHEDULE   = var.gbfs_schedule
    ECOBICI_TRIPS_SCHEDULE  = var.trips_schedule
    ECOBICI_RISK_SCHEDULE   = var.risk_live_schedule
  }

  site_config {
    application_insights_connection_string = azurerm_application_insights.main.connection_string
  }

  tags = local.tags

  depends_on = [
    azurerm_role_assignment.func_host_blob,
    azurerm_role_assignment.func_host_table,
  ]
}
