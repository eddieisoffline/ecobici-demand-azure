# Telemetría de la Function con topes diarios. El muestreo está en functions/host.json.

resource "azurerm_log_analytics_workspace" "main" {
  name                = "log-${var.prefix}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "PerGB2018"
  retention_in_days   = 30
  daily_quota_gb      = var.log_daily_quota_gb
  tags                = local.tags
}

resource "azurerm_application_insights" "main" {
  name                 = "appi-${var.prefix}"
  resource_group_name  = azurerm_resource_group.main.name
  location             = azurerm_resource_group.main.location
  application_type     = "other"
  workspace_id         = azurerm_log_analytics_workspace.main.id
  retention_in_days    = 30
  daily_data_cap_in_gb = var.appinsights_daily_cap_gb
  tags                 = local.tags
}
