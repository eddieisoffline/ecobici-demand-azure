locals {
  tags = {
    project = "ecobici-demand-azure"
    managed = "terraform"
  }
  # Nombres de cuentas de almacenamiento y de la Function: únicos en todo Azure.
  suffix = random_string.suffix.result
}

resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

resource "azurerm_resource_group" "main" {
  name     = "rg-${var.prefix}"
  location = var.location
  tags     = local.tags
}

# --- almacenamiento -----------------------------------------------------------------------

# El lake (bronze, silver y gold) en ADLS Gen2: el contenedor "lake" es el que usa
# ecobici.config (ECOBICI_ADLS_FILESYSTEM). Solo acceso por identidad, sin claves.
resource "azurerm_storage_account" "lake" {
  name                            = "st${var.prefix}lake${local.suffix}"
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_container" "lake" {
  name                  = "lake"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# Tablas chicas en Parquet para Power BI (docs/powerbi.md). Aparte del lake: el conector de
# ADLS Gen2 de Power BI Desktop solo acepta la ruta de un contenedor y listaría todo bronze.
# Los roles sobre la cuenta (access connector y quien aplica) ya cubren este contenedor.
resource "azurerm_storage_container" "powerbi" {
  name                  = "powerbi"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# Quien aplica Terraform (con az login) sube el bronze local y revisa el lake: Owner no
# da acceso a los datos, y la cuenta no tiene claves (docs/despliegue.md).
data "azurerm_client_config" "current" {}

resource "azurerm_role_assignment" "operator_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}

# Almacenamiento propio de la Function (host y paquete de despliegue), separado del lake como
# recomienda la guía de almacenamiento de Functions. Sin HNS: el host usa Blob, Queue y Table.
resource "azurerm_storage_account" "func" {
  name                            = "st${var.prefix}func${local.suffix}"
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  min_tls_version                 = "TLS1_2"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_container" "deploy" {
  name                  = "deploy"
  storage_account_id    = azurerm_storage_account.func.id
  container_access_type = "private"
}
