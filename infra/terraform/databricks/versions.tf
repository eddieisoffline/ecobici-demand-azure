# Stack 2 de 2: Unity Catalog y el job semanal dentro del workspace (docs/infra.md). Se aplica
# después de ../azure, con sus outputs, y se autentica con la sesión de Azure CLI (az login).
terraform {
  required_version = ">= 1.9"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.141"
    }
  }
}

provider "databricks" {
  host                        = var.workspace_url
  azure_workspace_resource_id = var.workspace_id
  auth_type                   = "azure-cli"
}

# Nivel de cuenta, solo para el presupuesto (budget.tf). El account_id se ve en la consola de
# cuenta después de crear el workspace.
provider "databricks" {
  alias      = "account"
  host       = "https://accounts.azuredatabricks.net"
  account_id = var.databricks_account_id == "" ? null : var.databricks_account_id
  auth_type  = "azure-cli"
}
