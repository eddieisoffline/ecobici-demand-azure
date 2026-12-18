# Stack 1 de 2: recursos de Azure (docs/infra.md). El stack 2 (../databricks) se aplica después,
# con los outputs de este.
terraform {
  required_version = ">= 1.9"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.12"
    }
    # El workspace serverless (computeMode = "Serverless") no está en azurerm_databricks_workspace.
    azapi = {
      source  = "Azure/azapi"
      version = "~> 2.13"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.9"
    }
  }
}

provider "azurerm" {
  subscription_id = var.subscription_id

  # Desde azurerm 5.0 no se registra ningún resource provider por defecto: solo los que usa
  # este stack.
  resource_providers_to_register = [
    "Microsoft.Consumption",
    "Microsoft.Databricks",
    "Microsoft.Insights",
    "Microsoft.ManagedIdentity",
    "Microsoft.OperationalInsights",
    "Microsoft.Storage",
    "Microsoft.Web",
  ]

  features {}
}

provider "azapi" {
  subscription_id = var.subscription_id
}
