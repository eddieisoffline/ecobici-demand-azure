# Despliegue de la Function desde GitHub Actions con OIDC (.github/workflows/deploy.yml): una
# identidad administrada asignada por el usuario con una credencial federada que confía solo
# en la rama main del repositorio, y el rol Website Contributor sobre la Function, como pide
# "Deploy to Azure Functions by using GitHub Actions". Sin secretos.

resource "azurerm_user_assigned_identity" "github" {
  name                = "id-${var.prefix}-github"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.tags
}

resource "azurerm_federated_identity_credential" "github_main" {
  name                      = "github-main"
  user_assigned_identity_id = azurerm_user_assigned_identity.github.id
  audience                  = ["api://AzureADTokenExchange"]
  issuer                    = "https://token.actions.githubusercontent.com"
  # GitHub firma el token con el subject inmutable (con ids) en este repo; con el formato
  # anterior, azure/login falla con AADSTS700213 (despliegue del 2026-11-04, docs/despliegue.md).
  subject = "${var.github_subject_prefix}:ref:refs/heads/main"
}

resource "azurerm_role_assignment" "github_deploy" {
  scope                = azurerm_function_app_flex_consumption.main.id
  role_definition_name = "Website Contributor"
  principal_id         = azurerm_user_assigned_identity.github.principal_id
  principal_type       = "ServicePrincipal"
}
