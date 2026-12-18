variable "subscription_id" {
  description = "Suscripción donde se crean los recursos."
  type        = string
}

variable "location" {
  description = "Región. Canada Central: la permite la política de la suscripción de Azure for Students y tiene Databricks serverless y Flex Consumption (verificado el 2026-11-03, docs/infra.md)."
  type        = string
  default     = "canadacentral"
}

variable "prefix" {
  description = "Prefijo de los nombres de los recursos."
  type        = string
  default     = "ecobici"

  validation {
    condition     = can(regex("^[a-z0-9]{3,8}$", var.prefix))
    error_message = "Solo minúsculas y dígitos, de 3 a 8: va dentro de nombres de cuentas de almacenamiento."
  }
}

variable "enable_cost_budget" {
  description = "Presupuesto de Cost Management (con alert_emails y budget_start_date). En el despliegue está encendido: la suscripción está en una cuenta Microsoft Customer Agreement, donde Cost Management funciona (docs/costos.md)."
  type        = bool
  default     = false
}

variable "alert_emails" {
  description = "Correos de las alertas del presupuesto de Cost Management. Van en terraform.tfvars, que no se versiona."
  type        = list(string)
  default     = []

  validation {
    condition     = !var.enable_cost_budget || length(var.alert_emails) > 0
    error_message = "Con enable_cost_budget hace falta al menos un correo."
  }
}

variable "budget_amount" {
  description = "Presupuesto mensual del grupo de recursos, en la moneda de facturación (meta: 5 USD al mes)."
  type        = number
  default     = 5
}

variable "budget_start_date" {
  description = "Con enable_cost_budget: primer día del mes en que empieza el presupuesto, p. ej. 2026-12-01T00:00:00Z (debe ser el mes en curso al aplicar)."
  type        = string
  default     = null

  validation {
    condition     = var.budget_start_date == null ? !var.enable_cost_budget : can(regex("^\\d{4}-\\d{2}-01T00:00:00Z$", var.budget_start_date))
    error_message = "Con enable_cost_budget debe ser el día 1 de un mes: AAAA-MM-01T00:00:00Z."
  }
}

variable "gbfs_schedule" {
  description = "NCRONTAB (UTC) del recolector GBFS: cada 5 min el primer mes (arranque), cada 15 min después."
  type        = string
  default     = "0 */5 * * * *"
}

variable "trips_schedule" {
  description = "NCRONTAB (UTC) de la descarga de viajes: lunes 06:00 UTC, antes del job de Databricks."
  type        = string
  default     = "0 0 6 * * 1"
}

variable "risk_live_schedule" {
  description = "NCRONTAB (UTC) de la lista de rebalanceo en vivo: 45 s después de cada cuarto de hora."
  type        = string
  default     = "45 */15 * * * *"
}

variable "function_max_instances" {
  description = "Máximo de instancias de la Function (dos temporizadores: con 1 basta)."
  type        = number
  default     = 1
}

variable "log_daily_quota_gb" {
  description = "Tope diario de ingesta de Log Analytics, en GB."
  type        = number
  default     = 0.1
}

variable "appinsights_daily_cap_gb" {
  description = "Tope diario de datos de Application Insights, en GB."
  type        = number
  default     = 0.1
}

variable "github_subject_prefix" {
  description = "Prefijo del subject OIDC del repositorio que despliega la Function. Los repos creados después del 2026-07-15 usan el formato inmutable, con ids (dueño@id/repo@id): se lee con gh api repos/<dueño>/<repo>/actions/oidc/customization/sub (sub_claim_prefix)."
  type        = string

  validation {
    condition     = startswith(var.github_subject_prefix, "repo:")
    error_message = "Debe empezar con repo:, como el sub_claim_prefix de GitHub."
  }
}
