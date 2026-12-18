variable "workspace_url" {
  description = "Output databricks_workspace_url del stack azure."
  type        = string
}

variable "workspace_id" {
  description = "Output databricks_workspace_id del stack azure."
  type        = string
}

variable "access_connector_id" {
  description = "Output databricks_access_connector_id del stack azure."
  type        = string
}

variable "lake_account_name" {
  description = "Output lake_account_name del stack azure."
  type        = string
}

variable "wheel_path" {
  description = "Wheel del proyecto en local (pip wheel . --no-deps -w dist), con ecobici y spark_jobs."
  type        = string
}

variable "alert_emails" {
  description = "Correos que reciben el aviso si el job falla y los del presupuesto. Van en terraform.tfvars."
  type        = list(string)
}

variable "databricks_account_id" {
  description = "Id de la cuenta de Databricks (consola de cuenta). Vacío: no se crea el presupuesto."
  type        = string
  default     = ""
}

variable "budget_thresholds_usd" {
  description = "Avisos mensuales del presupuesto de Databricks, en USD a precio de lista (hasta 4). 1 es el objetivo de docs/costos.md y 4 el máximo dentro de 5 USD al mes."
  type        = list(number)
  default     = [1, 2, 4]

  validation {
    condition     = length(var.budget_thresholds_usd) >= 1 && length(var.budget_thresholds_usd) <= 4 && length(distinct(var.budget_thresholds_usd)) == length(var.budget_thresholds_usd)
    error_message = "De 1 a 4 umbrales distintos."
  }
}

variable "job_schedule" {
  description = "Cron de Quartz del job semanal. Por defecto, lunes 07:00, después de la descarga de viajes."
  type        = string
  default     = "0 0 7 ? * MON"
}

variable "job_timezone" {
  description = "Zona del horario del job."
  type        = string
  default     = "America/Mexico_City"
}

variable "job_paused" {
  description = "Deja el horario en pausa (p. ej. hasta terminar el backfill)."
  type        = bool
  default     = true
}

variable "job_timeout_seconds" {
  description = "Tope de duración de cada corrida del job."
  type        = number
  default     = 7200
}

variable "performance_target" {
  description = "Modo de los jobs serverless: STANDARD (menos DBU, arranque de 4 a 6 min) o PERFORMANCE_OPTIMIZED."
  type        = string
  default     = "STANDARD"

  validation {
    condition     = contains(["STANDARD", "PERFORMANCE_OPTIMIZED"], var.performance_target)
    error_message = "STANDARD o PERFORMANCE_OPTIMIZED."
  }
}
