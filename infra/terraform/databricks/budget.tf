# Presupuesto de la cuenta de Databricks: aviso aparte del gasto grande (docs/costos.md), con
# correos al pasar cada umbral del mes, en USD a precio de lista y con hasta 24 h de retraso. No
# detiene nada. Hace falta ser admin de la cuenta; se crea solo con databricks_account_id. Hoy
# no hay admin de la cuenta (docs/infra.md), así que no se crea.
resource "databricks_budget" "monthly" {
  count    = var.databricks_account_id == "" ? 0 : 1
  provider = databricks.account

  display_name = "ecobici-mensual"

  dynamic "alert_configurations" {
    for_each = var.budget_thresholds_usd
    content {
      time_period        = "MONTH"
      trigger_type       = "CUMULATIVE_SPENDING_EXCEEDED"
      quantity_type      = "LIST_PRICE_DOLLARS_USD"
      quantity_threshold = tostring(alert_configurations.value)

      dynamic "action_configurations" {
        for_each = var.alert_emails
        content {
          action_type = "EMAIL_NOTIFICATION"
          target      = action_configurations.value
        }
      }
    }
  }
}
