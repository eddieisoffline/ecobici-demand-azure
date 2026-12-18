# Presupuesto mensual del grupo de recursos con alertas, con enable_cost_budget. Se
# creó el 2026-11-03: la suscripción de Azure for Students está en una cuenta Microsoft Customer
# Agreement individual, donde Cost Management sí funciona (docs/costos.md).
# En Azure las alertas no apagan nada: el apagado es scripts/apagar_todo.ps1.

locals {
  budget_alerts = [
    { threshold = 50, type = "Actual" },
    { threshold = 80, type = "Actual" },
    { threshold = 100, type = "Actual" },
    { threshold = 100, type = "Forecasted" },
  ]
}

resource "azurerm_consumption_budget_resource_group" "monthly" {
  count = var.enable_cost_budget ? 1 : 0

  name              = "budget-${var.prefix}-mensual"
  resource_group_id = azurerm_resource_group.main.id
  amount            = var.budget_amount
  time_grain        = "Monthly"

  time_period {
    start_date = var.budget_start_date
  }

  dynamic "notification" {
    for_each = local.budget_alerts
    content {
      enabled        = true
      threshold      = notification.value.threshold
      threshold_type = notification.value.type
      operator       = "GreaterThanOrEqualTo"
      contact_emails = var.alert_emails
    }
  }

  lifecycle {
    # La fecha de inicio solo importa al crear: después no debe recrear el presupuesto.
    ignore_changes = [time_period]
  }
}
