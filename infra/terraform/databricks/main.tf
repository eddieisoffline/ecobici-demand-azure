locals {
  lake_uri    = "abfss://lake@${var.lake_account_name}.dfs.core.windows.net"
  powerbi_uri = "abfss://powerbi@${var.lake_account_name}.dfs.core.windows.net"
  # Entorno serverless 5: Python 3.12.3 y Databricks Connect 18, con pandas 2.2.3, numpy 2.1.3,
  # pyarrow 21.0.0 y scipy 1.15.3, las mismas versiones fijadas en local (docs/entorno.md).
  # statsmodels no viene en el entorno estándar: se instala con la versión de DBR 18 LTS ML.
  environment_version = "5"
  wheel_name          = basename(var.wheel_path)
}

# --- Unity Catalog: acceso al lake --------------------------------------------------------

# Serverless solo llega a almacenamiento externo con Unity Catalog: la credencial usa la
# identidad del access connector (rol Storage Blob Data Contributor en el stack azure).
resource "databricks_storage_credential" "lake" {
  name    = "ecobici-lake"
  comment = "Access connector del lake de ecobici-demand-azure."

  azure_managed_identity {
    access_connector_id = var.access_connector_id
  }
}

resource "databricks_external_location" "lake" {
  name            = "ecobici-lake"
  url             = "${local.lake_uri}/"
  credential_name = databricks_storage_credential.lake.name
  comment         = "Bronze, silver y gold de ecobici-demand-azure."
}

# Contenedor de la exportación para Power BI (tarea export), con la misma credencial.
resource "databricks_external_location" "powerbi" {
  name            = "ecobici-powerbi"
  url             = "${local.powerbi_uri}/"
  credential_name = databricks_storage_credential.lake.name
  comment         = "Tablas en Parquet para Power BI de ecobici-demand-azure."
}

# --- código y job semanal -----------------------------------------------------------------

resource "databricks_workspace_file" "wheel" {
  source = var.wheel_path
  path   = "/Shared/ecobici/${local.wheel_name}"
}

# Job semanal serverless: silver → gold → forecast → risk. Las tareas van en orden alfabético
# de task_key, como recomienda el proveedor para que los diffs sean estables.
resource "databricks_job" "weekly" {
  name                = "ecobici-semanal"
  max_concurrent_runs = 1
  timeout_seconds     = var.job_timeout_seconds
  performance_target  = var.performance_target

  schedule {
    quartz_cron_expression = var.job_schedule
    timezone_id            = var.job_timezone
    pause_status           = var.job_paused ? "PAUSED" : "UNPAUSED"
  }

  email_notifications {
    on_failure = var.alert_emails
  }

  environment {
    environment_key = "ecobici"
    spec {
      environment_version = local.environment_version
      dependencies        = ["statsmodels==0.14.4", databricks_workspace_file.wheel.workspace_path]
    }
  }

  task {
    task_key        = "export"
    environment_key = "ecobici"
    depends_on {
      task_key = "risk"
    }
    python_wheel_task {
      package_name = "ecobici_demand_azure"
      entry_point  = "ecobici-export"
      parameters   = ["--lake", local.lake_uri, "--export", local.powerbi_uri]
    }
  }

  task {
    task_key        = "forecast"
    environment_key = "ecobici"
    depends_on {
      task_key = "gold"
    }
    python_wheel_task {
      package_name = "ecobici_demand_azure"
      entry_point  = "ecobici-forecast"
      parameters   = ["--lake", local.lake_uri]
    }
  }

  task {
    task_key        = "gold"
    environment_key = "ecobici"
    depends_on {
      task_key = "silver"
    }
    python_wheel_task {
      package_name = "ecobici_demand_azure"
      entry_point  = "ecobici-gold"
      parameters   = ["--lake", local.lake_uri]
    }
  }

  task {
    task_key        = "risk"
    environment_key = "ecobici"
    depends_on {
      task_key = "forecast"
    }
    python_wheel_task {
      package_name = "ecobici_demand_azure"
      entry_point  = "ecobici-risk"
      parameters   = ["--lake", local.lake_uri]
    }
  }

  task {
    task_key        = "silver"
    environment_key = "ecobici"
    python_wheel_task {
      package_name = "ecobici_demand_azure"
      entry_point  = "ecobici-silver"
      parameters   = ["--lake", local.lake_uri]
    }
  }

  depends_on = [databricks_external_location.lake]
}
