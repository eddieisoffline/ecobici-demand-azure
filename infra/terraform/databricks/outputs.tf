output "job_id" {
  description = "Id del job semanal (lo usa scripts/apagar_todo.ps1)."
  value       = databricks_job.weekly.id
}

output "external_location_url" {
  value = databricks_external_location.lake.url
}

output "wheel_workspace_path" {
  description = "La wheel en el workspace: dependencia de la prueba de humo (docs/despliegue.md)."
  value       = databricks_workspace_file.wheel.workspace_path
}
