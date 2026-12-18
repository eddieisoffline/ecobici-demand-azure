<#
.SYNOPSIS
    Apaga lo que cuesta en Azure: detiene la Function y el job de Databricks y, solo con una
    bandera explícita, borra el workspace.

.DESCRIPTION
    En Azure las alertas de presupuesto no apagan nada: este script es el freno.
    1. Detiene la Function (az functionapp stop): el recolector y la descarga de viajes paran.
    2. Pausa el horario del job semanal y cancela sus corridas activas (Databricks CLI).
    3. Con -DestruirDatabricks, borra el workspace serverless (az databricks workspace delete).
       Los datos del lake (ADLS Gen2) no se tocan.

    Requiere Azure CLI con sesión iniciada (az login) y, para el paso 2, Databricks CLI
    autenticado contra el workspace. Con -WhatIf solo muestra lo que haría.

    Para volver a encender: az functionapp start y `databricks jobs update` con
    pause_status UNPAUSED (o `terraform apply` del stack databricks con job_paused = false).

.EXAMPLE
    .\scripts\apagar_todo.ps1 -ResourceGroup rg-ecobici -FunctionApp func-ecobici-abc12 -JobId 123 -WhatIf
    .\scripts\apagar_todo.ps1 -ResourceGroup rg-ecobici -FunctionApp func-ecobici-abc12 -JobId 123
    .\scripts\apagar_todo.ps1 -ResourceGroup rg-ecobici -FunctionApp func-ecobici-abc12 -JobId 123 -DestruirDatabricks
#>
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroup,

    [Parameter(Mandatory = $true)]
    [string]$FunctionApp,

    # Id del job semanal: output job_id del stack infra/terraform/databricks.
    [string]$JobId,

    [string]$Workspace = "dbw-ecobici",

    [switch]$DestruirDatabricks
)
$ErrorActionPreference = "Stop"

function Invoke-Step([string]$Target, [string]$Action, [scriptblock]$Command) {
    if ($PSCmdlet.ShouldProcess($Target, $Action)) {
        & $Command
        if ($LASTEXITCODE -ne 0) { throw "Falló: $Action ($Target)" }
        Write-Host "Hecho: $Action ($Target)"
    }
}

Invoke-Step $FunctionApp "detener la Function" {
    az functionapp stop --resource-group $ResourceGroup --name $FunctionApp
}

if ($JobId) {
    $settings = '{"schedule": {"pause_status": "PAUSED"}}'
    Invoke-Step "job $JobId" "pausar el horario del job" {
        databricks jobs update --json "{`"job_id`": $JobId, `"new_settings`": $settings}"
    }
    Invoke-Step "job $JobId" "cancelar las corridas activas" {
        databricks jobs cancel-all-runs --job-id $JobId
    }
}
else {
    Write-Warning "Sin -JobId: el job de Databricks no se pausó."
}

if ($DestruirDatabricks) {
    Invoke-Step $Workspace "BORRAR el workspace de Databricks (el lake se conserva)" {
        az databricks workspace delete --resource-group $ResourceGroup --name $Workspace --yes
    }
}
