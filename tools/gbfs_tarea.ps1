<#
.SYNOPSIS
    Cambia el horario de la recolección local de GBFS en el Programador de tareas.

.DESCRIPTION
    despertar  Cada 15 min de 04:45 a 00:30 (el servicio de ECOBICI va de 05:00 a 00:30) y
               despierta la PC de la suspensión para correr. Solo la despierta con el cargador
               conectado: con batería, el plan de energía tiene desactivados los temporizadores
               de activación. Tras la corrida, Windows la vuelve a suspender solo.
    normal     Como se instaló: cada 15 min todo el día y sin despertar la PC. Deshace "despertar".
    estado     Muestra el horario, si despierta la PC, la última corrida y la próxima.

    El Programador de tareas solo programa la reactivación para el inicio de cada disparador, no
    para sus repeticiones (powercfg /waketimers, 2026-10-19), y admite 48 disparadores por tarea.
    Por eso "despertar" usa un disparador diario por marca (80) repartidos en dos tareas:
    ecobici-gbfs (04:45 a 14:30) y ecobici-gbfs-tarde (14:45 a 00:30). "normal" borra la segunda.

    Detalle en docs/recolector_gbfs.md, sección "Recolección local".

.EXAMPLE
    .\tools\gbfs_tarea.ps1 despertar
    .\tools\gbfs_tarea.ps1 normal
    .\tools\gbfs_tarea.ps1 estado
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("despertar", "normal", "estado")]
    [string]$Modo
)
$ErrorActionPreference = "Stop"
$main = "ecobici-gbfs"
$evening = "ecobici-gbfs-tarde"
$task = Get-ScheduledTask -TaskName $main

function Get-Slots([int]$from, [int]$count) {
    $first = [datetime]::Today.AddHours(4).AddMinutes(45)
    foreach ($i in $from..($from + $count - 1)) {
        New-ScheduledTaskTrigger -Daily -At $first.AddMinutes(15 * $i)
    }
}

if ($Modo -eq "despertar") {
    $task.Settings.WakeToRun = $true
    Set-ScheduledTask -TaskName $main -Trigger (Get-Slots 0 40) -Settings $task.Settings | Out-Null
    if (Get-ScheduledTask -TaskName $evening -ErrorAction SilentlyContinue) {
        Set-ScheduledTask -TaskName $evening -Trigger (Get-Slots 40 40) -Settings $task.Settings | Out-Null
    }
    else {
        Register-ScheduledTask -TaskName $evening -Action $task.Actions -Trigger (Get-Slots 40 40) `
            -Settings $task.Settings -Description "$($task.Description) Marcas de 14:45 a 00:30 (modo despertar)." | Out-Null
    }
}
elseif ($Modo -eq "normal") {
    # Sin -RepetitionDuration: se repite sin fin, como en la instalación original.
    $trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).Date -RepetitionInterval (New-TimeSpan -Minutes 15)
    $task.Settings.WakeToRun = $false
    Set-ScheduledTask -TaskName $main -Trigger $trigger -Settings $task.Settings | Out-Null
    if (Get-ScheduledTask -TaskName $evening -ErrorAction SilentlyContinue) {
        Unregister-ScheduledTask -TaskName $evening -Confirm:$false
    }
}

foreach ($name in $main, $evening) {
    $t = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
    if (-not $t) { continue }
    $info = Get-ScheduledTaskInfo -TaskName $name
    $triggers = @($t.Triggers)
    if ($triggers.Count -gt 1) {
        $times = $triggers | ForEach-Object { ([datetime]$_.StartBoundary).ToString("HH:mm") }
        $horario = "{0} disparadores diarios, de {1} a {2}" -f $triggers.Count, $times[0], $times[-1]
    }
    else {
        $horario = "cada 15 min todo el día"
    }
    $despierta = if ($t.Settings.WakeToRun) { "sí (solo con el cargador conectado)" } else { "no" }
    # 267011 = 0x41303, "la tarea todavía no se ha ejecutado"
    $last = if ($info.LastTaskResult -eq 267011) { "nunca" } else {
        "{0:yyyy-MM-dd HH:mm:ss} (resultado {1}; 0 = bien)" -f $info.LastRunTime, $info.LastTaskResult }
    "Tarea {0}: {1}" -f $name, $t.State
    "  horario:          $horario"
    "  despierta la PC:  $despierta"
    "  última corrida:   $last"
    "  próxima corrida:  {0:yyyy-MM-dd HH:mm:ss}" -f $info.NextRunTime
}
