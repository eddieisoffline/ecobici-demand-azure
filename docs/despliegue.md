# Despliegue en Azure

Runbook del primer despliegue y registro de lo que pasó de verdad. La infraestructura está en [infra.md](infra.md) y los costos en [costos.md](costos.md).

**Cómo se corre:** los comandos son de PowerShell y van desde la raíz del repo, con `az login` hecho con la cuenta de la suscripción. Los nombres de los recursos llevan un sufijo aleatorio; aquí aparece como `xxxxx`.

**Commits y ejecuciones citados:** los hashes y los números de ejecución de GitHub Actions que aparecen en los docs son del repositorio privado donde se desarrolló el proyecto, y no existen en este.

**Orden:**
1. stack `azure`;
2. bronze (gbfs y un mes);
3. stack `databricks`;
4. Databricks CLI;
5. prueba de humo;
6. Function;
7. corrida chica, y al día siguiente las DBU;
8. el resto de bronze y el backfill;
9. horario del job.

## 1. Stack `azure`

```powershell
cd infra\terraform\azure
Copy-Item terraform.tfvars.example terraform.tfvars
notepad terraform.tfvars
terraform init
terraform plan -out tfplan
terraform apply tfplan
terraform output
cd ..\..\..
```

`terraform.tfvars` (no se versiona):

```hcl
subscription_id    = "<id de la suscripción>"
enable_cost_budget = true                       # se prueba; si Azure lo rechaza, false y otra vez apply
alert_emails       = ["<correo de alertas>"]
budget_start_date  = "2026-11-01T00:00:00Z"
```

`location` queda en `canadacentral` y `gbfs_schedule` en cada 5 min (primer mes).

**Si Application Insights falla con `MissingSubscriptionRegistration` para `microsoft.insights`:** pasó en el primer `apply`. Terraform registró los demás providers, pero ese no. Se registra a mano y se aplica otra vez:

```powershell
az provider register --namespace Microsoft.Insights --wait
terraform plan -out tfplan
terraform apply tfplan
```

## 2. Bronze: fotos del feed, catálogo y un mes de viajes

Las asignaciones de roles tardan unos minutos en propagarse. Si `upload-batch` responde 403, hay que esperar y repetir.

```powershell
$acct = terraform -chdir=infra/terraform/azure output -raw lake_account_name
az storage blob upload-batch --auth-mode login --account-name $acct --destination lake --destination-path bronze/gbfs --source data/lake/bronze/gbfs
az storage blob upload-batch --auth-mode login --account-name $acct --destination lake --destination-path bronze/trips/_catalogo --source data/lake/bronze/trips/_catalogo
az storage blob upload-batch --auth-mode login --account-name $acct --destination lake --destination-path "bronze/trips/month=2026-09" --source "data/lake/bronze/trips/month=2026-09"
```

Comparación de archivos y bytes, local contra Azure:

```powershell
function Compare-Bronze($local, $prefix) {
  $l = Get-ChildItem $local -Recurse -File | Measure-Object Length -Sum
  $r = az storage blob list --auth-mode login --account-name $acct --container-name lake --prefix "$prefix/" --num-results "*" --query "[].properties.contentLength" -o tsv | Measure-Object -Sum
  "{0}: local {1} archivos y {2} bytes; Azure {3} archivos y {4} bytes" -f $prefix, $l.Count, $l.Sum, $r.Count, $r.Sum
}
# En ADLS Gen2, blob list también cuenta cada carpeta (0 bytes): Azure = archivos + carpetas locales.
Compare-Bronze data/lake/bronze/gbfs bronze/gbfs
Compare-Bronze data/lake/bronze/trips/_catalogo bronze/trips/_catalogo
Compare-Bronze "data/lake/bronze/trips/month=2026-09" "bronze/trips/month=2026-09"
```

## 3. Wheel y stack `databricks`

```powershell
.venv\Scripts\python -m pip wheel . --no-deps -w dist
Remove-Item -Recurse -Force build
cd infra\terraform\databricks
Copy-Item terraform.tfvars.example terraform.tfvars
notepad terraform.tfvars        # valores de: terraform -chdir=..\azure output
terraform init
terraform plan -out tfplan
terraform apply tfplan
terraform output
cd ..\..\..
```

`databricks_account_id` se queda vacío: no hay admin de la cuenta de Databricks ([infra.md](infra.md)). Si falla la credencial de Unity Catalog (`CREATE STORAGE CREDENTIAL`), el despliegue se detiene aquí y se replantea.

## 4. Databricks CLI

Perfil con la misma sesión de `az` que usa Terraform:

```powershell
$url = terraform -chdir=infra/terraform/azure output -raw databricks_workspace_url
Add-Content $HOME\.databrickscfg "`n[ecobici]`nhost      = $url`nauth_type = azure-cli`n"
databricks current-user me -p ecobici
```

## 5. Prueba de humo

`spark_jobs/smoke.py` corre en serverless las mismas llamadas que los jobs (Delta, `persist`, `applyInPandas` con statsmodels) y lee bronze con las funciones de silver. Sus tablas quedan en `_smoke/<marca>/`.

```powershell
$acct  = terraform -chdir=infra/terraform/azure output -raw lake_account_name
$wheel = terraform -chdir=infra/terraform/databricks output -raw wheel_workspace_path
@"
{
  "run_name": "ecobici-smoke",
  "tasks": [{
    "task_key": "smoke",
    "environment_key": "ecobici",
    "python_wheel_task": {
      "package_name": "ecobici_demand_azure",
      "entry_point": "ecobici-smoke",
      "parameters": ["--lake", "abfss://lake@$acct.dfs.core.windows.net", "--bronze"]
    }
  }],
  "environments": [{
    "environment_key": "ecobici",
    "spec": {"environment_version": "5", "dependencies": ["statsmodels==0.14.4", "$wheel"]}
  }]
}
"@ | Out-File -Encoding ascii dist\smoke_run.json
databricks jobs submit --json "@dist/smoke_run.json" -p ecobici
```

**La salida del chequeo:**
- `databricks jobs get-run <run_id> -p ecobici` da el `run_id` de la tarea;
- `databricks jobs get-run-output <run_id de la tarea> -p ecobici` muestra el JSON de los chequeos. Todos deben quedar en `ok`; `metastore` muestra el metastore asignado.

**Para borrar las tablas de prueba:**

```powershell
az storage fs directory delete --auth-mode login --account-name $acct --file-system lake --name _smoke --yes
```

**Si falla `delta_merge` o `restore_and_vacuum`:** el plan B es pasar esas llamadas a SQL (`MERGE INTO`, `DESCRIBE HISTORY`), con una wheel nueva (con otra versión) y otra prueba de humo.

**Lo que enseñó la primera corrida (2026-11-03):**
- **El resultado de la tarea no basta.** Una `python_wheel_task` ignora lo que devuelve la función de entrada: con un chequeo fallido y `return 1`, la tarea quedó en SUCCESS. Desde la wheel 0.1.1, los `main()` fallan con `SystemExit` (`spark_jobs.session.fail_on_error`).
- **En Spark Connect, un DataFrame no se puede usar después de `unpersist()`,** y tampoco lo que se derive de él (`CACHE_DATAFRAME_ACCESS_AFTER_UNCACHE`). En Spark clásico se recalcula. Los jobs no lo hacen; el chequeo sí, y se corrigió.
- **`jobs submit` corre en `PERFORMANCE_OPTIMIZED`** si no se le dice otra cosa. El job semanal usa `STANDARD`.

## 6. Function (recolector y viajes)

```powershell
gh secret set AZURE_CLIENT_ID --body (terraform -chdir=infra/terraform/azure output -raw github_deploy_client_id)
gh secret set AZURE_TENANT_ID --body (terraform -chdir=infra/terraform/azure output -raw tenant_id)
gh secret set AZURE_SUBSCRIPTION_ID --body (terraform -chdir=infra/terraform/azure output -raw subscription_id)
gh secret set AZURE_FUNCTIONAPP_NAME --body (terraform -chdir=infra/terraform/azure output -raw function_app_name)
gh variable set AZURE_DEPLOY --body true
gh workflow run deploy.yml --ref main
gh run watch
```

**Si el primer arranque de la Function falló** (p. ej. por el almacenamiento del host), la plataforma puede quedarse sin los temporizadores y no despertar la app. Se sincronizan a mano:

```powershell
az rest --method post --url "https://management.azure.com/subscriptions/<id>/resourceGroups/rg-ecobici/providers/Microsoft.Web/sites/<function_app_name>/syncfunctiontriggers?api-version=2024-04-01"
```

**Revisión a las 2 h.** Si no llegan fotos, primero se revisa la salud del host: `azure.functions.webjobs.storage` en las trazas (tabla `AppTraces` del Log Analytics).

**Comandos:**

```powershell
$hoy = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd")
az storage blob list --auth-mode login --account-name $acct --container-name lake --prefix "bronze/gbfs/station_status/date=$hoy/" --num-results "*" --query "[].{blob:name, creado:properties.creationTime}" -o table
az extension add --name application-insights
az monitor app-insights query --app appi-ecobici --resource-group rg-ecobici --analytics-query "requests | where timestamp > ago(2h) | summarize corridas=count(), fallas=countif(success == false) by operation_Name"
```

**También:**
- el saldo del crédito: `.venv\Scripts\python tools\azure_usage.py --credit` (el portal de Azure Sponsorships no aplica a esta suscripción);
- anotar la fecha de fin de los 12 meses.

## 7. Corrida chica: silver y gold con un mes

```powershell
$job = terraform -chdir=infra/terraform/databricks output -raw job_id
"{`"job_id`": $job, `"only`": [`"silver`", `"gold`"]}" | Out-File -Encoding ascii dist\run_small.json
databricks jobs run-now --json "@dist/run_small.json" -p ecobici
```

**Contra lo local:** las filas de 2026-09 en `silver/trips` (resumen de la tarea `silver`, con `get-run-output`) contra las de la corrida local.

**Al día siguiente, las DBU y su costo:**

```powershell
.venv\Scripts\python tools\azure_usage.py --subscription (terraform -chdir=infra/terraform/azure output -raw subscription_id) --from 2026-11-03 --to 2026-11-05
```

## 8. Backfill completo, por etapas

**Decisión del 2026-11-04:** una etapa por día UTC. La API de uso solo separa el costo por día, sin id de corrida. Las corridas empiezan después de las 00:00 UTC (18:00 en la CDMX), para que cada día tenga una sola etapa.

**Subir los 49 meses que faltan** (no gasta DBU; se puede hacer antes):

```powershell
az storage blob upload-batch --auth-mode login --account-name $acct --destination lake --destination-path bronze/trips --source data/lake/bronze/trips --overwrite true
Compare-Bronze data/lake/bronze/trips bronze/trips
```

En local son 102 archivos y 4,248,972,765 bytes, más 104 carpetas. Azure debe dar 206 entradas con los mismos bytes.

**Etapa 1, solo silver:**

```powershell
$job = terraform -chdir=infra/terraform/databricks output -raw job_id
"{`"job_id`": $job, `"only`": [`"silver`"]}" | Out-File -Encoding ascii dist\run_silver.json
databricks jobs run-now --json "@dist/run_silver.json" --timeout 150m -p ecobici
```

Si silver pasa del tope de 2 h, una segunda corrida sigue con los meses que falten: cada mes queda en `trips_loads` al cargarse.

**Estado del backfill:** la etapa silver terminó en `SUCCESS` el 2026-11-05 UTC. La salida detallada se revisó el 2026-11-09: 49 meses cargados y 2026-09 omitido por estar cargado, con conteos conciliados contra la referencia local, 0 errores y 38 avisos. El cómputo de ese día registra 1.818198 DBU-hora y 0.854553 USD, atribuidos a silver como única corrida documentada del día. Gold, forecast y risk terminaron en `SUCCESS` el 2026-11-09, en una corrida de unos 57 min 25 s. Las tres salidas completas ya se revisaron: gold concilia; forecast conserva las métricas principales con pequeñas diferencias en ETS; risk tiene un corte de datos distinto al local. El costo ya se registró el 2026-11-10: 2.929047 DBU-hora y 1.376652 USD de cómputo del día 9. La corrida completa del 2026-11-11 terminó en SUCCESS en 53 min 19 s; sus salidas están revisadas y revelan un bloqueo de calibración de Risk; el costo está pendiente. Falta comprobar presupuesto, frescura y horizonte antes de activar el horario. Detalle de la ejecución, la conciliación y los costos en el registro.

**Etapa 2, gold, forecast y risk:** igual, con `"only": ["gold", "forecast", "risk"]`.

**Etapa 3, el job completo como corrida semanal:** `databricks jobs run-now $job --timeout 150m -p ecobici`. El costo debe interpretarse según los meses y fotos pendientes al iniciar: si se incorpora octubre, incluye procesar ese mes y no representa una semana sin nuevos viajes.

**Contra lo local** (`dist/local_reference.json`):
- `silver/trips` con 67,785,855 viajes;
- gold con 22,518,360 filas por hora y la conciliación con 0 diferencias;
- forecast con las mismas MASE medianas.

## 9. Horario del job

En `infra\terraform\databricks\terraform.tfvars`, `job_paused = false`; después, `terraform plan -out tfplan` y `terraform apply tfplan`. El job corre los lunes a las 07:00 (`America/Mexico_City`), después de `trips_fetcher` (06:00 UTC).

## Apagado

```powershell
.\scripts\apagar_todo.ps1 -ResourceGroup rg-ecobici -FunctionApp <function_app_name> -JobId <job_id>
```

## Registro

| Paso | Fecha | Resultado |
| --- | --- | --- |
| Revisiones antes del apply | 2026-11-03 | Ver [infra.md](infra.md#antes-del-apply-azure-for-students) |
| 1. Stack `azure`, primer `apply` | 2026-11-03 | 20 de 22 recursos. **El presupuesto de Cost Management se creó** (`budget-ecobici-mensual`), aunque la documentación dice que la oferta no está soportada. El workspace tardó 1 min 21 s. Application Insights falló con `MissingSubscriptionRegistration` (`microsoft.insights`), y la Function y el rol de GitHub no llegaron a crearse porque dependen de él |
| 1. Stack `azure`, segundo `apply` | 2026-11-03 | Tras `az provider register --namespace Microsoft.Insights --wait`: 3 recursos (Application Insights, Function `func-ecobici-xxxxx` y rol de GitHub). El estado tiene los 22 |
| 2. Bronze: gbfs, catálogo y 2026-09 | 2026-11-03 | Bytes iguales a los locales: `gbfs` 32,753,633 (1,754 archivos), `_catalogo` 21,432 (1) y `month=2026-09` 96,390,517 (2). Azure cuenta además las carpetas: 675, 1 y 1 |
| 3. Stack `databricks` | 2026-11-03 | 4 recursos. La credencial `ecobici-lake` (9 s) y la ubicación externa se crearon sin problema, sin admin de la cuenta: los permisos del admin del workspace en el metastore automático alcanzaron. Wheel 0.1.0 en `/Workspace/Shared/ecobici/`. Job `ecobici-semanal` en pausa |
| 4. Databricks CLI | 2026-11-03 | Perfil `ecobici` con `azure-cli`. El usuario que despliega está en `admins` del workspace |
| 5. Prueba de humo, wheel 0.1.0 | 2026-11-03 | 137 s en total (3 de arranque), en `PERFORMANCE_OPTIMIZED`. **Pasaron 7 de 8:** Spark 4.2.0 y `client.5.12`; el metastore `azure:canadacentral:…`; `DeltaTable` (MERGE con borrado, historial), `RESTORE` y `VACUUM`; `applyInPandas` con statsmodels 0.14.4; y bronze (2026-09 con 1,498,934 filas, igual que el manifiesto, y 1,067 fotos con 722,359 filas). **Falló `persist`,** porque el chequeo usaba un DataFrame después de `unpersist()`. **Aun así, la tarea quedó en SUCCESS:** de ahí `fail_on_error` y la wheel 0.1.1 |
| 5. Prueba de humo, wheel 0.1.1 | 2026-11-03 | `apply` del stack `databricks`: la wheel se reemplazó y la dependencia del job se actualizó (1 recurso agregado, 1 cambiado y 1 destruido). **Los 8 chequeos en `ok`**, en 132 s (128 de ejecución), en `PERFORMANCE_OPTIMIZED`. Mismos conteos de bronze |
| 6. Function, primer despliegue | 2026-11-04 | CI de `8fb6d3e` en verde (run 41762200061: `infra` 19 s, `test` 31 s, `spark` 10 min 11 s). `deploy.yml` (run 41763277419) **falló en `azure/login`** con `AADSTS700213`: GitHub firma este repo con el subject inmutable `repo:<dueño>@<id>/<repo>@<id>:ref:refs/heads/main`, y la credencial federada esperaba el formato anterior. Se cambió a `github_subject_prefix` |
| 6. Function, despliegue | 2026-11-04 | Tras el `apply` de la credencial nueva, `gh workflow run deploy.yml --ref main` (run 41764772568): `azure/login` con OIDC y `Azure/functions-action` en verde, en 1 min 56 s. Function `func-ecobici-xxxxx` desplegada a las 03:06 UTC |
| 6. Function sin fotos | 2026-11-04 | En 20 min no llegó ninguna foto. El host cargaba las 2 funciones, pero `azure.functions.webjobs.storage` estaba `Unhealthy`: 403 "Server failed to authenticate the request… signature" al leer el almacén de secretos en Blob, y `SyncTriggers` falló. **Causa:** `azurerm` (5.12.0) inyecta `AzureWebJobsStorage` como cadena de conexión con `AccountKey` vacío, y el host la usa antes que los ajustes por identidad (hashicorp/terraform-provider-azurerm#33211, abierto). **Arreglo:** `AzureWebJobsStorage = ""` en `app_settings`; el `plan` lo muestra siempre como cambio |
| 6. Function, triggers | 2026-11-04 | Con el almacenamiento arreglado, la app seguía apagada: el `SyncTriggers` del primer arranque había fallado, así que Flex no sabía de los temporizadores. Tras `syncfunctiontriggers` (REST), **llegaron fotos a las 04:05 y 04:10 UTC** (`station_status` de 7,010 y 6,996 bytes; a las 04:05 también `gbfs`, `system_information` y `station_information`) |
| 7. Corrida chica (silver y gold, 2026-09) | 2026-11-04 | En `STANDARD`: silver con 225 s de arranque y 312 s de ejecución, gold con 2 s y 70 s; unos 10 min en total. **Silver igual a lo local:** 2026-09 con 1,498,934 viajes leídos y escritos, 0 duplicados y 0 mitades convertidas. `station_status` con 725,067 filas: las 722,359 locales más 4 fotos de la nube (4 × 677). Contratos con 0 errores y 31 avisos. **Gold:** 486,216 filas por hora para septiembre, conciliación con 0 diferencias en 5 chequeos, y las mismas uniones que en local (`short_name` 676 de 676; `station_id` 537 coincidencias falsas, 535 a otra estación). 101 retiros fuera de rango (los 98 de agosto y 3 más viejos). Aviso de Spark: una ventana sin partición en silver lleva todo a una partición. Las DBU se leen al día siguiente |
| 6. Revisión de la Function | 2026-11-04 17:20 UTC | **160 de 160 fotos** desde las 04:05 UTC, sin huecos de más de 7 min y sin rechazadas, también después del redespliegue automático de `6062765` (CI 41773394479 y despliegue 41774799057 en verde). Telemetría: 159 ejecuciones de `gbfs_collector`, 0 fallas, mediana de 2.9 s (máximo 6.9 s). El almacenamiento del host siguió `Healthy`. A las 13:38, un instante sin *script host* ("No script host available"), sin fotos perdidas. Ingesta de telemetría: 0.019 GB en el día (tope de 0.1) |
| 7. DBU medidas (API de uso) | 2026-11-04 | **Día 2026-11-04 UTC:** Databricks serverless con 2.3854 DBU-hora y **1.1211 USD**; el resto, unos 0.07 USD (almacenamiento); Flex Consumption y Log Analytics en 0. Total: 1.1893 USD antes del crédito. Los registros no traen el id del job ni de la corrida (sin `tags` ni `additionalInfo`): solo se separan por día. **Inferencia, no medición:** dos registros casi iguales (0.9286 y 0.9164 DBU-hora) serían las dos pruebas de humo en `PERFORMANCE_OPTIMIZED`, y el resto (~0.54 DBU-hora, ~0.25 USD) la corrida chica en `STANDARD` |
| 8. Bronze completo | 2026-11-04 | Se subieron los 49 meses que faltaban (`upload-batch --overwrite true`). `bronze/trips` igual a lo local: **4,248,972,765 bytes**, 102 archivos en local y 206 entradas en Azure (los 102 más 104 carpetas) |
| Costo en el portal | 2026-11-04 | La vista general de la suscripción coincide con la API de uso: costo actual de **1.19 USD**; por recurso, `dbw-ecobici` 1.12, `stecobicilakexxxxx` 0.07 y `stecobicifuncxxxxx` 0.00. Servicios gratuitos: 5 dentro del límite y 0 excedidos. La gráfica de gasto de Cost Management sí aparece en esta suscripción. El saldo del crédito y la fecha de fin no se ven ahí, sino en el portal de Azure Sponsorships |
| Crédito | 2026-11-04 | El portal de Azure Sponsorships responde "This account does not have an active Sponsorship.": no aplica. La API de facturación muestra una cuenta **Microsoft Customer Agreement individual**, con un lote "Azure for students credit" de **100 USD, del 2026-11-03 08:08 UTC al 2027-11-03 08:08 UTC**. Saldo: 100.0, porque los cargos (1.19 USD) se descuentan al procesar el periodo. Desde hoy se lee con `tools/azure_usage.py --credit` |
| 8. Backfill, silver | 2026-11-05 03:34:29–04:00:08 UTC (2026-11-04 21:34:29–22:00:08 CDMX) | Job `251286548500947`, corrida `795676835355151`, tarea silver `370783346744886`: **SUCCESS** en `STANDARD`, 225 s de preparación (3 min 45 s), 1,313 s de ejecución (21 min 53 s) y unos 25 min 39 s totales. Gold, forecast y risk quedaron `SKIPPED` / `DISABLED` por no estar seleccionados en la corrida parcial. Costo de esta etapa pendiente |
| 8. Revisión de la salida de silver | 2026-11-09 | Salida completa (`logs_truncated = false`): **49 meses cargados**, 0 rechazados y `2026-09` omitido por estar cargado. Se escribieron **66,286,921 viajes**, se eliminaron 2 duplicados y se convirtieron mitades de estaciones dobles en 116,066 viajes. Contra `dist/local_reference.json`: 294 comparaciones sin diferencias (estado y cinco conteos por cada mes cargado), y los mismos 50 meses. Sumados los **1,498,934 viajes de septiembre ya validados en la corrida chica**, los resultados reportados concilian con **67,785,855 viajes**; no es un nuevo conteo directo de la tabla completa. `station_status`: 912,596 filas, 187,529 insertadas, 0 actualizadas y ninguna foto rechazada. `dim_station`: 2,157 versiones, 677 estaciones y 677 versiones vigentes. Contratos: **0 errores y 38 avisos**. La salida confirma mantenimiento de las cinco tablas silver. Sigue el aviso de Spark sobre una ventana sin partición |

Los 38 avisos de esa corrida se distribuyen así: 12 por fotos faltantes, 7 por estaciones sin renta, 12 por reportes antiguos, 1 por días de viajes faltantes, 1 por un mes faltante, 1 por viajes sin hora, 1 por viajes de más de 24 h y 3 por estaciones desconocidas. El resumen identifica 18 incidencias asociadas a `EC-01` a `EC-06`; no todos los avisos están clasificados como errores conocidos.

### Primera revisión de costos y crédito del 2026-11-09

- **Día de silver, 2026-11-05 UTC:** el medidor Automated Serverless Compute registra **1.818198 DBU-hora y 0.854553 USD**. La atribución a silver es por día UTC, como única corrida documentada de ese día; la API no trae el id de corrida. El almacenamiento Databricks registra otros 0.013192 USD; el total del día, con todos los productos, es **0.954850 USD**.
- **Consumo del corte recibido:** **2.317491 USD**, con registros del 2026-11-04 al 2026-11-09 (día 9 parcial). La consulta actualiza el total del día 4 a 1.207417 USD; los 1.1893 USD del registro anterior corresponden a la consulta del día 4.
- **Crédito:** saldo contable y saldo del lote de 100.00 USD; **saldo estimado de 97.68 USD**, consistente con el consumo reportado al redondear. Vencimiento del lote: 2027-11-03. Quedan unos 22.68 USD de la bolsa de arranque de 25 USD según ese corte.
- **Siguiente paso actualizado al 2026-11-10:** el costo de ambas etapas ya está registrado. Comprobar la llegada del siguiente mes de viajes y luego ejecutar y medir la corrida semanal completa en otro día UTC; verificar actualización de datos, horizonte y presupuesto antes de activar el horario. Desglose en [costos.md](costos.md#consumo-medido-consulta-del-2026-11-10).

### Gold, forecast y risk: ejecución del 2026-11-09

La corrida `684424188379814` del job `251286548500947` terminó en **SUCCESS**, modo **STANDARD**, de **18:12:06.859 a 19:09:31.597 UTC** (**12:12:06.859–13:09:31.597 CDMX**). Duración total: **3,444.738 s**, unos **57 min 25 s**. Los tiempos siguientes corresponden a los campos de cada tarea; no al campo de ejecución del job padre, que figura en cero.

| Tarea | ID de ejecución | Estado | Preparación | Ejecución | Limpieza |
| --- | --- | --- | --- | --- | --- |
| Gold | `570832595498744` | SUCCESS | 245 s (4 min 5 s) | 282 s (4 min 42 s) | 0 s |
| Forecast | `418104521032400` | SUCCESS | 2 s | 2,441 s (40 min 41 s) | 0 s |
| Risk | `78168035580347` | SUCCESS | 1 s | 470 s (7 min 50 s) | 1 s |
| Silver | `877538659661370` | SKIPPED / DISABLED | 0 s | 0 s | 0 s |

Silver no se seleccionó en esta corrida parcial. Las tres tareas ejecutadas reportan intento 0 y ninguna cancelación ni timeout.

**Alcance de la revisión:** se recibieron las tres salidas completas (`logs_truncated = false`) y sus metadatos, todos de esta corrida. Se contrastaron los resúmenes con la referencia local y las métricas documentadas; no se hizo una comparación fila por fila. Los resultados de riesgo usan más observaciones y otra separación de calibración/prueba.

**Costo pendiente en la revisión del 2026-11-09 (resuelto en el corte del día 10, abajo):** el corte de 2.317491 USD y el saldo estimado de 97.68 USD se recibieron antes de esta corrida. No incluyen una medición de su consumo. Con las salidas revisadas, queda consultar el costo del día UTC y ejecutar y medir la corrida semanal completa en otro día UTC, comprobando frescura y cobertura futura; el horario semanal sigue pendiente de activación.

### Validación de Gold, Forecast y Risk (2026-11-09)

- **Gold:** 22,518,360 filas de demanda por hora y 938,265 por día, iguales a `dist/local_reference.json`; también coincide el campo de 0 diferencias. La salida registra 255 chequeos de conciliación, 0 errores, 0 avisos y ninguna restauración. Disponibilidad: 215,963 filas; sistema: 37,591. Rango de viajes 2022-07-01 a 2026-09-30, 702 estaciones, 677 en la dimensión y cobertura de 1,506 días completos, 5 parciales y 42 sin dato. Detalle en [gold.md](gold.md#corrida-en-azure-2026-11-09).
- **Forecast:** mismas 8 ventanas, clases y 20 selecciones de modelos que en local; 0 pronósticos fallidos y 18 ventanas omitidas por grano. Las 677 estaciones del resumen son las consideradas, no un conteo de predicciones finales. De 28 valores publicados comparados, 24 coinciden; ETS diario cambia de 0.732 a 0.731 MASE en retiros y de 0.734 a 0.733 en llegadas, y de 99.1 % a 99.0 % en proporción de estaciones que mejoran al ingenuo en ambos objetivos. Causa sin determinar. Los elegidos mantienen MASE de 0.727 diario para ambos objetivos, 0.847 horario en retiros y 0.854 en llegadas. ARIMA reúne 1,661.6 de 2,098.0 s de modelos (79.2 %), sin implicar esa proporción de costo. Detalle en [pronostico.md](pronostico.md#corrida-en-azure-2026-11-09).
- **Risk:** 555,916 orígenes por método y calibración hasta el 2026-10-25 inclusive, frente a 514,981 y el día 24 en local. En vaciado a 3 h, precisión/exhaustividad/AP: forecast 0.764/0.453/0.717, ingenuo 0.751/0.418/0.717 y stock 0.743/0.273/0.647. Las AP de forecast e ingenuo coinciden al redondeo de tres decimales. En llenado a 3 h el ingenuo mantiene mayor AP (0.456 frente a 0.441). Lista: 650 estaciones, 256 en alarma de vaciado, 55 de llenado; 329 movimientos con 586 bicis, 20 bicis sin cubrir y 259 de sobrante sin destino. Detalle en [riesgo.md](riesgo.md#corrida-en-azure-2026-11-09).
- **Vigencia:** el corte de risk es **2026-11-04 21:15 CDMX**; se calculó el día 9 sobre el silver ya cargado, sin procesar fotos nuevas en esta corrida. `forecast_next` sigue cubriendo **2026-09-30 a 2026-11-10**. Antes de activar el horario, la corrida completa debe actualizar silver y verificar el nuevo corte; revisar el siguiente mes de viajes y que el pronóstico cubra el periodo a operar.
- **Tiempos y mantenimiento:** los programas reportan 111 s internos para gold, 2,255 s para forecast y 165 s para risk. Los tiempos de tarea de la tabla anterior tienen otro alcance. Las salidas confirman mantenimiento en las 5 tablas de gold, 4 de forecast y 3 de risk.

### Segunda revisión de costos y crédito del 2026-11-09

La nueva salida contiene **59 registros**, del 4 al 9 de noviembre UTC, por **2.339637 USD**. Devuelve saldo estimado de **97.66 USD**, saldo contable y del lote de 100.00 USD y vencimiento el 2027-11-03. El saldo estimado concilia con 100 menos el consumo reportado al redondear a centavos.

El día 9 suma **0.042471 USD**, todavía parcial: **no hay registros de Automated Serverless Compute para ese día**. Databricks Storage Unit registra 0.000013 USD; es almacenamiento y no permite medir el cómputo de la corrida `684424188379814`.

Frente al primer corte (2.317491 USD y saldo estimado de 97.68 USD), el consumo aumenta 0.022146 USD: 0.022142 USD del día 9 y 0.000004 USD del día 8. El cómputo de los días 4 y 5 no cambió. Los aproximadamente 22.66 USD restantes de la bolsa de arranque corresponden solo al consumo reportado; falta el cómputo de la segunda etapa.

El costo de Gold → Forecast → Risk sigue pendiente. Repetir la consulta cuando se actualicen los registros; la ausencia de la línea no equivale a costo cero. La corrida completa y la activación del horario continúan pendientes.

### Costos y crédito: consulta del 2026-11-10

El reporte de 69 registros del 4 al 10 de noviembre UTC (día 10 parcial) suma **3.748507 USD**. Por primera vez en las salidas recibidas aparece el cómputo del día **2026-11-09**: **2.929047 DBU-hora y 1.376652 USD**. Se atribuye a Gold → Forecast → Risk, corrida `684424188379814`, por ser la única documentada ese día UTC. No es una asignación por id de corrida ni permite separar las tres tareas.

El almacenamiento Databricks del día 9 suma **0.003244 USD** y el total de todos los productos es **1.429566 USD**. El costo de la segunda etapa deja de estar pendiente; el de la corrida semanal completa aún debe medirse.

Azure devuelve **96.26 USD** de saldo estimado y 100.00 USD contables/en el lote, con vencimiento el 2027-11-03. La resta de 100 menos el consumo da **96.251493 USD**, 96.25 USD al redondear; la diferencia de **0.008507 USD** frente al saldo estimado queda registrada sin causa confirmada. Margen de arranque según consumo: unos **21.25 USD** de los 25 USD.

**Escenario presupuestal:** 1.376652 USD × 4.33 repeticiones al mes = **5.960903 USD** solo de cómputo de la segunda etapa, por encima del tope mensual de 5 USD antes de silver y los demás servicios. Es una proyección a partir de esta etapa del backfill, no una medición de operación semanal. El horario continúa pendiente de activación hasta validar costo y cobertura futura. No se modificaron modelos ni frecuencias.

### Disponibilidad de octubre y cobertura del pronóstico (2026-11-10)

La consulta a los manifiestos de `bronze/trips/month=2026-10/` devolvió una lista vacía. Esto confirma que no se encontró una ingesta registrada de octubre bajo ese prefijo; no demuestra por sí solo un fallo del recolector.

**Corrección de la revisión inicial:** la consulta de las 17:24 UTC solo revisó el [catálogo en inglés](https://ecobici.cdmx.gob.mx/en/open-data/). No permitía concluir que octubre no estuviera publicado ni recomendar esperar. Sí existe el [CSV de octubre](https://ecobici.cdmx.gob.mx/wp-content/uploads/2026/10/public_data_web_2026-10.csv), que responde HTTP 200. La comparación directa de las **17:32 UTC (11:32 CDMX)** confirmó la diferencia: inglés con **200 enlaces hasta septiembre**, [español](https://ecobici.cdmx.gob.mx/datos-abiertos/) con **201 enlaces e incluyendo octubre**. El código usa el catálogo inglés por defecto; la configuración efectiva de la Function en Azure no se consultó ni se modificó en esta revisión.

**Validación completa del CSV en local:** descarga de 102,880,217 bytes en `data/samples/public_data_web_2026-10.csv`, **1,599,384 filas**, **0 filas malformadas** y **100 % de arribos en octubre**. SHA-256: `4194edc05003f34c084416bf6e2450ef84c8ee699c90ad953042a318e4d1d76e`. El servidor devuelve `Last-Modified` del 2026-11-04 a las 22:33:47 UTC; no se interpreta como fecha comprobada de publicación. El archivo pasó el perfilado y la validación de mes del proyecto. Esta comprobación no equivale a ingesta en Azure ni a validación de silver.

**Reanudación:** ingerir únicamente octubre desde el catálogo español y revisar el resultado; queda corregir la fuente del descubrimiento automático. No hace falta esperar la publicación. Después sigue la corrida completa para actualizar silver, gold, forecast y risk, comprobar el nuevo horizonte y medir el costo antes de activar el horario. El pronóstico existente aún termina el 2026-11-10 y la referencia previa de silver sigue en 67,785,855 viajes. No se ejecutó otra corrida ni se modificó infraestructura en esta revisión.

### Respaldo de catálogos preparado (2026-11-10)

La versión **0.1.2** incorpora consulta de ambos catálogos en la CLI y en la Function. Conserva el inglés como principal por defecto y completa meses ausentes o marcados con el español, incluso cuando el principal responde HTTP 200. Ante enlaces válidos distintos conserva la fuente principal y registra la diferencia. Si falla una página usa la otra con advertencia; si fallan ambas, la ejecución falla. Las capturas se guardan por fuente y día. La validación del mes y la idempotencia siguen activas.

**Validación local:** 329 pruebas aprobadas, 9 omitidas y Ruff sin incidencias; incluye la escritura del CSV y el manifiesto con ADLS simulado desde la Function configurada con el catálogo inglés. El paquete de despliegue se preparó y contrastó con el código probado. Una consulta real de solo lectura descubrió octubre mediante el respaldo. El español también ofrece un enlace para febrero de 2025, cuyo contenido todavía no se ha validado; la ingesta automática podrá recuperarlo si pasa las validaciones. Para 2022-09, 2023-01, 2023-02 y 2024-05 hay URLs distintos entre idiomas y se conserva la prioridad configurada.

**Estado:** cambio local, pendiente de commit, CI y despliegue de la Function mediante el flujo existente. No se aplicó Terraform, no se ejecutó Databricks y no se confirmó otra ingesta en ADLS. La wheel 0.1.1 del job desplegado permanece como última versión verificada en Azure; la versión local 0.1.2 no implica que el job ya se haya actualizado. El costo adicional de ejecución y almacenamiento de la ingesta se medirá en Azure; la comprobación local no consumió crédito.

**Siguiente paso:** desplegar la Function con el respaldo, comprobar la ingesta de octubre y después ejecutar y medir el job completo. La activación del horario de Databricks sigue pendiente de cobertura y presupuesto. Detalle del comportamiento en [ingesta_viajes.md](ingesta_viajes.md).

### Escritura de octubre reportada por la CLI (salida recibida el 2026-11-11)

La ejecución dio como resultado **`written`**, **1,599,384 filas** y ruta `bronze/trips/month=2026-10/sha256=4194edc05003f34c`. El conteo y el prefijo del hash coinciden con el CSV validado completo el día anterior. Los avisos de diferencias para 2022-09, 2023-01, 2023-02 y 2024-05 conservan la elección del catálogo principal; esta ejecución seleccionó únicamente octubre y no solicitó la carga de esos cuatro meses.

El resultado confirma la escritura del CSV y su manifiesto en el backend configurado. La salida compartida no muestra ese backend ni la cuenta: **queda comprobar el manifiesto en ADLS** antes de cerrar la carga en Azure. Tampoco demuestra por sí sola que se haya desplegado la nueva Function.

El commit **`95bfb7e`**, del 2026-11-10, contiene el respaldo 0.1.2 y está confirmado en el repositorio local. El estado de CI y del despliegue aún no se recibió. No hay evidencia de una nueva corrida de Databricks: silver mantiene su referencia anterior y el pronóstico existente termina el 2026-11-10.

**Reanudación:** comprobar el manifiesto de esa versión en la cuenta `stecobicilakexxxxx`, contenedor `lake`; después, ejecutar Silver → Gold → Forecast → Risk completo y revisar los resultados y el nuevo horizonte. El costo de esa corrida incluirá octubre y las fotos GBFS pendientes. El costo de esta ingesta y la operación semanal siguen pendientes de medir; el horario permanece pendiente de activación.

### Octubre confirmado en ADLS y corrida completa enviada (2026-11-11)

La consulta de `bronze/trips/month=2026-10/sha256=4194edc05003f34c/manifest.json` en `stecobicilakexxxxx`, contenedor `lake`, devolvió **`true`**. Queda confirmada la presencia de octubre en bronze de Azure, junto con el resultado previo de la CLI: 1,599,384 filas escritas. Esto todavía no es un conteo de silver ni una validación del despliegue autónomo de la Function.

El envío del job **`251286548500947`**, solicitando modo **STANDARD** y todas sus tareas, devolvió **`run_id = 352711749063278`** y el mismo valor en `number_in_job`. El flujo solicitado es **Silver → Gold → Forecast → Risk**. Esa primera respuesta solo confirmó que Databricks aceptó la solicitud. El resultado final recibido después se registra abajo.

**Reanudación:** salidas revisadas; octubre, conciliación y horizonte confirmados. Corregir calibración de Risk, medir costo y confirmar CI/despliegue de la Function. Horario pausado; detalle al final.

**Primer estado recibido:** corrida `352711749063278` en **RUNNING**, modo efectivo **STANDARD**, trigger **ONE_TIME**. Inicio: **2026-11-11 19:17:57.583 UTC**, equivalente a **13:17:57.583 CDMX**. Al corte, `run_duration` era 346,434 ms: **5 min 46.434 s**.

| Tarea | ID de ejecución | Estado al corte | Observación |
| --- | --- | --- | --- |
| Silver | `42349859048774` | RUNNING | 235,000 ms de preparación: 3 min 55 s |
| Gold | `85058882574744` | BLOCKED | Espera a Silver |
| Forecast | `691330660555247` | BLOCKED | Espera a Gold |
| Risk | `854219523921034` | BLOCKED | Espera a Forecast |

En ese primer corte, las cuatro tareas estaban en intento 0 y los estados BLOCKED correspondían a las dependencias declaradas. Todavía no había resultado final; los campos de ejecución en cero no representaban tiempos finales.

### Corrida completa terminada (2026-11-11)

La corrida **`352711749063278`** terminó en **TERMINATED / SUCCESS**, con modo efectivo **STANDARD** y trigger **ONE_TIME**. Inicio: **2026-11-11 19:17:57.583 UTC**; fin: **20:11:16.661 UTC**, equivalentes a **13:17:57.583–14:11:16.661 CDMX**. Duración total: **3,199,078 ms = 53 min 19.078 s**.

| Tarea | ID de ejecución | Resultado | Preparación | Ejecución |
| --- | --- | --- | --- | --- |
| Silver | `42349859048774` | SUCCESS | 3 min 55 s | 6 min 30 s |
| Gold | `85058882574744` | SUCCESS | 1 s | 1 min 34 s |
| Forecast | `691330660555247` | SUCCESS | 1 s | 38 min 38 s |
| Risk | `854219523921034` | SUCCESS | 1 s | 2 min 36 s |

Las cuatro tareas terminaron en intento 0, sin tareas omitidas; la limpieza reportada es 0. El `execution_duration = 0` del job padre no es la duración total: esta se toma de `run_duration` y coincide con la diferencia entre inicio y fin. Los tiempos por tarea son los campos reportados por Databricks, no una medición de DBU ni del costo.

**Al recibir solo los metadatos:** las salidas y los nuevos conteos estaban pendientes. La revisión detallada que sigue confirma octubre y cobertura, y detecta el bloqueo de Risk.

**Costo y operación:** el costo de esta corrida del día 11 y de la ingesta de octubre sigue pendiente; el corte de consumo del día 10 no lo incluye. El horario semanal permanece pendiente de activación hasta validar resultados y presupuesto. CI y despliegue de la Function con el respaldo 0.1.2 siguen por confirmar.

### Salidas detalladas de la corrida completa (2026-11-11)

Se revisaron las cuatro salidas de 352711749063278: todas SUCCESS, con logs_truncated = false. La revisión usa resúmenes reportados y el código local; no compara fila por fila las tablas.

- **Silver:** 51 meses en el inventario: octubre cargado y 50 omitidos por estar cargados. Octubre: SHA256 4194edc05003f34c084416bf6e2450ef84c8ee699c90ad953042a318e4d1d76e; 1,599,384 filas leídas/escritas, 0 duplicados y 0 mitades convertidas. Sumadas a la referencia anterior de 67,785,855, concilian con **69,385,239 viajes**; no es un nuevo conteo directo del total. Febrero de 2025 sigue ausente. station_status: 2,025,584 filas, 1,112,988 insertadas, 0 actualizadas y ninguna foto rechazada. dim_station: 3,626 versiones, 677 estaciones vigentes.
- **Contratos Silver:** 0 errores y 38 avisos: 13 de fotos faltantes, 7 de estaciones sin renta, 17 de reportes antiguos y 1 de mes faltante; EC-03 aparece una vez y EC-06, 11. El mismo total de avisos que antes no significa las mismas incidencias. Los meses omitidos no se revalidaron aquí. Persiste el aviso de Spark sobre ventana sin partición.
- **Gold:** rango 2022-07-01–2026-10-31; 23,020,224 filas de demanda horaria, 959,176 diarias, 310,066 de disponibilidad y 38,192 de sistema. 260 chequeos, 0 diferencias, 0 errores/avisos y ninguna restauración. Cobertura: 1,537 días completos, 42 faltantes y 5 parciales. 702 estaciones en demanda y 677 en dimensión; 3,071 retiros fuera del rango.
- **Forecast:** último día completo 2026-10-30; horizonte **2026-10-31–2026-12-11**. Ocho ventanas de backtesting entre 2026-09-05 y 2026-10-30; 677 estaciones consideradas, 38 ventanas omitidas por grano y ningún pronóstico fallido. En retiros, ETS diario tiene MASE 0.861 frente a 1.141 del ingenuo; SBA horario, 0.883 frente a 1.028. En arribos, ARIMA diario 0.843 frente a 1.126; SBA horario 0.897 frente a 1.026. Son nuevas ventanas: no atribuir los cambios frente al corte anterior solo al modelo. ARIMA ocupa 79.2 % del tiempo acumulado de modelos, no del costo.
- **Risk:** corte **2026-11-11 13:30 CDMX**, calibración hasta 2026-10-29; 778,107 orígenes de stock y 313,830 por método de pronóstico. Los 12 umbrales de forecast/ingenuo son nulos, con exhaustividad 0. El plan de 635 estaciones no contiene alertas ni movimientos; no acredita ausencia de riesgo. El código local lee forecast_next desde el 31 de octubre, sin solapamiento con la calibración que termina el 29. Diagnóstico y pendiente en [riesgo.md](riesgo.md#bloqueo-de-calibración-en-la-corrida-del-2026-11-11).
- **Mantenimiento:** confirmado en las 5 tablas Silver, 5 Gold, 4 Forecast y 3 Risk. Tiempos internos Gold/Forecast/Risk: 81/2,306/144 s, distintos de las duraciones de tareas.

**Reanudación:** corregir y probar la calibración de Risk antes de considerar la operación; medir el costo del día 11 cuando esté disponible y confirmar CI/despliegue de la Function 0.1.2. Horario pausado. Esta revisión fue local, exclusivamente documental y sin cómputo Azure.

### Corrección local de calibración — 0.1.3 (2026-11-11)

La corrección usa la intersección de estación y origen disponible para forecast, seasonal_naive y stock. El corte automático toma la mitad de los orígenes comunes con etiqueta a 3 h y reserva al menos un día posterior para prueba. Se exige un mínimo de dos días; el corte manual también debe producir histogramas válidos. Stock conserva sus proyecciones fuera de la intersección, pero esas filas ya no se usan para comparar métodos.

La calibración excluye los orígenes cuya ventana de 3 h alcanza el día de prueba. Los umbrales se eligen solo con calibración. La evaluación exige observaciones en ambos periodos para cada método, evento y horizonte; si falta población o no hay positivos suficientes para obtener un umbral, falla antes de escribir las tres tablas de Risk. No reemplaza una calibración inválida por cero alertas.

Las pruebas cubren pronósticos que empiezan después del corte antiguo de stock, poblaciones iguales por método, corte manual inválido sin escrituras, días insuficientes, histogramas vacíos, ausencia de positivos, etiquetas que cruzan el corte y cambios de etiquetas de prueba que no alteran los umbrales. Los conteos históricos de evaluación no se sustituyen: las métricas nuevas usarán una población común y pueden cambiar.

Wheel local 0.1.3 preparada; la configuración local de Terraform apunta a esa versión. Falta desplegarla y validar Risk en Azure. La última corrida cloud sigue siendo la del día 11 con calibración inválida. No se aplicó infraestructura ni se ejecutó Databricks; costo Azure de esta corrección local: 0. El horario continúa pausado y el costo de la corrida anterior sigue pendiente.

Validación final local de 0.1.3 (2026-11-11): 329 pruebas aprobadas, 7 omitidas y 2 deseleccionadas en la suite sin Spark; 12 pruebas de Risk con Spark/Delta aprobadas, incluida la regresión y la purga temporal. Ruff sin incidencias. Wheel verificada contra el código fuente; SHA256 3216ecd641fd719b52e653fb0c2f15d310058421d2ff0c1487c7c378d7867a9e. No se ejecutaron las demás suites de integración Spark ni una corrida cloud de la corrección.

### Revisión del plan de despliegue de Risk (2026-11-12)

Commit local de la corrección confirmado en 0e38e93. El plan guardado tfplan-risk se contrastó con la salida compartida y se inspeccionó localmente. Propone 1 alta, 1 cambio y 1 baja. Sustituye el archivo wheel 0.1.1 por 0.1.3 en /Shared/ecobici y actualiza en el mismo job 251286548500947 la dependencia del entorno. La configuración del entorno incluye statsmodels 0.14.4 y la ruta calculada de la nueva wheel.

El plan confirma STANDARD, timeout de 7,200 s, una corrida concurrente y horario PAUSED. La wheel local conserva el SHA256 3216ecd641fd719b52e653fb0c2f15d310058421d2ff0c1487c7c378d7867a9e de la versión probada. Se amplió la exclusión de planes guardados en Git para cubrir los nombres tfplan-*.

Queda aplicar el plan y revisar la salida del despliegue. Después sigue validar solo Risk con las tablas existentes, comprobar umbrales y poblaciones comunes y medir su consumo. La comprobación local del plan está completada. CI, aplicación y resultado de Risk 0.1.3 en Azure siguen pendientes de confirmación.

### Wheel 0.1.3 desplegada (2026-11-12)

La salida de aplicación de Terraform confirma 1 recurso agregado, 1 actualizado y 1 eliminado. El archivo wheel 0.1.1 se eliminó en 10 s, la wheel 0.1.3 se creó en 3 s y el job 251286548500947 se actualizó en 4 s. La ruta publicada es /Workspace/Shared/ecobici/ecobici_demand_azure-0.1.3-py3-none-any.whl. La ubicación externa devuelta es abfss://lake@stecobicilakexxxxx.dfs.core.windows.net/.

El despliegue de la corrección está confirmado. La solicitud para ejecutar solo risk en modo STANDARD devolvió la corrida 87331392289278. Quedan revisar sus metadatos y salida detallada. Comprobar población común, corte de calibración, umbrales válidos y plan resultante. La aplicación corresponde al plan revisado con horario PAUSED.

El costo de la próxima validación y el de la corrida completa del día 11 siguen pendientes de medición. CI y despliegue de la Function con el respaldo de catálogos también siguen por confirmar.

### Validación de Risk enviada (2026-11-12)

La solicitud para ejecutar solo risk en el job 251286548500947 devolvió run_id y number_in_job iguales a 87331392289278. El cuerpo enviado selecciona risk y solicita STANDARD, con la wheel 0.1.3 recién desplegada. Databricks aceptó la solicitud.

Quedan consultar sus metadatos para conocer el estado, el modo efectivo y el ID de la tarea, y revisar la salida detallada al terminar. Población común, corte de calibración, umbrales, plan de rebalanceo, duración y costo quedan pendientes de validar. El horario figura PAUSED en el plan aplicado.

### Resultado de ejecución de Risk 0.1.3 (2026-11-12)

La corrida 87331392289278 del job 251286548500947 terminó en TERMINATED / SUCCESS, con modo efectivo STANDARD y trigger ONE_TIME. Comenzó el 2026-11-12 a las 17:51:04.570 UTC y terminó a las 18:01:06.574 UTC, equivalentes a 11:51:04.570–12:01:06.574 CDMX. La duración total del job fue 602,004 ms, equivalente a 10 min 2.004 s.

La tarea risk 1038975057703349 terminó en SUCCESS en intento 0. Reporta 245 s de preparación, equivalentes a 4 min 5 s, y 356 s de ejecución, equivalentes a 5 min 56 s. Limpieza reportada de 0. Silver, Gold y Forecast figuran SKIPPED / DISABLED por selección parcial.

Los metadatos confirman la terminación de la tarea. Queda revisar su salida detallada para validar población común, corte de calibración, umbrales y plan de rebalanceo. El costo de esta validación y de la corrida completa del día 11 sigue pendiente. Horario PAUSED según el plan aplicado.

### Validación de Risk 0.1.3 en Azure completada (2026-11-12)

La salida de la tarea 1038975057703349, corrida 87331392289278, está completa y reporta logs_truncated = false. La corrección usa evaluation_population = common_station_origin, calibra hasta el 2026-11-07 y obtiene los 18 umbrales finitos. Se comprobaron conteos iguales de orígenes y positivos entre los tres métodos en las seis combinaciones de evento y horizonte de prueba.

En vaciado a 3 h, los tres métodos tienen 110,186 orígenes y 44,124 positivos. Forecast alcanza precisión 0.706, exhaustividad 0.488, F1 0.577 y AP 0.658. El ingenuo obtiene 0.726, 0.279, 0.404 y 0.660, respectivamente. Stock obtiene 0.709, 0.271, 0.392 y 0.596. Forecast mejora la exhaustividad en 20.9 puntos porcentuales frente al ingenuo con el umbral calibrado, mientras la AP del ingenuo es 0.002 mayor. La selección para vaciado a 3 h usa min_precision en los tres métodos.

El plan tiene corte 2026-11-11 13:30 CDMX, con 635 estaciones, 230 alarmas de vaciado y 54 de llenado. Reporta 280 movimientos emparejados con 458 bicis y 47 registros de sobrante sin destino con 147 bicis. El corte corresponde a las fotos de Silver usadas en esta ejecución parcial.

Mantenimiento confirmado para stockout_risk, risk_evaluation y rebalance_plan. Tiempo interno del programa de 191 s. La revisión valida los resúmenes, las métricas y los umbrales reportados. La comparación fila por fila de las tablas queda fuera de esta revisión.

La corrección de calibración queda validada en Azure. Sigue medir el consumo de la corrida completa del día 11 y de esta validación del día 12, comprobar presupuesto y confirmar CI y despliegue de la Function con el respaldo de catálogos. El horario figura PAUSED según el plan aplicado.

### Costos y crédito recibidos el 2026-11-12

El reporte de 90 registros, del 4 al 12 de noviembre UTC y con el día 12 parcial, suma **5.298754 USD** antes del crédito. El saldo estimado es **94.70 USD**, conciliado a centavos con la resta 100 − 5.298754. El saldo contable y el lote siguen en 100.00 USD, con vencimiento el 2027-11-03. Quedan unos **19.70 USD** de la bolsa de arranque de 25 USD.

El día 11 registra **2.998416 DBU-hora y 1.409256 USD** de cómputo, atribuidos a la corrida completa 352711749063278 como única ejecución documentada de ese día UTC. Todos los productos del día suman **1.509832 USD**. El día 12 parcial suma **0.022059 USD** y su cómputo de Risk sigue pendiente de aparecer.

Repetir la carga del día 11 durante 4.33 semanas al mes proyecta unos **6.10 USD** solo de cómputo. Es un escenario basado en la carga que incorporó octubre y fotos pendientes. Sigue revisar el costo de Risk y una operación compatible con 5 USD al mes. Horario PAUSED.

### Ahorro de Forecast preparado en 0.1.4 (2026-11-12)

Se implementó reutilización del pronóstico cuando coinciden contenido de demanda, cobertura y parámetros, con verificación de las cuatro tablas de salida. Cambios de datos, configuración o código provocan entrenamiento completo. Las tablas anteriores reciben su marcador tras el primer entrenamiento con 0.1.4. Se conserva trained_at y el horizonte original y se reporta el estado reused al reutilizar.

La validación local pasó 329 pruebas, con 8 omitidas y 2 deseleccionadas, y 13 pruebas de Forecast con Spark y Delta. Métricas, modelos seleccionados y horizonte se conservan en la regresión de Gold reconstruido con contenido idéntico. La comprobación de entradas sobre las series locales hasta septiembre tardó 25.274 s. Wheel 0.1.4 preparada y configuración local de Terraform actualizada.

Quedan commit y CI, revisar el plan, desplegar 0.1.4 y medir entrenamiento y reutilización en Azure. Esa medición completará la evaluación del presupuesto de operación. Horario PAUSED y cómputo de Risk del día 12 pendiente de aparecer.

### Plan de Forecast 0.1.4 revisado (2026-11-12)

El commit local 94126da contiene la reutilización de Forecast. Se revisaron la salida compartida y el plan guardado tfplan-forecast. Propone 1 recurso agregado, 1 actualizado y 1 eliminado. Reemplaza el archivo wheel 0.1.3 por 0.1.4 y actualiza el entorno del job 251286548500947.

Se verificaron STANDARD, timeout de 7,200 s, concurrencia 1 y horario PAUSED. El único atributo del job que cambia es environment. La wheel local conserva el SHA256 8232706f211208af2038a0b7c0505d8b4b84b5ecbc26b94ab2378e441087c7d9 de la versión probada.

Sigue aplicar el plan revisado y comprobar el despliegue. Después corresponde medir un entrenamiento completo que publique el marcador y una invocación con entradas idénticas, validando estado reused, métricas, selección y horizonte. CI y costo de la validación siguen por confirmar.

### Forecast 0.1.4 desplegado (2026-11-12)

La aplicación de Terraform confirmó 1 recurso agregado, 1 actualizado y 1 eliminado. La wheel 0.1.3 se eliminó en 4 s, la 0.1.4 se creó en 2 s y el job 251286548500947 se actualizó en 2 s. La ruta publicada es /Workspace/Shared/ecobici/ecobici_demand_azure-0.1.4-py3-none-any.whl y la ubicación externa devuelta es abfss://lake@stecobicilakexxxxx.dfs.core.windows.net/. El plan aplicado tiene STANDARD y horario PAUSED.

El siguiente paso es solicitar solo Forecast en STANDARD para crear el primer entrenamiento completo y su marcador de reutilización. Después se comprobarán la salida, las métricas, la selección y el horizonte antes de ejecutar la prueba con entradas idénticas.

La medición de uso disponible agrupa por día UTC y producto. Risk 87331392289278 ya se ejecutó el 2026-11-12 UTC. Para atribuir por separado el costo de cada prueba, se propone el primer Forecast en el día 13 UTC, que comienza el 12 de noviembre a las 18:00 CDMX, y la reutilización en otro día UTC tras revisar el primer resultado.

Quedan confirmar la solicitud y su run_id, el primer entrenamiento, la reutilización y los cargos correspondientes. Sigue pendiente el cargo de cómputo de Risk del día 12, la confirmación de CI y el despliegue de la Function con el respaldo de catálogos.

### Primer Forecast 0.1.4 solicitado (2026-11-12)

La solicitud para ejecutar solo Forecast en el job 251286548500947 devolvió run_id y number_in_job iguales a 228027370044442. El cuerpo preparado selecciona forecast y solicita STANDARD. Databricks aceptó la solicitud.

Quedan consultar el estado, el modo efectivo, las fechas UTC y el ID de la tarea para revisar su salida detallada. Se espera comprobar el primer entrenamiento completo, el marcador de reutilización, las métricas, la selección de modelos y el horizonte. La fecha de ejecución y el consumo se registrarán con los metadatos y el reporte de costos. La prueba posterior con entradas idénticas sigue pendiente.

### Primer estado de Forecast 0.1.4 (2026-11-13 UTC, 2026-11-12 CDMX)

La corrida 228027370044442 figura RUNNING, con modo efectivo STANDARD y trigger ONE_TIME. Comenzó el 2026-11-13 a las 03:22:39.750 UTC, equivalente al 2026-11-12 a las 21:22:39.750 CDMX. Al corte, run_duration era 116,819 ms, equivalente a 1 min 56.819 s.

Forecast tiene ID de tarea 645307661612018, intento 0 y estado PENDING, con mensaje Waiting for cluster. Silver, Gold y Risk figuran SKIPPED / DISABLED por selección parcial. Las duraciones y el resultado final siguen pendientes.

El inicio corresponde al día 13 UTC, separado de la validación de Risk del día 12 para la atribución de consumo por día. Quedan consultar la terminación y revisar la salida de Forecast para comprobar entrenamiento, marcador, métricas, modelos y horizonte. La prueba de reutilización y su consumo siguen pendientes.

### Primer Forecast 0.1.4 terminado (2026-11-13 UTC, 2026-11-12 CDMX)

La corrida 228027370044442 terminó en TERMINATED / SUCCESS, con modo efectivo STANDARD y trigger ONE_TIME. Inicio el 2026-11-13 a las 03:22:39.750 UTC y fin a las 04:07:29.319 UTC, equivalentes al 2026-11-12 de 21:22:39.750 a 22:07:29.319 CDMX. Duración total del job de 2,689,569 ms, equivalente a 44 min 49.569 s.

Forecast, tarea 645307661612018, terminó en SUCCESS en intento 0. Reporta 215 s de preparación, equivalentes a 3 min 35 s, y 2,474 s de ejecución, equivalentes a 41 min 14 s. Limpieza reportada de 0. Silver, Gold y Risk figuran SKIPPED / DISABLED por selección parcial.

Queda revisar la salida detallada para confirmar el estado de entrenamiento, el marcador de reutilización, los fallos de modelos, las métricas, la selección y el horizonte. La prueba posterior con entradas idénticas y el consumo del día 13 UTC siguen pendientes de validar.

### Entrenamiento inicial de Forecast 0.1.4 validado (2026-11-13 UTC, 2026-11-12 CDMX)

Se revisó la salida completa de la tarea 645307661612018, corrida 228027370044442, con logs_truncated = false y estado trained. El resumen reporta cero pronósticos fallidos, 677 estaciones consideradas y 38 ventanas omitidas por grano.

Se compararon diez campos con la salida de Forecast del día 11. Coinciden último día completo, ventanas, horizonte, cantidad de estaciones, muestreo, clases, ventanas omitidas, fallos, las 20 selecciones de modelo y los 28 valores publicados de metrics_all. El último día completo es 2026-10-30 y el horizonte cubre 2026-10-31–2026-12-11. La comparación usa los resúmenes publicados y sus métricas redondeadas.

trained_at es 2026-11-13T03:29:10.685026+00:00. La huella input_signature es 11ce6cc63eb4bfd3524e626932efe2d8a3caad758b73c59bee7493efde99018a. Ambas tablas de demanda tienen versión Delta 8 en source_versions. El cierre SUCCESS con failed_forecasts vacío indica que se completó la ruta del código que publica gold/forecast_run_state. Su lectura y uso se comprobarán en la próxima prueba de reutilización.

El programa reporta 2,295 s internos. La suma de tiempos de modelos es 2,125.9 s, con 1,693.3 s de ARIMA, equivalentes a 79.7 %. El mantenimiento de las cuatro tablas de resultados está confirmado en la salida. Los metadatos de Databricks registran 2,474 s de ejecución de tarea y 2,689.569 s totales del job.

Sigue ejecutar la misma solicitud de solo Forecast con entradas idénticas y comprobar reused, trained_at, huella, métricas, modelos y horizonte, junto con el tiempo y consumo. Para la atribución por día UTC, se propone realizarla el 2026-11-14 UTC, desde el 2026-11-13 a las 18:00 CDMX. El costo del primer entrenamiento del día 13 UTC y de la reutilización permanece pendiente de medición. Horario PAUSED.

### Prueba de reutilización de Forecast 0.1.4 solicitada (registro del 2026-11-15 CDMX)

Databricks respondió a la solicitud de solo Forecast del job 251286548500947. run_id y number_in_job son 885968942663404. El cuerpo local selecciona forecast y solicita STANDARD. La respuesta confirma la aceptación de la solicitud.

Quedan consultar el estado, el modo efectivo, las fechas UTC y el ID de la tarea, y revisar su salida detallada. La prueba debe comprobar reused, conservar trained_at 2026-11-13T03:29:10.685026+00:00, la huella de entrada, las métricas, los modelos y el horizonte de la referencia inicial. Duración, resultado, día UTC de ejecución y costo pendientes de confirmar con los metadatos y el reporte de consumo. Horario PAUSED.

### Prueba de reutilización de Forecast 0.1.4 terminada (2026-11-15)

La corrida 885968942663404 terminó en TERMINATED / SUCCESS, modo efectivo STANDARD y trigger ONE_TIME. Inicio a las 20:32:55.936 UTC y fin a las 20:38:53.867 UTC del 2026-11-15, equivalentes a 14:32:55.936–14:38:53.867 CDMX del mismo día. Duración total de 357,931 ms, equivalente a 5 min 57.931 s.

Forecast, tarea 1062381443076721, terminó en SUCCESS en intento 0. Reporta 185 s de preparación, equivalentes a 3 min 5 s, y 172 s de ejecución, equivalentes a 2 min 52 s. Limpieza de 0. Silver, Gold y Risk figuran SKIPPED / DISABLED por selección parcial.

Frente al entrenamiento inicial 228027370044442, la duración total pasó de 2,689.569 a 357.931 s, una reducción de 86.7 %. La ejecución de tarea pasó de 2,474 a 172 s, una reducción de 93.0 %. Estas cifras comparan tiempos reportados por Databricks. La validación de reused, trained_at, huella, métricas, modelos y horizonte queda pendiente de la salida detallada. El costo del día 15 UTC y el ahorro monetario siguen pendientes de medición. Horario PAUSED.

### Reutilización de Forecast 0.1.4 validada en Azure (2026-11-15)

La salida completa de Forecast 1062381443076721, corrida 885968942663404, confirma status = reused y logs_truncated = false. El resumen tiene cero pronósticos fallidos y model_seconds vacío. training_model_seconds coincide con los tiempos del entrenamiento inicial. El resultado confirma el uso del estado persistido por la ruta de reutilización.

Se compararon trece campos con la referencia del entrenamiento 228027370044442. Coinciden último día completo, ventanas, horizonte, estaciones, muestreo, clases, ventanas omitidas, fallos, selección, métricas publicadas, trained_at, input_signature y source_versions. Se conservan las 20 selecciones y los 28 valores publicados de métricas. La comparación corresponde a los resúmenes publicados. Ambas tablas de demanda siguen en versión Delta 8.

trained_at conserva 2026-11-13T03:29:10.685026+00:00 e input_signature conserva 11ce6cc63eb4bfd3524e626932efe2d8a3caad758b73c59bee7493efde99018a. run_at es 2026-11-15T20:38:25.884520+00:00. El último día completo sigue siendo 2026-10-30 y el horizonte sigue cubriendo 2026-10-31–2026-12-11.

| Tiempo medido | Entrenamiento inicial del 13 UTC | Reutilización del 15 UTC |
| --- | --- | --- |
| Interno del programa | 2,295 s | 25 s |
| Ejecución de tarea | 2,474 s | 172 s |
| Preparación de tarea | 215 s | 185 s |
| Total del job | 2,689.569 s | 357.931 s |

La reducción del tiempo interno es 98.9 %, la de ejecución de tarea 93.0 % y la del total del job 86.7 %. Quedan medir el costo del entrenamiento del día 13 UTC y de la reutilización del día 15 UTC, junto con el cargo pendiente de Risk del día 12. El siguiente paso es actualizar consumo y saldo para evaluar el presupuesto de operación de 5 USD mensuales. Horario PAUSED.

### Corte de costos del 2026-11-15 revisado

La salida de uso contiene 123 registros del 4 al 15 de noviembre UTC, con el día 15 parcial y un total de 6.644613 USD antes del crédito. Ya figura el cómputo de la validación Risk 87331392289278 del día 12, con 0.409106 DBU-hora y 0.192280 USD, y el del entrenamiento Forecast 228027370044442 del día 13, con 2.167162 DBU-hora y 1.018566 USD. La atribución usa el día UTC y la única corrida documentada en cada uno.

El día 15 parcial suma 0.031472 USD y todavía carece del registro de cómputo de la reutilización 885968942663404. Su salida reused y la reducción total de tiempo de 86.7 % están validadas. El ahorro monetario y la evaluación final del presupuesto de operación siguen pendientes de ese cargo.

Saldo estimado devuelto de 93.37 USD, contable y lote de 100.00 USD. Restar el consumo da 93.355387 USD, que redondea a 93.36 USD. Diferencia de 0.014613 USD frente al estimado, con causa pendiente de confirmar. Margen de arranque de 18.355387 USD, unos 18.36 USD. Horario PAUSED. Sigue actualizar el corte para medir cómputo del día 15 y volver a conciliar el saldo.

### Ahorro monetario de Forecast confirmado (2026-11-17)

El corte de uso contiene 144 registros del 4 al 17 de noviembre UTC, con el día 17 parcial y un total de 6.775758 USD antes del crédito. La reutilización Forecast 885968942663404 del día 15 registra 0.122725 DBU-hora y 0.057681 USD de cómputo. El entrenamiento 228027370044442 del día 13 registra 2.167162 DBU-hora y 1.018566 USD. Diferencia de 0.960885 USD y ahorro de cómputo de 94.3 % para entradas idénticas. La atribución usa el día UTC y la única corrida documentada en cada fecha.

Se conservan las 20 selecciones, los 28 valores publicados de métricas y el horizonte hasta 2026-12-11. El tiempo total había bajado de 2,689.569 a 357.931 s, una reducción de 86.7 %. Risk del día 12 conserva el costo de cómputo de 0.192280 USD.

Saldo estimado devuelto de 93.23 USD, contable y lote de 100.00 USD. Restar el consumo da 93.224242 USD. Diferencia de 0.005758 USD frente al estimado, con causa pendiente de confirmar. Margen de arranque de 18.224242 USD, unos 18.22 USD. El siguiente paso propuesto es medir una corrida completa Silver → Gold → Forecast → Risk con 0.1.4 y los datos acumulados, revisar salidas y costo para evaluar la operación semanal dentro de 5 USD mensuales. Horario PAUSED.

### Corrida completa con 0.1.4 solicitada (registro del 2026-11-17 CDMX)

Databricks aceptó la solicitud de corrida completa del job 251286548500947. run_id y number_in_job son 911577116136332. La solicitud indicada corresponde a Silver → Gold → Forecast → Risk y pide modo STANDARD.

Quedan consultar el estado, el modo efectivo, las fechas UTC y los IDs de las cuatro tareas, revisar sus salidas y registrar duración y costo. En Forecast se comprobará entrenamiento o reutilización según las entradas, junto con métricas, selección y horizonte. La medición completa permitirá evaluar el presupuesto de operación de 5 USD mensuales. Horario PAUSED.

### Corrida completa con 0.1.4 terminada (2026-11-17)

La corrida 911577116136332 terminó en TERMINATED / SUCCESS, modo efectivo STANDARD y trigger ONE_TIME. Inicio a las 17:34:11.393 UTC y fin a las 17:55:42.573 UTC del 2026-11-17, equivalentes a 11:34:11.393–11:55:42.573 CDMX. Duración total de 1,291,180 ms, equivalente a 21 min 31.180 s.

| Tarea | ID de tarea | Preparación | Ejecución | Limpieza |
| --- | --- | --- | --- | --- |
| Silver | 104852012174245 | 205 s | 406 s | 0 s |
| Gold | 422157319451402 | 2 s | 250 s | 0 s |
| Forecast | 312561596972164 | 1 s | 25 s | 0 s |
| Risk | 267392776243659 | 1 s | 398 s | 1 s |

Las cuatro tareas terminaron en SUCCESS, intento 0 y STANDARD. Quedan revisar sus salidas completas para confirmar conteos, conciliación, entrenamiento o reutilización de Forecast, métricas, horizonte, evaluación de Risk y rebalanceo. El costo de esta corrida del día 17 UTC sigue pendiente de consulta. La evaluación del presupuesto de operación se completará con resultados y consumo. Horario PAUSED.

### Salidas completas de 0.1.4 revisadas (2026-11-17)

Se revisaron las cuatro salidas de 911577116136332, todas con logs_truncated = false y SUCCESS. Silver incorporó febrero de 2025 con 1,745,620 viajes, cero duplicados y cero conversiones, y omitió 51 meses. El total conciliado por resultados reportados queda en 71,130,859 viajes. EC-03 queda resuelto para el mes en Azure. Silver registra cero errores y 44 avisos de GBFS, sin fotos rechazadas.

Gold pasa 260 chequeos sin diferencias, errores ni avisos. Cobertura de retiros de 1,566 días completos, 15 sin dato y 3 parciales. Demanda por hora y día conserva 23,020,224 y 959,176 filas. Disponibilidad y sistema por hora pasan a 400,107 y 38,325 filas.

Forecast confirma reused tras reconstruir Gold, con versiones de demanda 11, huella y trained_at originales, las mismas 20 selecciones y 28 valores publicados de métricas. Tiempo interno de 13 s y ejecución de tarea de 25 s. Se conserva el último día completo 2026-10-30 y horizonte hasta 2026-12-11. La carga de febrero de 2025 queda fuera del intervalo de series usado por este pronóstico, desde 2026-03-07.

Risk usa calibración hasta 2026-11-10, common_station_origin, 18 umbrales finitos y poblaciones iguales entre métodos en los seis grupos. Vaciado a 3 h con Forecast registra precisión/exhaustividad/F1/AP de 0.641/0.497/0.560/0.594, frente a 0.611/0.330/0.429/0.564 del ingenuo y 0.678/0.279/0.395/0.555 de stock. El plan al 2026-11-17 11:45 CDMX contiene 345 movimientos y 608 bicicletas, con 5 necesidades sin cubrir por 10 bicicletas y 51 sobrantes sin destino por 158 bicicletas.

El costo del día 17 UTC sigue pendiente. La proyección mensual incorporará que esta corrida cargó 1,745,620 viajes históricos y 1,053,412 filas nuevas de station_status. Duración total de 21 min 31.180 s, modo STANDARD y cuatro tareas en intento 0. Sigue consultar consumo y saldo para evaluar operación de 5 USD mensuales. Horario PAUSED.

### Actualización de uso y saldo del 2026-11-17

La nueva salida contiene 145 registros y suma 6.862520 USD antes del crédito, con el día 17 parcial. El día 17 suma 0.107614 USD de almacenamiento y operaciones y el cómputo serverless de la corrida 911577116136332 sigue pendiente de aparecer. El incremento frente al corte anterior es 0.086762 USD. La medición del cómputo de la reutilización del día 15 conserva 0.057681 USD y el ahorro verificado de 94.3 % frente al entrenamiento con entradas idénticas.

Saldo estimado de 93.22 USD, contable y lote de 100.00 USD. La resta del consumo da 93.137480 USD y la diferencia frente al estimado es 0.082520 USD, con causa pendiente de confirmar. Margen de arranque de 18.137480 USD, unos 18.14 USD.

Siguen pendientes el cargo de cómputo del día 17, la proyección mensual, la confirmación de CI y el despliegue actualizado de la Function. CI y despliegue se pueden verificar mientras se incorpora el cargo. Horario PAUSED.

### CI y workflow de despliegue revisados (2026-11-17)

Resultados de GitHub Actions para el commit 3af1cc8192af1f4a5d33cf30f5d5f0abd9e45564. CI 44148326330 figura completed / success y fue creado el 2026-11-17 a las 18:29:06 UTC, equivalente a 12:29:06 CDMX. El workflow de despliegue 44151235026 figura completed / success, creado a las 18:45:17 UTC, equivalente a 12:45:17 CDMX. Las fechas corresponden a creación de las ejecuciones.

Se verificó localmente que ese commit incluye los cambios 95bfb7e de respaldo de catálogos, 0e38e93 de corrección de Risk y 94126da de reutilización de Forecast. Su versión de paquete es 0.1.4. La validación de CI de ese código queda confirmada.

El workflow de despliegue tiene un trabajo function condicionado por la variable AZURE_DEPLOY y el resultado del evento. Queda consultar el detalle de la ejecución 44151235026 para comprobar el trabajo function y sus pasos de autenticación y publicación. Siguen pendientes el cómputo del día 17 UTC, la proyección mensual y la activación del horario semanal. Horario PAUSED.

Referencias de las ejecuciones: CI 44148326330 y workflow de despliegue 44151235026.

### Publicación de la Function 0.1.4 confirmada (2026-11-17)

El detalle de la ejecución 44151235026 confirma el trabajo function 134283925198 en completed / success para el commit 3af1cc8192af1f4a5d33cf30f5d5f0abd9e45564. Inicio el 2026-11-17 a las 18:51:51 UTC y fin a las 18:52:49 UTC, equivalentes a 12:51:51–12:52:49 CDMX. Duración del trabajo de 58 s.

| Paso | Estado | Intervalo UTC del 2026-11-17 |
| --- | --- | --- |
| Empaquetado de la Function | success | 18:52:15–18:52:16 |
| Autenticación OIDC con Azure | success | 18:52:16–18:52:19 |
| Publicación en Azure Functions | success | 18:52:19–18:52:46 |

Checkout, preparación de Python y pasos de cierre también terminaron en success. El empaquetador del proyecto copia src/ecobici del commit desplegado. Ese código tiene versión 0.1.4 e incluye el respaldo entre catálogos inglés y español. Quedan confirmados CI y la publicación actualizada de la Function.

Para cerrar el despliegue siguen pendientes registrar el cómputo de la corrida completa del día 17 UTC, evaluar la proyección de operación de 5 USD mensuales y activar el horario semanal mediante Terraform con esa evaluación. Horario PAUSED.

Evidencia: trabajo de publicación de la Function 134283925198, de la ejecución 44151235026.

### Costo completo y escenario mensual revisados (2026-11-18)

La corrida 911577116136332 registra 1.445381 DBU-hora y 0.679329 USD de cómputo, atribuidos por día UTC. Todos los productos del día 17 suman 0.798223 USD y el almacenamiento Databricks 0.003362 USD.

El adjunto contiene 147 registros y omite diez entradas del 4 de noviembre. Se recuperaron del corte completo anterior, por 1.207405 USD, verificando tres registros compartidos idénticos. Acumulado reconstruido de 157 registros y 7.575239 USD. Saldo estimado entregado de 92.44 USD, resta reconstruida de 92.424761 USD y diferencia de 0.015239 USD, causa pendiente de confirmar. Margen de arranque reconstruido de 17.424761 USD, unos 17.42 USD.

El escenario de 30 días con 4.33 jobs, todos los productos del día 17, el promedio de seis días sin cómputo para los días restantes y un incremento de entrenamiento de Forecast de 0.960885 USD proyecta 5.511815 USD. Sin ese entrenamiento proyecta 4.550930 USD. Un mes de 31 días con cinco jobs y el entrenamiento proyecta 6.060696 USD. Supuestos y cálculo en costos.md.

La corrida del día 17 incorporó el backfill de febrero de 2025. Se propone medir el ciclo con CSV ya cargados para precisar el costo recurrente y conservar el objetivo semanal. CI, Function y salidas están confirmados. Horario PAUSED.

### Medición del ciclo con CSV ya cargados solicitada (registro del 2026-11-18 CDMX)

Databricks aceptó una corrida completa del job 251286548500947, con run_id y number_in_job 808790569354204. El comando indicado solicita STANDARD y las cuatro tareas Silver → Gold → Forecast → Risk.

Quedan consultar estado, modo efectivo, fechas UTC e IDs de tareas. Las salidas permitirán comprobar los meses omitidos en Silver, el volumen nuevo de GBFS, la reutilización de Forecast y los resultados de Gold y Risk. Se compararán las cargas y el consumo con 911577116136332 para precisar la proyección semanal. Duración, resultado y costo pendientes. El día UTC de atribución se registrará con los metadatos. Horario PAUSED.

### Medición del ciclo completo terminada (2026-11-18)

La corrida 808790569354204 terminó en TERMINATED / SUCCESS, modo efectivo STANDARD y trigger ONE_TIME. Inicio a las 19:12:25.530 UTC y fin a las 19:33:15.854 UTC del 2026-11-18, equivalentes a 13:12:25.530–13:33:15.854 CDMX. Duración total de 1,250,324 ms, equivalente a 20 min 50.324 s.

| Tarea | ID de tarea | Preparación | Ejecución | Limpieza |
| --- | --- | --- | --- | --- |
| Silver | 612169079872961 | 325 s | 376 s | 0 s |
| Gold | 20821691325627 | 2 s | 109 s | 0 s |
| Forecast | 235143667356853 | 1 s | 197 s | 0 s |
| Risk | 838446675051182 | 2 s | 235 s | 0 s |

Las cuatro tareas terminaron en SUCCESS e intento 0. Queda revisar las salidas para comprobar los CSV omitidos en Silver, el volumen nuevo de GBFS, la conciliación Gold, el estado de entrenamiento o reutilización de Forecast y los resultados de Risk. La duración total fue 40.856 s menor que la corrida del día 17. El costo de la corrida del día 18 UTC sigue pendiente y se revisará junto con la carga efectivamente procesada para precisar la proyección semanal. Horario PAUSED.

### Salidas del ciclo con CSV omitidos revisadas (2026-11-18)

Las cuatro salidas de 808790569354204 están completas, con logs_truncated = false y SUCCESS. Silver reporta los 52 meses como skipped. station_status suma 3,284,127 filas, con 205,131 insertadas, cero actualizadas y ninguna foto rechazada. Dimensión con 5,173 versiones y 677 estaciones actuales. Silver registra cero errores y 47 avisos de GBFS.

Gold pasa 260 chequeos sin diferencias, restauraciones, errores ni avisos. Conserva 23,020,224 filas de demanda por hora, 959,176 por día y cobertura de retiros de 1,566 días completos, 15 sin dato y 3 parciales. Disponibilidad y sistema por hora registran 417,709 y 38,351 filas.

Forecast confirma reused con 26 s internos y 197 s de ejecución de tarea. Trece campos coinciden con el resumen del día 17. Entre ellos están las 20 selecciones y los 28 valores publicados de métricas, trained_at, huella y tiempos originales de modelos. Las versiones de demanda pasan de 11 a 14 con las mismas identidades. Horizonte hasta 2026-12-11.

Risk conserva calibración hasta 2026-11-10 y 18 umbrales finitos. Los seis grupos de prueba mantienen poblaciones iguales entre métodos. En vaciado a 3 h, Forecast registra precisión/exhaustividad/F1/AP de 0.684/0.505/0.581/0.637; ingenuo 0.655/0.331/0.440/0.608; stock 0.708/0.289/0.410/0.591. El plan al 2026-11-18 13:15 CDMX contiene 336 movimientos y 553 bicicletas, 42 necesidades sin cubrir por 66 bicicletas y 43 sobrantes sin destino con 119 bicicletas.

La medición confirma CSV omitidos y Forecast reutilizado. Incorporó 205,131 filas nuevas de GBFS frente a 1,053,412 en la corrida del día 17. El costo del día 18 UTC sigue pendiente. La comparación de costos y la proyección semanal incorporarán esa diferencia de carga. Horario PAUSED.


### Costo del ciclo del día 18 y saldo (consulta del 2026-11-19)

Consulta completa de la API de uso, guardada en JSON: 169 filas agrupadas del 2026-11-04 al 2026-11-19 UTC (el 19 parcial), total de **8.293477 USD**. El día 18 registra **1.260751 DBU-hora y 0.592553 USD** de cómputo, atribuidos a `808790569354204` como única corrida del día UTC; todos los productos del día suman **0.714856 USD**. Saldo estimado de **91.71 USD**, igual a la resta del consumo (91.706523); la diferencia del corte del 18 venía de la reconstrucción parcial. Bolsa de arranque restante: 16.706523 USD.

Frente a la corrida del 17, el ciclo sin CSV y con 205,131 filas de GBFS (contra 1,053,412) costó 0.086776 USD menos de cómputo (−12.8 %): la mayor parte del costo por corrida es fijo. El escenario mensual con la corrida del 18 da 4.19 USD sin reentrenar y 5.15 USD con un entrenamiento de Forecast en 30 días; con la del 17, 4.55 y 5.51 ([costos.md](costos.md#escenario-mensual-actualizado)). Un mes normal reentrena una vez, así que queda por encima de 5 USD. Horario PAUSED.

### Muestreo de Risk y job que se salta lo que no cambió: 0.1.5 preparada en local (2026-11-19)

Respuesta a la proyección del 2026-11-19, que daba un mes normal por encima de 5 USD. Decisiones del mismo día: la foto más cercana a cada marca de 15 min, un solo job semanal que se salta lo que no cambió y la lista de rebalanceo en la Function cada 15 min.

- **Risk:** una foto por estación y marca, la más cercana y, si empatan, la más temprana. Antes, con 3 fotos por marca desde el 2026-11-04, se usaba una al azar ([riesgo.md](riesgo.md#muestreo)).
- **Gold:** se salta si no cambian los viajes cargados, las estaciones ni su código, y publica `gold/gold_run_state` ([gold.md](gold.md#cuándo-se-salta-015-preparado-el-2026-11-19)).
- **Forecast:** reutiliza sin leer las series si la demanda no cambió de versión. Acepta una vez el estado de 0.1.4, sin reentrenar ([pronostico.md](pronostico.md#reutilización-sin-leer-las-series-015-preparada-el-2026-11-19)).
- **Lista en vivo:** Risk deja `gold/live_inputs/` y la Function, con el temporizador `risk_live` (`ECOBICI_RISK_SCHEDULE`, `45 */15 * * * *`), escribe `gold/live/` ([riesgo.md](riesgo.md#lista-en-vivo-015-preparada-el-2026-11-19)). La Function agrega numpy.
- **Infra:** variable `risk_live_schedule` y app setting `ECOBICI_RISK_SCHEDULE` en el stack `azure`. Wheel 0.1.5 para el stack `databricks`.

**Verificación local:**
- Ruff sin incidencias; host con 344 pruebas aprobadas y 10 omitidas.
- Contenedor con 402 aprobadas y 4 omitidas, en 13 min 41 s.
- Entre las nuevas:
  - fotos cada 5 min con señuelos, en dos órdenes, dan el mismo resultado que cada 15 min;
  - gold `skipped` con solo fotos nuevas y reconstruido con un mes nuevo;
  - Forecast reutiliza sin leer series;
  - la lista en vivo es igual a `rebalance_plan` del job en la marca `is_latest`.
- `terraform fmt -check` y `validate` en verde en los dos stacks.
- Wheel `ecobici_demand_azure-0.1.5-py3-none-any.whl`, 92,173 bytes, SHA256 `e3c212866fc32822ba7cff9d3dc6ca37017ae08cb97f876e1469d3f018cdce79`; sus 24 módulos son iguales al código fuente.

**No ejecutado en Azure:** ni el `apply` de los dos stacks ni el despliegue de la Function 0.1.5, ni ninguna corrida. El costo de la corrida ligera está sin medir. Horario PAUSED.

**Stack `azure` y Function 0.1.5 (2026-11-19):**
- Apply con 0 altas, 1 cambio y 0 bajas, en 42 s. La Function ganó `ECOBICI_RISK_SCHEDULE = "45 */15 * * * *"`, con el `AzureWebJobsStorage` de siempre.
  - El plan también quitó la etiqueta `hidden-link: /app-insights-resource-id`, que puso Azure y no Terraform. Es el enlace del portal; la telemetría entra por la cadena de conexión.
- Commit `eb9d93a`: CI `44605862641` en verde en 19 min 46 s. Despliegue `44609282824` en verde en 55 s, después del apply.
- Falta comprobar que la Function cargó los tres temporizadores y que el recolector sigue sin fallas.
- **Comprobado a las 20:45 UTC:**
  - `az functionapp function list` trae `gbfs_collector`, `risk_live` y `trips_fetcher`;
  - `gbfs_collector`: 12 ejecuciones en la hora previa a la consulta y 0 fallas;
  - la primera corrida de `risk_live` (20:45:45 UTC) terminó en `Succeeded`, en 4,632 ms. Leyó la foto `1795121093` (20:44:53 UTC), no encontró `gold/live_inputs` (404) y registró `no_inputs`, que es lo esperado antes de correr el job con 0.1.5.
- **Observaciones, sin cambios todavía:**
  - `latest_doc` lista todo `bronze/gbfs/station_status/` para hallar la última foto, en dos páginas y unos 3 s de los 4.6. Va a crecer con el histórico; basta listar el día UTC en curso.
  - El SDK de Azure deja en App Insights cada petición HTTP con sus encabezados, a nivel INFO, y eso suma a la ingesta (tope de 0.1 GB al día).

**Stack `databricks` con la wheel 0.1.5 y día A (2026-11-19):**
- Plan `tfplan-015` revisado: 1 alta y 1 baja (la wheel 0.1.4 se reemplaza por la 0.1.5 en `/Shared/ecobici/`) y 1 cambio (las dependencias del entorno del job `251286548500947`). El horario no cambia y el job sigue en PAUSED.
- Apply confirmado; su salida no se guardó.
- Corrida completa del día UTC A lanzada el 2026-11-19, pendiente de resultado.

### Día A con 0.1.5: corrida completa revisada (2026-11-19)

La corrida `1110891509493495` (job `251286548500947`) terminó en TERMINATED / SUCCESS, con modo efectivo STANDARD y trigger ONE_TIME. Fue de 20:56:55.852 a 21:20:19.440 UTC (14:56:55.852–15:20:19.440 CDMX): 1,403.588 s, o 23 min 23.588 s. Las cuatro tareas terminaron en SUCCESS, intento 0, con limpieza 0, y sus salidas están completas (`logs_truncated = false`).

| Tarea | ID de tarea | Preparación | Ejecución | Segundos internos | Día 18 (preparación/ejecución) |
| --- | --- | --- | --- | --- | --- |
| Silver | 582981144506910 | 185 s | 426 s | — | 325/376 s |
| Gold | 794901394392362 | 2 s | 309 s | 161 | 2/109 s |
| Forecast | 460791780180282 | 1 s | 33 s | 20 | 1/197 s |
| Risk | 169578252798958 | 1 s | 443 s | 259 | 2/235 s |

- **Silver:** los 52 meses `skipped`. `station_status` tiene 3,489,935 filas, con 205,808 insertadas, 0 actualizadas y ninguna foto rechazada. `dim_station` tiene 5,411 versiones y 677 estaciones vigentes. Contratos: 0 errores y 48 avisos (15 `missing_snapshots`, 9 `not_renting` y 24 `stale_reports`), 11 de ellos de `EC-06`. Sigue el aviso de ventana sin partición.
- **Gold:** `status = "built"`. Es la primera corrida con 0.1.5, sin estado previo, así que publica `gold_run_state`.
  - Conciliación: 260 chequeos, 0 diferencias, sin restauraciones ni incidencias.
  - Demanda: 23,020,224 filas por hora y 959,176 por día, iguales al día 18. Cobertura de 1,566 días `complete`, 15 `missing` y 3 `partial`.
  - Disponibilidad: 435,311 filas; sistema: 38,377.
- **Forecast:** `reused` con `reuse_check = "legacy_signature"`: aceptó el estado de 0.1.4 sin reentrenar.
  - `trained_at` sigue en 2026-11-13T03:29:10.685026Z, con las mismas 20 selecciones, el horizonte del 2026-10-31 al 2026-12-11 y 0 fallas. La demanda está en la versión 17 de las dos tablas.
  - La salida muestra la firma de 0.1.4 (`11ce6cc6…`). El estado se volvió a publicar con la firma nueva, pero eso no se ve en la salida (ver observaciones).
- **Risk:**
  - Calibración hasta el 2026-11-11, `common_station_origin` y 18 umbrales finitos. La alarma de vaciado a 3 h usa `min_precision` en los tres métodos: θ de 1.5 (`forecast`), 0.5 (`seasonal_naive`) y 1.5 (`stock`).
  - Orígenes: 607,579 de `forecast`, 607,579 del ingenuo y 1,074,487 de `stock`.
  - `live_inputs`: 670 estaciones, con `horizon_end = 2026-11-27`.

**Vaciado a 3 h en prueba** (219,545 orígenes, 83,478 positivos, 38.0 %):

| Método | Precisión | Exhaustividad | F1 | AP | Día 18 (P/E/F1/AP) |
| --- | --- | --- | --- | --- | --- |
| `forecast` | 0.708 | 0.520 | 0.600 | 0.661 | 0.684/0.505/0.581/0.637 |
| `seasonal_naive` | 0.667 | 0.410 | 0.508 | 0.632 | 0.655/0.331/0.440/0.608 |
| `stock` | 0.732 | 0.303 | 0.428 | 0.619 | 0.708/0.289/0.410/0.591 |

- **No es una comparación limpia del muestreo:** entre el día 18 y hoy también cambiaron el corte de calibración (del 10 al 11 de noviembre) y el periodo de prueba, que suma un día de fotos. La mejora no se atribuye solo al muestreo.
- **En AP, `forecast` le gana al ingenuo y a la foto sola en los seis grupos de prueba:**
  - vaciado: 0.518, 0.612 y 0.661 a 1, 2 y 3 h, contra 0.473, 0.575 y 0.632 del ingenuo;
  - llenado: 0.401, 0.433 y 0.443, contra 0.349, 0.387 y 0.403.
- **Eventos de una sola foto** en vaciado a 3 h: 32.5 % en calibración y 28.8 % en prueba.
- **Lista del job al 2026-11-19 15:00 CDMX:** 648 estaciones, 348 en alarma de vaciado (53.7 %) y 36 en alarma de llenado.
  - Movimientos: 397 `paired` con 735 bicis, 78 `unmet_need` con 121 y 12 `unplaced_surplus` con 27.
  - Es más alarma que en los cortes de mediodía (230 el 2026-11-11 a las 13:30); la causa no está verificada.

**Duración contra el día 18:** 153.264 s más.
- **Forecast:** bajó de 197 a 33 s.
- **Gold:** subió de 109 a 309 s. Esta vez reconstruyó y publicó su estado, pero la diferencia entre ejecución e internos (148 s) no está explicada.
- **Risk:** subió de 235 a 443 s, con la ventana del muestreo y la exportación de `live_inputs`.
- **Silver:** la preparación bajó de 325 a 185 s.

**Costo:** pendiente; el día 19 UTC queda completo mañana.

**Observaciones nuevas:** en la reutilización por firma de contenido o vieja, la salida conserva el `input_signature` guardado y no el nuevo. Se corrige junto con las dos observaciones de la Function.

**Lista en vivo en Azure (2026-11-19):**
- **Archivos de `gold/live_inputs/`:** un solo `part-00000-tid-7862673454308908225-…-c000.json`, con `_SUCCESS` y los marcadores `_started_<tid>` y `_committed_<tid>`. Esos marcadores son de las escrituras transaccionales de Databricks, y la Function los ignora porque solo lee `part-*.json`.
- **Ejecuciones de `risk_live`:** escribió `gold/live/plans/date=2026-11-19/1530.json.gz` y `1545.json.gz`, más `rebalance_plan_latest.json`.
- **La lista de las 15:45 CDMX:**
  - `status = "ok"`, entradas del corte de las 15:00, calculada a las 21:45:45 UTC;
  - 655 estaciones, 331 en alarma de vaciado y 27 de llenado;
  - 407 movimientos `paired` con 821 bicis, 99 `unmet_need` con 210 y 2 `unplaced_surplus` con 2.
- **Las 15 estaciones de diferencia con las 670 de las entradas** son las que no rentan, no reportan o no tienen tasas en la ventana.
- **Por revisar el día B:** si al sobrescribir `live_inputs` quedan archivos `part-*` de la corrida anterior. Si quedan, la Function detecta que mezclan corridas, registra `invalid_inputs` y conserva la lista anterior; no la arma mal.

### Día B con 0.1.5: corrida ligera (2026-11-20)

La corrida `893409356741861` terminó en TERMINATED / SUCCESS, con modo efectivo STANDARD y trigger ONE_TIME. Fue de 19:49:38.911 a 20:04:20.871 UTC (13:49:38.911–14:04:20.871 CDMX): 881.960 s, o 14 min 41.960 s. Son 368.364 s menos que el día 18 (−29.5 %) y 521.628 s menos que el día A. Las cuatro tareas terminaron en SUCCESS, intento 0 y limpieza 0.

| Tarea | ID de tarea | Preparación / ejecución | Día A | Día 18 |
| --- | --- | --- | --- | --- |
| Silver | 483035242235977 | 195 / 397 s | 185 / 426 s | 325 / 376 s |
| Gold | 880400226005042 | 2 / 22 s | 2 / 309 s | 2 / 109 s |
| Forecast | 802580351392703 | 1 / 22 s | 1 / 33 s | 1 / 197 s |
| Risk | 1067697257965747 | 2 / 237 s | 1 / 443 s | 2 / 235 s |

- **Salidas de las tareas:** las cuatro revisadas, completas (`logs_truncated = false`).
  - **Silver:** los 52 meses `skipped`. `station_status` tiene 3,673,402 filas, con 183,467 insertadas, 0 actualizadas y ninguna foto rechazada. `dim_station` tiene 5,647 versiones y 677 estaciones vigentes. Contratos: 0 errores y 49 avisos (15 `missing_snapshots`, 9 `not_renting` y 25 `stale_reports`), 11 de `EC-06`.
  - **Gold `skipped`**, por primera vez: `built_at` = 2026-11-19T21:09:34.773818Z (la corrida del día A) y 11 s internos. No escribió nada ni hizo `VACUUM`. Devuelve el resumen del día A: 260 chequeos sin diferencias, la demanda igual y la disponibilidad todavía en 435,311 filas, porque solo se actualiza cuando gold corre.
  - **Forecast:** `reused` con `reuse_check = "source_versions"`, por primera vez sin leer las series (9 s internos).
    - Mismo `trained_at` (2026-11-13T03:29:10.685026Z), versión 17 de las dos tablas de demanda, las mismas 20 selecciones y `metrics_all`.
    - `settings` y `code` (`2ec4f1de378e1a31`) guardados.
    - El `input_signature` es el nuevo (`7142dd0f…`), así que el día A sí volvió a publicar el estado con la firma de formato 2.
  - **Risk:**
    - Calibración hasta el 2026-11-11, igual que el día A, y los mismos 18 umbrales.
    - Orígenes: 645,491 de `forecast` y del ingenuo, y 1,112,743 de `stock`.
    - Vaciado a 3 h en prueba (250,110 orígenes y 98,318 positivos, 39.3 %), en precisión/exhaustividad/F1/AP: `forecast` 0.719/0.519/0.603/0.673, ingenuo 0.679/0.411/0.512/0.645 y `stock` 0.737/0.303/0.429/0.627.
    - `forecast` vuelve a tener la mejor AP en los seis grupos: vaciado 0.523, 0.622 y 0.673; llenado 0.405, 0.437 y 0.449.
    - Lista al 2026-11-20 14:00 CDMX: 634 estaciones, 247 en alarma de vaciado y 51 de llenado. Propone 315 movimientos `paired` con 619 bicis y 39 `unplaced_surplus` con 141.
    - `live_inputs`: 670 estaciones, con `horizon_end = 2026-11-28`.
  - **La lista del job y la en vivo a las 14:00 no son iguales** (634 contra 642 estaciones; 247 contra 258 en alarma), aunque tienen los mismos umbrales y tasas: usan fotos distintas. Silver terminó a las 13:59:31 CDMX, así que el job usó la foto más cercana que tenía (la de las 13:55), y la Function, la de las 14:00.
- **`live_inputs` después de sobrescribir:** quedó un solo `part-*.json`, el de esta corrida (`tid 3278466961029568115`), con `_SUCCESS`, `_started_` y `_committed_` de esa corrida, el `_committed_` de la anterior y un `_committed_vacuum…`. El archivo de la corrida anterior se borró, así que no hay riesgo de mezclar corridas.
- **Lista en vivo, del 19 a las 15:30 al 20 a las 14:00 CDMX:**
  - 24 planes el 19 (15:30 a 21:15) y 36 el 20 (05:15 a 14:00), sin huecos; de 21:30 a 05:00 no escribe nada.
  - La de las 14:00 del 20 (calculada a las 20:00:45 UTC, todavía con las entradas del día A): `ok`, 642 estaciones, 258 en alarma de vaciado y 47 de llenado. Propone 330 movimientos `paired` con 644 bicis y 37 `unplaced_surplus` con 124, sin `unmet_need`.

**Parche de la Function preparado en local (2026-11-20, sin wheel nueva):**
- `live_risk.latest_status` busca la última foto solo en el día UTC en curso y, si está vacío, en el anterior.
- La Function sube a WARNING el logger `azure`. La página "Azure SDK for Python logging" de learn.microsoft.com lo documenta para "all azure-* libraries"; no nombra el logger HTTP específico.
- No toca los módulos de las huellas de gold ni de Forecast.
- Host con 347 pruebas aprobadas y 10 omitidas; Ruff sin incidencias.
- La corrección de la firma en la salida de Forecast queda diferida: cambiaría la huella de Forecast y forzaría un entrenamiento.

### Costo del día A (consulta del 2026-11-20)

El 19 UTC registra **1.583832 DBU-hora y 0.744401 USD** de cómputo, atribuidos a `1110891509493495` como única corrida del día UTC. Todos los productos del día suman **0.872878 USD**. Son 0.151848 USD más que el día 18: gold se reconstruyó por última vez sin estado, y Risk tardó más.
- Acumulado: 9.175782 USD hasta el 20 (parcial). Saldo estimado de 90.82 USD, igual a la resta (90.824218); el contable y el lote siguen en 100.00 USD.
- La Function y Log Analytics siguen a 0 USD.
- Un medidor `NAT Gateway` de hasta 0.000001 USD al día aparece desde el 12. En la suscripción no hay ningún NAT gateway (`az resource list` vacío), y su origen no está verificado ([costos.md](costos.md#día-a-con-015-consulta-del-2026-11-20)).
- El costo del día B se consulta el 21.

**Parche de la Function desplegado:** commit `5553b37`, CI `44848656559` en verde (15 min 3 s) y despliegue `44850206115` en verde (1 min 10 s). La primera consulta a Log Analytics para verificarlo falló por la terminal: `$ws` estaba vacía y la URL quedó sin el workspace (`PathNotFoundError`). Pendiente de repetir.

### Parche verificado y costo del día B (2026-11-21)

**`risk_live` en Log Analytics** (últimas 24 h, en bloques de 6 h):

| Bloque UTC | Ejecuciones | Fallas | Mediana (ms) | Máximo (ms) | Trazas HTTP | Trazas totales |
| --- | --- | --- | --- | --- | --- | --- |
| 20, 18–24 h (antes del parche, bloque incompleto) | 21 | 0 | 3,530.6 | 25,931.6 | 1,674 | 6,655 |
| 21, 00–06 h (despliegue dentro del bloque) | 24 | 0 | 1,555.4 | 3,550.2 | 485 | 4,780 |
| 21, 06–12 h | 24 | 0 | 1,379.8 | 1,571.1 | 0 | 3,727 |
| 21, 12–18 h | 24 | 0 | 1,622.0 | 1,746.8 | 0 | 3,588 |

- **Duración:** después del parche, la mediana de `risk_live` queda en 1.4–1.6 s, contra 3.5 s en el bloque anterior y 4.6 s en su primera corrida.
- **Trazas:** las HTTP del SDK desaparecen desde el bloque de las 06 h, y las trazas por bloque bajan de 6,655 a unas 3,600.
- **Ejecuciones y fallas:** 0 fallas en todos los bloques. El primer bloque está incompleto porque la ventana de 24 h lo corta; no indica ejecuciones perdidas.
- **El máximo de 25.9 s del primer bloque** está antes del parche, y no está verificado si fue un arranque en frío.

**Costo del día B:** el 20 UTC registra **0.986475 DBU-hora y 0.463643 USD** de cómputo, atribuidos a `893409356741861` como única corrida del día UTC. Todos los productos del día suman **0.600312 USD**.
- Contra el día 18: −0.128910 USD de cómputo (−21.8 %); contra el día A: −0.280758 USD (−37.7 %).
- Acumulado: 9.768603 USD hasta el 21 (parcial).
- Escenario: 30 días en 4.93–5.05 USD y 31 días con 5 corridas en 5.34–5.48 USD ([costos.md](costos.md#día-b-y-escenario-mensual-con-015-consulta-del-2026-11-21)). Horario PAUSED hasta decidir.

### Decisión del horario y wheel 0.1.6 (2026-11-21)

Decisiones con el escenario del día B:
- **Quitar la pausa ya:** las corridas del 23 y el 30 de noviembre salen de la bolsa de arranque (15.23 USD). El tope de 5 USD al mes aplica desde el 2026-12-04.
- **Palanca:** quitar ARIMA del pronóstico diario ([pronostico.md](pronostico.md#arima-fuera-del-registro-diario-016-preparada-el-2026-11-21)).

Preparado en local:
- Wheel `ecobici_demand_azure-0.1.6-py3-none-any.whl`: 92,613 bytes, SHA256 `f75953eb32df38764fa6a67201a0ae73ca10e20ed7f13d8e9b3762cfafc57b2c`, con sus 24 módulos iguales al código fuente.
- El `terraform.tfvars` local apunta a la 0.1.6 y lleva `job_paused = false`.
- Falta aplicar el stack `databricks`, con una sola aplicación: reemplazo de la wheel, dependencias del job y horario `UNPAUSED`.

La primera corrida programada sería el lunes 2026-11-23 a las 07:00 CDMX (13:00 UTC), después de `trips_fetcher` (06:00 UTC). Va a reentrenar Forecast sin ARIMA: es la que mide el entrenamiento nuevo, y su costo se consulta el 24.

**Contenedor con 0.1.6 (2026-11-21):** 402 pruebas aprobadas, 4 omitidas y 2 fallidas, en 14 min 16 s.
- `test_windows_tables_and_row_counts` daba los conteos por hecho con 3 modelos diarios. El 6,888 obtenido es justo el esperado con 2 (ingenuo y ETS). La prueba ahora cuenta con `len(DAILY_MODELS)` y `len(HOURLY_MODELS)`.
- `test_forecast_starts_after_old_stock_cutoff` falló por memoria de la sesión local de Spark, al final de la suite ("Not enough memory to build and broadcast the table"). No toca los modelos diarios y pasó en la corrida completa del 2026-11-19.
- Las dos quedan por confirmar en el CI del push, porque Docker se apagó antes de repetirlas.

**0.1.6 en `main` (2026-11-22):**
- Commits `abd46f5` (docs) y `7ac8291` (código, pruebas y docs), en un solo push.
- CI `45070908771` en verde en 21 min 9 s, con la suite de Spark completa, incluidas las dos pruebas que fallaron en el contenedor. Despliegue de la Function `45072896084` en verde en 55 s.
- Plan `tfplan-016` del stack `databricks` revisado: 1 alta y 1 baja (la wheel 0.1.5 → 0.1.6) y 1 cambio en el job `251286548500947`: las dependencias del entorno y `pause_status` de `PAUSED` a `UNPAUSED`.
- Apply de `tfplan-016` confirmado el 2026-11-22. Horario del job: `pause_status = UNPAUSED`, `quartz_cron_expression = 0 0 7 ? * MON` y `timezone_id = America/Mexico_City`. **El horario semanal quedó activo.** La primera corrida programada es la del lunes 2026-11-23 a las 07:00 CDMX (13:00 UTC), y debe reentrenar Forecast sin ARIMA.

### Primera corrida programada (2026-11-23)

La corrida `905101712159588` (job `251286548500947`) es la primera con **trigger `PERIODIC`**: la disparó el horario semanal, no `run-now`. Terminó en TERMINATED / SUCCESS, con modo efectivo STANDARD. Fue de 13:00:05.744 a 13:32:50.781 UTC (07:00:05.744–07:32:50.781 CDMX): 1,965.037 s, o 32 min 45 s, 1,083 s más que el día B, porque debía reentrenar Forecast sin ARIMA. Las cuatro tareas terminaron en SUCCESS, intento 0 y limpieza 0, y sus salidas están completas (`logs_truncated = false`).

| Tarea | ID de tarea | Preparación / ejecución | Día B | Resultado |
| --- | --- | --- | --- | --- |
| Silver | 875129775323053 | 208 / 492 s | 195 / 397 s | 52 meses `skipped`; 524,675 fotos nuevas, 0 rechazadas |
| Gold | 1010657888462936 | 2 / 24 s | 2 / 22 s | `skipped` (12 s internos), con `built_at` del día A |
| Forecast | 1047340372522316 | 1 / 786 s | 1 / 22 s | `trained` sin ARIMA (590 s internos) |
| Risk | 503803921905049 | 1 / 447 s | 2 / 237 s | 18 umbrales finitos; calibración hasta el 2026-11-13 |

- **Silver:** `station_status` tiene 4,198,077 filas; `dim_station`, 6,110 versiones y 677 estaciones vigentes. Contratos: 0 errores y 53 avisos (15 `missing_snapshots`, 11 `not_renting` y 27 `stale_reports`), 11 de `EC-06`.
- **Forecast sin ARIMA:**
  - Reentrenó porque cambió la huella del código (`code = ab1325844fdcea62`), con la misma demanda: versión 17 y último día completo, el 2026-10-30.
  - **Tiempo de modelos:** 421.8 s, contra 2,125.9 s del entrenamiento del 13 (−80.2 %). ETS 140.4 s, ingenuo diario 3.9 s, y del grano hora: Croston 71.2, SBA 70.3, ingenuo 61.5 y TSB 74.5.
  - **Ejecución de la tarea:** 786 s, contra 2,474 s del 13 (−68.2 %).
  - **Selección:** ETS en las 10 combinaciones diarias y SBA en las 10 por hora, igual que antes.
  - **Métricas:** iguales a las del entrenamiento anterior para los modelos que siguen. MASE diaria de ETS 0.861 en retiros y 0.849 en llegadas, contra 1.141 y 1.126 del ingenuo, y le gana en 98.7 % y 99.3 % de las estaciones. Por hora, SBA 0.883 y 0.897.
  - **Horizonte y fallas:** del 2026-10-31 al 2026-12-11, con 0 fallas y 38 ventanas omitidas por grano.
  - **Por qué Risk no cambia:** solo usa el grano hora.
- **Risk:**
  - Calibración hasta el 2026-11-13. Orígenes: 743,046 de `forecast` y del ingenuo, y 1,211,194 de `stock`. Respecto del día B cambian tres umbrales: ingenuo de vaciado a 3 h, de 0.5 a 0.0; `forecast` de vaciado a 2 h, de 4.0 a 3.5; y `stock` de llenado a 1 h, de 2.5 a 3.5.
  - Vaciado a 3 h en prueba (283,334 orígenes y 105,395 positivos, 37.2 %), en precisión/exhaustividad/F1/AP: `forecast` 0.683/0.521/0.591/0.638, ingenuo 0.671/0.335/0.447/0.626 y `stock` 0.726/0.306/0.431/0.612.
  - `forecast` tiene la mejor AP en los seis grupos: vaciado 0.500, 0.589 y 0.638; llenado 0.369, 0.399 y 0.406.
  - Su precisión en prueba (0.683) queda debajo del 70 % que se pide en calibración.
  - Lista al 2026-11-23 07:00 CDMX: 571 estaciones, 225 en alarma de vaciado y 55 de llenado. Propone 396 movimientos `paired` con 1,108 bicis, 22 `unmet_need` con 63 y 13 `unplaced_surplus` con 81.
  - `live_inputs`: 670 estaciones, con `horizon_end = 2026-12-01`.
- **Costo:** el del día 23 se consulta el 24.

### Costo de la primera corrida programada (consulta del 2026-11-24)

El 23 UTC registra **1.848194 DBU-hora y 0.868651 USD** de cómputo, atribuidos a `905101712159588` como única corrida del día UTC. Todos los productos del día suman **1.014425 USD**.
- **El entrenamiento sin ARIMA** cuesta 0.405008 USD sobre la corrida ligera del día B (0.37 sin el efecto de las fotos extra), contra 0.960885 con ARIMA.
- **Acumulado:** 10.897716 USD. Saldo estimado de 89.10 USD, igual a la resta, y 14.102284 USD de arranque.
- **Escenario:** 4.45–4.56 USD en meses de 4 lunes y 5.05–5.18 en meses de 5 lunes ([costos.md](costos.md#primera-corrida-programada-y-escenario-sin-arima-consulta-del-2026-11-24)).

### 0.1.7 preparada en local: Risk por hora del día (2026-11-24)

Decisión: cerrar antes de la exportación para Power BI solo el pendiente de la alarma por hora. Los demás quedan donde estaban: el recolector a 15 min el 2026-12-04, el costo de diciembre, el CSV de noviembre, la firma de Forecast y el tiempo fuera de las tareas.
- **Cambio:** tabla `gold/risk_evaluation_hour` y las claves `alarm_empty_3h` y `empty_3h_by_hour` en la salida de Risk ([riesgo.md](riesgo.md#evaluación-por-hora-del-día-017-preparada-el-2026-11-24)).
- **Huellas:** no cambian las de gold ni de Forecast. La corrida del lunes 2026-11-30 debe dar gold `skipped` y Forecast `source_versions`.
- **Wheel:** `ecobici_demand_azure-0.1.7-py3-none-any.whl`, 92,283 bytes, SHA256 `67c721645b65859c076dffc4a9e52b8c412e41c152a3301994df849a1ee2fe97`, con sus 24 módulos iguales al código fuente. El `terraform.tfvars` local ya apunta a ella.
- **Pruebas:** host con 347 aprobadas y 10 omitidas; Ruff sin incidencias. En el contenedor, las 17 pruebas de Risk con Spark/Delta pasan en 1 min 52 s, incluidas la nueva de la suma por hora y la de fotos cada 5 min.
- **En `main`:** commit `8f0e71e`. Plan `tfplan-017` revisado: 1 alta y 1 baja (la wheel 0.1.6 → 0.1.7) y 1 cambio en las dependencias del job `251286548500947`. El horario no cambia: sigue `UNPAUSED`.
- **Desplegada el 2026-11-25:** CI `45502882209` en verde en 19 min 53 s, con la suite de Spark completa, y despliegue de la Function `45505885685` en verde en 1 min 8 s. Apply de `tfplan-017`: 1 alta, 1 cambio y 1 baja; la wheel anterior se borró en 5 s, la nueva se creó en 2 s y el job se actualizó en 1 s. Ruta `/Workspace/Shared/ecobici/ecobici_demand_azure-0.1.7-py3-none-any.whl`. La primera corrida con 0.1.7 es la programada del lunes 2026-11-30.

### Exportación para Power BI: 0.1.8 preparada en local (2026-11-25)

Decisiones del mismo día:
- un contenedor aparte, `powerbi`, porque el conector de ADLS Gen2 de Power BI Desktop solo acepta la ruta de un contenedor;
- se versiona la plantilla `.pbit`, sin datos;
- el README final queda listo para publicar;
- el reporte muestra la lista semanal del job.

**Cambios:**
- `spark_jobs/export.py` (entrada `ecobici-export`): 13 tablas más `export_manifest`, en un solo Parquet por carpeta y sin `timestamp_ntz`, y un bloque `findings` para el README ([powerbi.md](powerbi.md)).
- Terraform:
  - en el stack `azure`, el contenedor `powerbi` y el output `powerbi_uri`;
  - en el stack `databricks`, la external location `ecobici-powerbi` y la tarea `export` después de `risk`.
- `.pbix` en `.gitignore`.

**Verificación local:**
- host con 346 pruebas aprobadas y 11 omitidas; Ruff sin incidencias;
- contenedor con 412 aprobadas y 4 omitidas, en 16 min 20 s, incluidas las 7 de `tests/spark/test_export.py`;
- `terraform fmt -check` y `validate` en verde en los dos stacks.

**Corrida real sobre `data/lake`** (Risk en local para crear `risk_evaluation_hour`, y luego la exportación):
- 94 s internos y un solo `.parquet` por carpeta;
- de 10 KB (`export_manifest`) a 4.7 MB (`demand_day`, 938,265 filas);
- 94,640 filas en `demand_profile`, 132,496 en `forecast_daily` y 617 en `risk_latest`;
- pandas lee los archivos con fechas como fecha, enteros como enteros y los acentos bien.
- Las cifras de `findings` del lake local no van al README; el README usa las de Azure.

**Wheel 0.1.8:** 96,983 bytes, SHA256 `23fc8192c142d1c47469a60bcf055e35f4f5fd263dc66d53b56a5796b873b09e`, con sus 25 módulos iguales al código fuente y la entrada `ecobici-export`. El `terraform.tfvars` local ya apunta a ella.

**No cambian las huellas de gold ni de Forecast:** la siguiente corrida da gold `skipped` y Forecast `source_versions`.

**0.1.8 en `main` y planes revisados (2026-11-25):**
- CI `45699826615` en verde en 21 min 3 s; despliegue de la Function `45703136370` en verde en 1 min 4 s.
- `tfplan-powerbi` (stack `azure`): 1 alta (el contenedor `powerbi`) y 1 cambio, el `AzureWebJobsStorage` de siempre en la Function. Output `powerbi_uri = abfss://powerbi@stecobicilakexxxxx.dfs.core.windows.net`.
- `tfplan-018` (stack `databricks`): 2 altas, 1 cambio y 1 baja.
  - Altas: la external location `ecobici-powerbi` y la wheel 0.1.8, que reemplaza a la 0.1.7.
  - Cambio: el job, en el mismo lugar.
  - El proveedor trata las tareas como una lista ordenada por `task_key`. Al entrar `export` primero, el plan muestra cada bloque "corrido" una posición (forecast → export, gold → forecast, …) y `silver` como nueva. El resultado son las mismas cuatro tareas con sus dependencias, más `export` después de `risk`, con el mismo id de job y el horario sin cambios.
- **Applies del 2026-11-25:**
  - `tfplan-powerbi`: 1 alta y 1 cambio; el contenedor `powerbi` se creó en 14 s y la Function se modificó en 32 s.
  - `tfplan-018`: 2 altas, 1 cambio y 1 baja; la external location `ecobici-powerbi` se creó en 5 s, sin error de validación; la wheel 0.1.7 se borró en 5 s y la 0.1.8 se creó en 1 s; el job se actualizó en 2 s.
  - Ruta `/Workspace/Shared/ecobici/ecobici_demand_azure-0.1.8-py3-none-any.whl`.
  - La primera corrida con la tarea `export` es la programada del lunes 2026-11-30.
- **Tareas del job después del apply** (`databricks jobs get`): `export` después de `risk`, `forecast` después de `gold`, `gold` después de `silver`, `risk` después de `forecast` y `silver` sin dependencias. Es la cadena silver → gold → forecast → risk → export.

### Primera corrida con la tarea `export` (2026-11-30)

La corrida programada `987639220708536` (trigger `PERIODIC`) terminó en SUCCESS, en STANDARD. Fue de 13:00:02.592 a 13:26:47.328 UTC (07:00:02–07:26:47 CDMX): 1,604.736 s, o 26 min 45 s. Las cinco tareas terminaron en SUCCESS, intento 0, y sus salidas están completas (`logs_truncated = false`).

| Tarea | ID de tarea | Preparación / ejecución | Segundos internos | Resultado |
| --- | --- | --- | --- | --- |
| Silver | 377668558696793 | 199 / 466 s | — | 52 meses `skipped`; 1,347,230 fotos nuevas (una semana a 5 min), 0 rechazadas |
| Gold | 16472408795844 | 1 / 24 s | 11 | `skipped`, con `built_at` del día A |
| Forecast | 1001573940437455 | 2 / 188 s | 20 | `reused` con `source_versions`; `trained_at` del 2026-11-23 |
| Risk | 177873865109508 | 1 / 486 s | 318 | calibración hasta el 2026-11-17; 18 umbrales finitos |
| Export | 734504921969218 | 2 / 231 s | 49 | 14 tablas en `powerbi` |

- **Silver:** `station_status` tiene 5,545,307 filas; `dim_station`, 7,721 versiones y 677 estaciones vigentes. Contratos: 0 errores y 65 avisos (15 `missing_snapshots`, 18 `not_renting` y 32 `stale_reports`), 11 de `EC-06`.
- **Export:**
  - filas: `stations` 677, `demand_day` 959,176, `demand_profile` 94,640, `system_hour` 38,377, `forecast_metrics` 60, `demand_class` 1,354, `forecast_daily` 131,320, `risk_latest` 562, `rebalance_plan` 353, `risk_evaluation` 180, `risk_evaluation_hour` 102, `feed_quality_day` 47, `contract_incidents` 71 y `export_manifest` 13;
  - corte de Risk: 2026-11-30 07:00; último día completo: 2026-10-30;
  - en el contenedor `powerbi`, cada carpeta tiene un solo `part-…snappy.parquet`, más `_SUCCESS`, `_started_*` y `_committed_*`.
- **Tiempo fuera del trabajo:** Forecast (188 s de ejecución contra 20 internos), Risk (486 contra 318) y Export (231 contra 49) tuvieron otra vez unos 170 s fuera de su propio código. Es el mismo fenómeno que los 148 s de gold del día A, así que no es propio de gold. Causa sin verificar; sigue en Pendientes.
- **Costo (consulta del 2026-12-02, con la API de consultas de Cost Management):**
  - 1.691991 DBU-hora y 0.795236 USD de cómputo; 0.967984 USD todo el día;
  - son 0.331593 USD (+71.5 %) más que el día B, con una semana de fotos a 5 min y la tarea `export`;
  - el costo de `export` no se separa: repartido por tiempo serían unos 0.13 USD (estimación).
  - El detalle, el saldo y el escenario están en [costos.md](costos.md).
  - Desde esta consulta, `tools/azure_usage.py` usa esa API: la de uso devolvía solo el mes en curso.

### Corrida con el CSV de noviembre (2026-12-07)

La corrida programada `351462535172268` (trigger `PERIODIC`) terminó en SUCCESS, en STANDARD. Fue de 13:00:01 a 13:37:22 UTC (07:00:01–07:37:22 CDMX): 2,240.363 s, o 37 min 20 s. Las cinco tareas terminaron en SUCCESS, intento 0. Es la primera corrida con el recolector a 15 min (desde el 2026-12-05).

| Tarea | ID de tarea | Preparación / ejecución | Segundos internos | Resultado |
| --- | --- | --- | --- | --- |
| Silver | 383148033755434 | 218 / 549 s | — | 2026-11 `loaded` con 1,412,694 viajes y los otros 52 meses `skipped`; 1,033,782 fotos nuevas, 0 rechazadas |
| Gold | 657416821075082 | 1 / 263 s | 140 | `built`, del 2022-07-01 al 2026-11-30; 265 chequeos y 0 diferencias |
| Forecast | 588531076659901 | 2 / 766 s | 620 | `trained`; último día completo, 2026-11-29 |
| Risk | 226580897600276 | 2 / 275 s | 264 | calibración hasta el 2026-12-03; 18 umbrales finitos |
| Export | 378633892577317 | 2 / 157 s | 50 | 14 tablas en `powerbi`; `findings` del 2026-10-05 al 2026-11-29 |

- **Silver:**
  - el CSV de noviembre (`public_data_web_2026-11.csv`, sha256 `236e56d1…`) se cargó con 1,412,694 viajes leídos y escritos, 0 duplicados y 0 mitades convertidas. El total que concilian los resultados reportados queda en 72,543,553 viajes, sin un conteo directo de la tabla;
  - `station_status` tiene 6,579,089 filas; `dim_station`, 9,436 versiones, 678 estaciones y 677 vigentes;
  - contratos: 0 errores y 74 avisos (17 `missing_snapshots`, 19 `not_renting` y 38 `stale_reports`), 11 de `EC-06`. Sigue el aviso de ventana sin partición.
- **Gold:** `demand_station_hour` 23,511,456 filas, `demand_station_day` 979,644, `availability_station_hour` 722,361 y `system_hour` 38,888. Días de retiros: 1,596 `complete`, 15 `missing` y 3 `partial` (30 `complete` más que el 2026-11-17). 702 estaciones en los viajes y 677 en `dim_station`; las llaves siguen igual (677 por `short_name`, 552 por `station_id`, 550 a otra estación). 3,071 retiros fuera de rango, sin incidencias.
- **Export:**
  - filas: `stations` 677, `demand_day` 979,644, `demand_profile` 94,780, `system_hour` 38,888, `forecast_metrics` 60, `demand_class` 1,354, `forecast_daily` 132,300, `risk_latest` 588, `rebalance_plan` 309, `risk_evaluation` 180, `risk_evaluation_hour` 102, `feed_quality_day` 54, `contract_incidents` 80 y `export_manifest` 13;
  - `findings` (8 semanas del 2026-10-05 al 2026-11-29): 55,286.9 retiros diarios entre semana y 35,342.1 en fin de semana; hora pico el martes a las 17 h (5,219.4 retiros); 24 % de estación-horas de servicio sin retiros; la estación con más retiros es `271-272` (16,781); la proporción vacía del feed llega a 21.1 % a las 18 y 19 h;
  - retiros por año: 2,179,527 en 2022 (desde julio), 12,177,609 en 2023, 21,158,515 en 2024, 20,134,885 en 2025 y 16,889,933 en 2026 (hasta noviembre).
- **Forecast** reentrenó porque cambió la demanda. El detalle está en [pronostico.md](pronostico.md).
- **Risk:** la ventana de evaluación quedó en una semana y la prueba cayó en viernes a domingo; la precisión de la alarma en prueba bajó a 0.504. El detalle está en [riesgo.md](riesgo.md).
- **Lista al 2026-12-07 07:00:** 588 estaciones, 169 en alarma de vaciado y 82 de llenado; 250 movimientos `paired` con 642 bicis, 0 `unmet_need` y 59 `unplaced_surplus` con 285 bicis.
- **Costo (consulta del 2026-12-08):**
  - 2.564399 DBU-hora y 1.205268 USD de cómputo; 1.396583 USD todo el día;
  - 0.410032 USD más de cómputo que el 30 (+51.6 %), por el CSV del mes, gold reconstruido y Forecast reentrenado;
  - el arranque cerró en 12.309838 USD (del 3 de noviembre al 3 de diciembre). Saldo estimado de 86.13 USD, igual a la resta;
  - el detalle y el umbral de la corrida ligera están en [costos.md](costos.md).

### 0.1.9 preparada en local: pronóstico vigente en Risk (2026-12-07)

Decisión del mismo día, por la caída de precisión de la corrida del 7. El diseño está en [riesgo.md](riesgo.md#pronóstico-vigente-019-preparada-el-2026-12-07).
- **Cambios:**
  - Risk copia cada `forecast_next` nuevo a `gold/forecast_issues` y evalúa cada origen con el pronóstico vigente ese día;
  - la ventana de evaluación es de 28 días (`--eval-days`);
  - Forecast y gold no cambian ni su huella, así que no reentrena ni reconstruye.
- **Verificado en local:** host con 350 pruebas aprobadas y 11 omitidas, y Ruff sin incidencias. En el contenedor, las 20 pruebas de Risk aprobadas (17 anteriores y 3 nuevas) en 2 min 46 s.
- **Wheel 0.1.9:** SHA256 `2847b9e8daf3fcd5860930d2fb78e83e220b5308415330d552c64662c414e6bf`; `terraform.tfvars` local ya apunta a ella. Si las pruebas del contenedor piden cambios, se vuelve a construir.
- **Desplegada el 2026-12-08:**
  - commit `0f3f14e`, ya en `origin/main`;
  - `tfplan-019`: 1 alta, 1 cambio y 1 baja. La wheel 0.1.8 se borró en 5 s, la 0.1.9 se creó en 1 s y el job `251286548500947` se actualizó en 1 s. El plan solo cambiaba las dependencias del entorno del job: el horario, la pausa, el tope y las tareas quedaron igual;
  - ruta `/Workspace/Shared/ecobici/ecobici_demand_azure-0.1.9-py3-none-any.whl`;
  - CI `47967987982` en verde (18 min 12 s, con la suite de Spark) y despliegue de la Function `47970474115` en verde (1 min 14 s);
  - la primera corrida con 0.1.9 es la programada del 2026-12-14.

### Recolector a 15 min revisado y 0.1.10 preparada en local: registro vacío del feed (2026-12-08)

**Revisión del recolector** (listado de bronze del 1 al 8 de diciembre; detalle en [recolector_gbfs.md](recolector_gbfs.md#recolector-a-15-min-y-registro-vacío-revisión-del-2026-12-08)):
- el cambio a 15 min quedó a las 04:15 UTC del 5, y desde ahí no falta ninguna ejecución;
- 79 fotos rechazadas: 33 por el ±1 de siempre y 46 por el **registro vacío** del feed (`EC-15`): una estación con los cuatro conteos en 0 y `last_reported` del 1970-01-02;
- la estación 518 (`short_name` 691) lo mandó del 7 a las 23:15 al 8 a las 10:15 UTC, y tiró 45 fotos seguidas: 11 h sin fotos válidas, unas 7 en horario de servicio;
- los 4 rechazos de la 389 del 27 de octubre eran el mismo caso, no un cambio de capacidad;
- 2 fotos de la 537 del 30 de octubre sí entraron a silver, porque la capacidad publicada a esa hora también era 0.

**0.1.10** (decisión del mismo día):
- **Recolector:** no valida contra la capacidad una estación con el registro vacío; guarda la foto y la cuenta en el detalle del resultado.
- **Silver:** no guarda esas filas, así que la estación queda sin observación y no como vacía. Borra las que ya tenía, y el resumen trae `placeholder_rows` y `placeholder_rows_deleted`. Los contratos no las validan ni las cuentan en las demás métricas.
- **`ecobici gbfs-recover`:** revalida los rechazados con la regla nueva y la capacidad vigente a su hora (o la publicada hasta 120 s después), y guarda en bronze los que ahora pasan. Con `--dry-run` solo muestra qué haría.
- **Docs:** `EC-15` en [errores_conocidos.md](errores_conocidos.md), la corrección de la 389 en [recolector_gbfs.md](recolector_gbfs.md), y [silver.md](silver.md) y [contratos.md](contratos.md).
- **Sin cambios en Risk, gold ni Forecast,** ni en sus huellas: no reconstruye ni reentrena. Risk deja de ver vaciados falsos en las fotos futuras, que no filtraba por `is_stale`. La lista en vivo ya saltaba estas estaciones.

**Verificado en local:**
- host con 364 pruebas aprobadas y 11 omitidas, y Ruff sin incidencias;
- contenedor con las 26 de silver y contratos aprobadas en 5 min 49 s, y las 37 de gold, Risk y export en 7 min 45 s;
- vista previa de `gbfs-recover` sobre el lake local: de los 10 rechazos de octubre, recupera los 4 de la 389 y deja los 6 del ±1.

**Wheel 0.1.10:** SHA256 `a298bdc5a5cf85a6b0bc062e4233083989c25888390bb04d039189c9492ba39d`. El `terraform.tfvars` local ya apunta a ella.

**Despliegue:**
- commit `4ad7fc9`, ya en `origin/main`. CI `48150667368` en verde (24 min 36 s) y despliegue de la Function `48155446733` en verde (1 min 56 s): el recolector de Azure ya aplica la regla;
- `tfplan-0110` revisado: 1 alta, 1 cambio y 1 baja. Solo cambian la wheel (0.1.9 → 0.1.10) y las dependencias del job;
- **vista previa de `gbfs-recover` en Azure** (`--dry-run`, 2026-12-08): **562 fotos rechazadas** en bronze; **451 pasan** con la regla nueva (todas con una sola estación con el registro vacío) y 111 siguen rechazadas (todas por el ±1 en 2 estaciones). Por mes de descarga:

| Mes | Pasan | Siguen rechazadas | Días con fotos que pasan |
| --- | --- | --- | --- |
| 2026-10 | 4 | 6 | el 27 (la 389) |
| 2026-11 | **403** | 70 | el 5 (74), el 6 (191), el 14 (37) y el 15 (101), con fotos cada 5 min |
| 2026-12 | 44 | 35 | el 5 (1), el 7 (3) y el 8 (40) |

  - Diciembre da lo esperado: las 46 del registro vacío, menos 2 de la 518 que además traen un ±1.
  - **Noviembre no se había revisado:** silver de Azure no tiene esas 403 fotos. A 5 min, son unas 34 h repartidas en 4 días. Las estaciones de noviembre no se identificaron, porque la vista previa no las nombra.
  - Las 4 de octubre son las de la 389, igual que en el lake local.
- **Apply de `tfplan-0110`:** 1 alta, 1 cambio y 1 baja. La wheel 0.1.9 se borró en 6 s, la 0.1.10 se creó en 1 s y el job `251286548500947` se actualizó en 3 s. Ruta: `/Workspace/Shared/ecobici/ecobici_demand_azure-0.1.10-py3-none-any.whl`.
- **Recuperación** (`gbfs-recover`, 2026-12-08, unos 25 min después de la vista previa):
  - 563 rechazadas: **451 `written`** y 112 `still_rejected`;
  - las 562 de la vista previa dieron lo mismo, foto por foto, con las mismas rutas en bronze (451 distintas);
  - la rechazada nueva es del 8 a las 21:15 UTC, por un ±1 en 2 estaciones, ya con la Function nueva.
- **En silver:** la corrida del 2026-12-14 insertó las 451 fotos y borró 380 filas con el registro vacío (siguiente sección).

### Primera corrida con 0.1.9 y 0.1.10 (2026-12-14)

La corrida programada `849166349368685` (trigger `PERIODIC`) terminó en SUCCESS, en STANDARD. Fue de 13:00:02.668 a 13:17:59.396 UTC (07:00:02–07:17:59 CDMX): 1,076.728 s, o 17 min 57 s. Son 32.9 % menos que la corrida ligera del 30 de noviembre (26 min 45 s). Las cinco tareas terminaron en SUCCESS, intento 0, y sus salidas están completas (`logs_truncated = false`).

| Tarea | ID de tarea | Preparación / ejecución | Segundos internos | Resultado |
| --- | --- | --- | --- | --- |
| Silver | 1052900876400939 | 188 / 549 s | — | 53 meses `skipped`; 718,221 filas nuevas en `station_status`, 0 fotos rechazadas |
| Gold | 74444481106943 | 2 / 23 s | 12 | `skipped`, con `built_at` del 2026-12-07 |
| Forecast | 1107015278968688 | 2 / 23 s | 10 | `reused` con `source_versions`; `trained_at` del 2026-12-07 |
| Risk | 251849246938598 | 1 / 237 s | 224 | primer pronóstico guardado en `forecast_issues`; calibración hasta el 2026-12-05; 18 umbrales finitos |
| Export | 1066309700864471 | 2 / 44 s | 31 | 14 tablas en `powerbi` |

**Silver:**
- **Tablas:**
  - `station_status` tiene 7,296,930 filas (6,579,089 el 7 de diciembre);
  - `dim_station` tiene 10,401 versiones, 678 estaciones y 677 vigentes.
- **Contratos:** 0 errores y 84 avisos (20 `missing_snapshots`, 21 `not_renting` y 43 `stale_reports`), 11 de ellos de `EC-06`. Sigue el aviso de ventana sin partición.
- **Las 451 fotos recuperadas entraron.** Los conteos cuadran así:
  - las 718,221 filas insertadas más las 753 con el registro vacío que no entraron suman 718,974. Son exactamente 1,062 fotos × 677 estaciones;
  - de esas 1,062 fotos, 451 son las recuperadas y 611 son de la semana;
  - entre las dos corridas hay unas 672 marcas de 15 min. 45 de las que faltan son de la 518 y ya cuentan entre las recuperadas. Las demás faltantes no se revisaron.
- **Registro vacío:**
  - `placeholder_rows` = 1,133. Son todas las filas así en bronze: las 753 de las fotos nuevas más las 380 que ya estaban en silver.
  - **`placeholder_rows_deleted` reporta 0, pero se borraron 380 filas:** 6,579,089 + 718,221 − 7,296,930 = 380. La cuenta se confirma con la de las fotos de arriba.
  - **De dónde venían:** en el lake local solo estaban las 2 de la 537 del 30 de octubre. Las otras 378 vienen de fotos de Azure, guardadas porque cuadraban: la capacidad publicada a esa hora también era 0, o la estación no tenía capacidad conocida. Cuál de los dos casos no se verificó.
  - **Por día de la foto,** según los vectores de borrado del commit: 2 del 30 de octubre, 82 del 10 de noviembre, 283 del 28, 8 del 29, 1 del 4 de diciembre y 4 del 5.
  - **Ya no quedan en silver,** y no pueden volver a entrar.
  - **Por qué el contador dio 0:** `delete_placeholders` lee el último commit del historial, y devuelve 0 si no es un `DELETE` o si no trae `numDeletedRows`. Lo que pasó se confirmó con el historial de la tabla (al final de la sección de 0.1.11): el último commit era un `OPTIMIZE` de la compactación automática.
  - **Desde ahora el contador siempre da 0,** porque ya no hay nada que borrar. Se corrige en 0.1.11 (siguiente sección).

**Gold y Forecast:**
- **Gold** se saltó: no hay CSV nuevo. Conserva 265 chequeos con 0 diferencias.
- **Forecast** reutilizó el entrenamiento: firma `26476ce6…`, demanda en la versión 20, y las mismas selecciones y métricas que el 7. `forecast_next` va del 2026-11-30 al 2027-01-10.

**Risk:**
- **Primer pronóstico guardado:** el del 2026-12-07 13:29:25 UTC.
  - 273,378 orígenes lo usan como vigente (del 7 al 13 de diciembre) y 272,707 como respaldo (del 30 de noviembre al 6 de diciembre).
- **Ventana de 28 días:** del 16 de noviembre al 14 de diciembre.
- **Precisión de la alarma de vaciado a 3 h en prueba:** 0.585 con `forecast`. Era 0.504 el 7, y sigue debajo de 0.70 en los tres métodos. El detalle está en [riesgo.md](riesgo.md#primera-corrida-con-el-pronóstico-vigente-2026-12-14).
- **Lista al 2026-12-14 07:00:**
  - 591 estaciones, 143 en alarma de vaciado y 77 de llenado;
  - 192 movimientos `paired` con 491 bicis, 0 `unmet_need` y 69 `unplaced_surplus` con 441 bicis;
  - `live_inputs` tiene 675 estaciones y vale hasta el 2026-12-22.

**Export:**
- **Filas:** `stations` 677, `demand_day` 979,644, `demand_profile` 94,780, `system_hour` 38,888, `forecast_metrics` 60, `demand_class` 1,354, `forecast_daily` 132,300, `risk_latest` 591, `rebalance_plan` 261, `risk_evaluation` 180, `risk_evaluation_hour` 102, `feed_quality_day` 61, `contract_incidents` 90 y `export_manifest` 13.
- **Corte:** Risk al 2026-12-14 07:00. Los `findings` son los del 7, porque el último día completo sigue siendo el 2026-11-29.

**Tiempo fuera del código:**
- **Hoy:** de 11 a 13 s por tarea en gold, Forecast, Risk y Export (ejecución menos segundos internos).
- **Antes:** unos 170 s el 30 de noviembre, y de 107 a 146 s en gold, Forecast y Export el 7 de diciembre.
- Va y viene, y la causa sigue sin verificar.

**Costo (consulta del 2026-12-15):** 1.413218 DBU-hora y 0.664213 USD de cómputo; 0.856320 USD todo el día ([costos.md](costos.md)).
- Pasa el umbral promedio (0.783117 USD) y cumple el de un mes de 4 lunes (0.864994).
- Contra la del 30 de noviembre, −16.5 % de cómputo.
- El listado de bronze crece con el histórico, porque silver relee todas las fotos en cada corrida. Se corrige en 0.1.13 (abajo).


### 0.1.11 preparada en local: contador de filas borradas (2026-12-14)

Corrige el `placeholder_rows_deleted = 0` de la corrida del 14 (decisión del mismo día).
- **Cambio:** `delete_placeholders` (`spark_jobs/silver.py`) cuenta las filas con el registro vacío antes de borrarlas, y devuelve esa cuenta.
  - Ya no lee el historial de la tabla. Si no hay ninguna fila así, no llama a `DELETE`.
  - La cuenta es exacta porque el job es el único que escribe en silver, y corre una vez a la vez.
  - El conteo usa la misma condición con `last_reported`, así que la omisión de archivos por estadísticas solo abre los que tienen uno de 1970.
- **Lo que no cambia:**
  - `merge_station_status`: sus métricas del `MERGE` salieron bien en todas las corridas de Azure (pero tiene el mismo riesgo; ver la causa, abajo);
  - las huellas de gold y Forecast: no reconstruye ni reentrena;
  - la Function.
- **Prueba nueva:** `test_deleted_placeholders_do_not_read_table_history`.
  - Hace fallar cualquier lectura del historial y comprueba que se borran 2 filas, que queda 1 y que una segunda llamada da 0 sin commit.
  - Con el código de 0.1.10 falla, porque lee el historial. Con el de 0.1.11 pasa.
- **Verificado en local:**
  - host con 364 pruebas aprobadas y 11 omitidas, y Ruff sin incidencias;
  - contenedor con las 27 de silver y contratos aprobadas en 5 min 2 s.
- **Wheel 0.1.11:** SHA256 `f2ece8053886a5d75750a8278038896b532cdc7d4422e874de02111cc561c3a2`. El `terraform.tfvars` local ya apunta a ella.
- **Commit y CI:** commit `323faa2`, ya en `origin/main`. CI `49367016686` en verde (23 min 7 s, con la suite de Spark) y despliegue de la Function `49371862844` en verde (57 s).
- **`tfplan-0111` revisado:** 1 alta, 1 cambio y 1 baja.
  - La wheel se reemplaza: la ruta pasa de la 0.1.10 a la 0.1.11.
  - En el job `251286548500947` solo cambian las dependencias del entorno.
  - El horario, la pausa, el tope y las tareas no cambian.
- **Apply de `tfplan-0111` (2026-12-14):** 1 alta, 1 cambio y 1 baja.
  - La wheel 0.1.10 se borró en 3 s y la 0.1.11 se creó en 1 s.
  - El job `251286548500947` se actualizó en 1 s.
  - Ruta: `/Workspace/Shared/ecobici/ecobici_demand_azure-0.1.11-py3-none-any.whl`.
- **Falta:**
  - en la corrida del 21, que ya corre con 0.1.12, `placeholder_rows_deleted` debe dar 0 y `rows` debe ser 7,296,930 más `inserted`. Esa corrida no ejercita el borrado, porque ya no quedan filas así: la evidencia es la prueba local.

**Causa confirmada con el historial de `silver/station_status`** (commits 42 al 48, bajados de ADLS el 2026-12-14):
- **El `DELETE` sí registró las 380 filas:** es el commit 43, de las 13:11:34 UTC, con `numDeletedRows` = 380.
  - Usó vectores de borrado: 6 vectores, sin reescribir archivos ni copiar filas.
  - Se confirma la cuenta por diferencia.
- **El último commit no era el `DELETE`:**
  - **Qué apareció:** alrededor del `DELETE` hay commits `OPTIMIZE` con `auto = true` y un `batchId`. Son los lotes 2 al 5: el 42, de las 13:11:33, y del 44 al 46, de las 13:11:34 a las 13:11:36.
  - **Qué compactan:** las 14 particiones que acababa de escribir el `MERGE`. Todos parten de la versión 39, la misma que leyó el `DELETE`.
  - **Por qué el contador dio 0:** al leer `history(1)` después de borrar, el último commit era un `OPTIMIZE`, y por eso devolvió 0.
  - **Commits 39 al 41** (bajados después):
    - el 39 es el `MERGE`, a las 13:11:25 UTC, con `numTargetRowsInserted` = 718,221, 0 actualizadas, 7,296,930 filas de origen y 14 archivos nuevos, uno por partición;
    - el 40 y el 41 son los lotes 0 y 1 de la compactación, a las 13:11:32, también desde la versión 39.
  - **La secuencia:** el `MERGE`; 7 s después, los lotes 0 a 2; el `DELETE` a las 13:11:34; los lotes 3 a 5 hasta las 13:11:36; y el `VACUUM` a las 13:12:01.
    - El resumen leyó las métricas del `MERGE` en esos 7 s, y por eso salieron bien. Al `DELETE` ya le tocó un `OPTIMIZE`.
- **Qué dice la documentación:** según "Configure Delta Lake to control data file size" (learn.microsoft.com, Azure Databricks), es la compactación automática.
  - Aparece en el historial como `OPTIMIZE` con `operationParameters.auto = true`.
  - Está siempre activa para `MERGE`, `UPDATE` y `DELETE`, y no se puede apagar.
  - **Lo que no coincide:** la doc dice que corre de forma síncrona, después de la escritura. Aquí los lotes se confirmaron después de que terminó el `MERGE`, mientras el `DELETE` ya corría. Por qué pasa así en serverless no está verificado: la página no habla de serverless.
- **El `MERGE` tiene el mismo riesgo:** `merge_station_status` también lee `history(1)` justo después de escribir.
  - El 14 salió bien porque ningún lote se había confirmado todavía.
  - Si un lote se confirma antes, `inserted` y `updated` darían 0, sin error.
  - Se corrige en 0.1.12: el commit del `MERGE` se busca por su versión, no se toma el último (siguiente sección).
- **Las lecturas de versión** (`gold._version` y `run_state.table_identity`) pueden quedarse atrás si una compactación sube la versión después. En el peor caso, Forecast hace la comprobación por contenido en lugar de `source_versions`. No da resultados falsos.
- **Pendiente:** el docstring de `delete_placeholders` dice que el último commit "no trajo `numDeletedRows`". Se precisa (era un `OPTIMIZE` posterior) en la siguiente wheel.

### 0.1.12 preparada en local: métricas del `MERGE` por su propio commit (2026-12-14)

Decisión del mismo día, después de confirmar la causa del contador.
- **Cambio en `merge_station_status`** (`spark_jobs/silver.py`):
  - antes del `MERGE`, guarda la última versión de la tabla;
  - después, toma `inserted` y `updated` del primer commit `MERGE` con versión mayor (`_own_commit`), no del último;
  - si no hay ese commit, porque el `MERGE` no cambió nada, las dos dan 0.
  - La regla es exacta porque el job es el único que escribe en silver. Los `OPTIMIZE` de la compactación quedan fuera, se confirmen antes o después.
- **Docstring de `delete_placeholders`:** ahora dice lo que pasó. El `DELETE` sí registró 380 filas, pero el último commit ya era un `OPTIMIZE` de la compactación.
- **Lo que no cambia:**
  - la creación y la reconstrucción de la tabla;
  - las lecturas de versión de gold y de `run_state`;
  - las huellas de gold y Forecast: no reconstruye ni reentrena;
  - la Function.
- **Prueba nueva:** `test_merge_metrics_come_from_its_own_commit`.
  - Hace que `DeltaMergeBuilder.execute` confirme otro commit (`SET TBLPROPERTIES`) justo después del `MERGE`, como un lote de la compactación.
  - Comprueba que `inserted` es igual a las filas nuevas de la tabla y que `updated` da 0.
- **Verificado en local:**
  - host con 364 pruebas aprobadas y 11 omitidas, y Ruff sin incidencias;
  - con el código de 0.1.11, la prueba nueva falla: reporta `inserted` = 0 con 14 filas nuevas, la misma falla de la carrera con la compactación;
  - contenedor con el arreglo: las 28 de silver y contratos aprobadas en 5 min 9 s.
- **Wheel 0.1.12:** SHA256 `93abbbfc8283782d1fd2dc59d734d38330b32aa91122f90fc83c4a9228dda957`. El `terraform.tfvars` local ya apunta a ella.
- **Nombre confirmado en Databricks:** el commit 39 del historial se llama `MERGE` y trae `numTargetRowsInserted` = 718,221, igual que el resumen del 14. El filtro de `_own_commit` es correcto.
- **Commit y CI:** commit `71ca729`, ya en `origin/main`. CI `49386789063` en verde (24 min 50 s, con la suite de Spark) y despliegue de la Function `49391754698` en verde (1 min 13 s).
- **`tfplan-0112` revisado:** 1 alta, 1 cambio y 1 baja.
  - La wheel se reemplaza: la ruta pasa de la 0.1.11 a la 0.1.12.
  - En el job `251286548500947` solo cambian las dependencias del entorno.
- **Apply de `tfplan-0112` (2026-12-14):** 1 alta, 1 cambio y 1 baja.
  - La wheel 0.1.11 se borró en 3 s y la 0.1.12 se creó en 1 s.
  - El job `251286548500947` se actualizó en 1 s.
  - Ruta: `/Workspace/Shared/ecobici/ecobici_demand_azure-0.1.12-py3-none-any.whl`.
- **Falta,** en la corrida del 21 (ya con 0.1.13 si se despliega antes): `inserted` > 0, `rows` = 7,296,930 + `inserted` y `placeholder_rows_deleted` = 0.

### 0.1.13: silver lee solo las fotos nuevas (2026-12-15, desplegada el 2026-12-16)

Decisión del mismo día, después de medir que el costo de cada corrida crece con el histórico ([costos.md](costos.md)). Las reglas están en [silver.md](silver.md).
- **Cambios en silver:**
  - lee una ventana de días UTC, desde dos días antes de lo último cargado, de `station_status` y `station_information`;
  - tabla nueva `silver/station_information`: acumula esas fotos, y `dim_station` se calcula desde ahí con la misma función;
  - tabla nueva `silver/gbfs_state`: hasta dónde se cargó. Se publica al final de la corrida;
  - lee todo con `--full`, sin estado, si una tabla se reemplazó o cambió de columnas, o si la ventana sale vacía;
  - opción `--gbfs-from`.
- **Contratos:** solo reevalúan los días de la ventana, y conservan las incidencias anteriores. Los avisos de GBFS del resumen bajarán por eso; el total sigue en `silver/contract_incidents`.
- **`gbfs-recover`:** deja una marca en `bronze/gbfs/recoveries/` con el día más viejo recuperado.
- **Lo que no cambia:** las huellas de gold y Forecast (no reconstruye ni reentrena), Risk, export y lo que hace la Function.
- **Verificado en local:**
  - host con 365 pruebas aprobadas y 12 omitidas, y Ruff sin incidencias;
  - contenedor: las 7 nuevas de la ventana (3 min 55 s), las 28 de silver y contratos (8 min 55 s) y las demás de Spark con 57 aprobadas y 1 omitida (13 min 17 s);
  - **con las fotos reales del lake local** (del 16 de octubre al 2 de noviembre), 0.1.12 leyendo todo contra 0.1.13 en cuatro partes: 722,357 filas de `station_status`, 1,860 versiones de `dim_station` y 31 incidencias, con 0 diferencias.
- **Wheel 0.1.13:** SHA256 `2b8fe1cd11546049907d8f9284ea68863897bc189742c18cd63117e0b474c312`. El `terraform.tfvars` local ya apunta a ella.
- **Sin verificar en Databricks:** que `spark.read` acepte el patrón de días `{a,b}` de la ventana. learn.microsoft.com lo documenta para Auto Loader y `read_files`, no para `spark.read`. Si no encontrara archivos, silver lee todo y `gbfs_window` lo dice.
- **Para volver atrás:** 0.1.12 ignora las tablas nuevas y vuelve a leer todo.
- **Commit y primer CI:** commit `290d306`, en `origin/main`. El CI `49625660294` falló en 36 min 56 s, y el despliegue de la Function se saltó.
  - **Causa:** `OutOfMemoryError: Java heap space` en `test_recovered_snapshots_move_the_window_back`. Toda la suite de Spark comparte una JVM, que tenía 1 GB de heap (el valor por defecto), y las pruebas nuevas alargaron esa sesión. Las otras 4 fallas y el error final son de conexión: Spark ya se había caído.
  - **Por qué no salió en local:** las suites se corrieron por separado, cada una con su JVM.
  - **Arreglo,** solo en `tests/spark/conftest.py`: 2 GB de heap, como los jobs locales, y menos historial de jobs, etapas y consultas. La wheel no cambia.
  - **Verificado** con la suite completa en una sola sesión, como el CI: 443 aprobadas y 4 omitidas en 22 min 28 s.
  - **Heap después de cada prueba** (con `System.gc()`): sube de 62 a 1,258 MB a lo largo de la suite, con un máximo de 1,344 de 2,048. En las 19 pruebas de silver no crece (de 1,084 a 1,064 MB); sube sobre todo en gold y Risk. Qué retiene esa memoria no está identificado.
- **Commit del arreglo:** `7fe51ed`, en `origin/main`. CI `49639227743` (26 min) y Function `49644434457` (1 min 12 s) en verde el 2026-12-15.
- **Plan `tfplan-0113` revisado el 2026-12-16:** 1 alta, 1 cambio y 1 baja. Solo cambian la wheel (0.1.12 por 0.1.13, con el SHA256 probado) y las dependencias del job, que sigue `UNPAUSED`, en `STANDARD`, con tope de 7,200 s y una corrida a la vez.
- **Desplegada el 2026-12-16** (13:59 CDMX, apply de `tfplan-0113`). Comprobado en el estado de Terraform: la wheel 0.1.13 con el mismo MD5 que el archivo local, las dependencias del job apuntando a ella y el horario `UNPAUSED`.
- **Falta:**
  - corrida del 21: lee todo (`gbfs_window.from` nulo, sin estado anterior) y crea las dos tablas. No muestra ahorro;
  - corrida del 28: la primera con ventana, desde el 2026-12-19. Su costo se compara con los 0.856320 USD del día 14.
