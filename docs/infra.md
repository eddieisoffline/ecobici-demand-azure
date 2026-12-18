# Infraestructura en Azure

Toda la infraestructura está en Terraform. Se escribió el 2026-11-02 y está **desplegada desde el 2026-11-03** en Canada Central, en una suscripción de **Azure for Students** (100 USD durante 12 meses; ver [costos.md](costos.md)). Los pasos y el registro del despliegue están en [despliegue.md](despliegue.md).

```text
Feed GBFS ──► Azure Function (Flex Consumption) ──► ADLS Gen2 (contenedor lake: bronze)
Página de datos abiertos ──► misma Function (viajes, semanal) ──┘
                                                   │
               Unity Catalog (access connector) ◄──┘
                                                   ▼
                        Databricks serverless: job semanal silver → gold → forecast → risk → export
```

## Decisión: Databricks serverless en Canada Central

**Decisión del 2026-11-02:** workspace y jobs **serverless**, en lugar de un workspace clásico con red administrada y "No Public IP = No", que era el plan original.

**Lo que anunció Databricks**, en "What's coming" (actualizada el 2026-10-30):
- "Classic workspace creation with a Azure Databricks-managed VNet will soon be deprecated… For new workspaces, Azure Databricks recommends a serverless workspace".
- "Secure cluster connectivity will soon become mandatory for classic workspaces… Workspaces created with `enableNoPublicIp` set to `false` will no longer be supported". Todavía no hay fecha.

**Por qué importa:** con SCC y la red administrada, "Azure Databricks automatically creates a NAT gateway… This NAT gateway incurs additional cost" (página de SCC). Un NAT gateway que se cobra por hora no cabe en 5 USD al mes.

**Ventajas del workspace serverless:**
- No tiene red ni grupo de recursos administrado, así que no hay NAT gateway.
- No hay VMs, así que tampoco cuota de vCPU.
- **Mismas versiones que en local:** usa el entorno serverless 5, con Python 3.12.3, Databricks Connect 18 (Spark 4.1), pandas 2.2.3, numpy 2.1.3, pyarrow 21.0.0, scipy 1.15.3 y patsy 1.0.1. statsmodels 0.14.4 viene en el entorno ML; el job usa el estándar y la instala con esa versión.

**Región Canada Central** (decisión del 2026-11-03).
- **Por qué no Mexico Central,** la decisión original: la suscripción de Azure for Students no la permite. Ver [Antes del apply](#antes-del-apply-azure-for-students).
- **Lo que tiene Canada Central,** según "Features with limited regional availability": cómputo serverless, workspaces serverless, almacenamiento por defecto y system tables. Flex Consumption también está.
- **Precio:** es la más barata de las permitidas (0.47 USD por DBU-hora de jobs serverless).

## Dos stacks de Terraform

Terraform 1.16.4 local. Los proveedores están fijados en los `.terraform.lock.hcl`, con hashes para Linux y Windows:

| Stack | Proveedores | Qué crea |
| --- | --- | --- |
| [`infra/terraform/azure`](../infra/terraform/azure) | `azurerm` 5.12.0, `azapi` 2.13.0, `random` 3.9.1 | Todo lo de Azure |
| [`infra/terraform/databricks`](../infra/terraform/databricks) | `databricks` 1.141.0 | Unity Catalog y el job, dentro del workspace |

Van separados porque el proveedor de Databricks necesita la URL del workspace, que solo existe después de aplicar el primero. El estado es local y no se versiona (`*.tfstate` está en `.gitignore`). Los valores reales van en `terraform.tfvars`, que tampoco se versiona: hay un `terraform.tfvars.example` en cada stack.

**Desde `azurerm` 5.0** el proveedor no registra *resource providers* por su cuenta. El stack lista los que usa en `resource_providers_to_register`.

### Stack `azure`

| Recurso | Nombre | Para qué |
| --- | --- | --- |
| Grupo de recursos | `rg-ecobici` | Todo vive aquí. Tags `project` y `managed` |
| Cuenta ADLS Gen2 (HNS, LRS) | `stecobicilake<sufijo>` | El lake, en el contenedor `lake` (el `ECOBICI_ADLS_FILESYSTEM` de `ecobici.config`) |
| Contenedor `powerbi` (desde la 0.1.8) | en `stecobicilake<sufijo>` | La exportación en Parquet para Power BI ([powerbi.md](powerbi.md)). Va aparte del lake porque, en Power BI Desktop, el conector de ADLS Gen2 solo acepta la ruta de un contenedor. Los roles sobre la cuenta ya lo cubren. Output `powerbi_uri` |
| Cuenta de almacenamiento (sin HNS) | `stecobicifunc<sufijo>` | Host de la Function y contenedor `deploy` del paquete. Separada del lake, como recomienda la guía de almacenamiento de Functions |
| Plan `FC1` + Function Flex Consumption | `func-ecobici-<sufijo>` | Python 3.13, 2,048 MB, máximo 1 instancia. Los temporizadores de [functions/function_app.py](../functions/function_app.py): dos hasta 0.1.4 y tres desde 0.1.5 |
| Log Analytics + Application Insights | `log-ecobici`, `appi-ecobici` | Telemetría de la Function. Topes diarios de 0.1 GB y 30 días de retención. El muestreo está en `host.json` |
| Workspace de Databricks (azapi) | `dbw-ecobici` | `Microsoft.Databricks/workspaces@2026-01-01` con `computeMode = "Serverless"` y SKU premium |
| Access connector | `dbac-ecobici` | La identidad con la que Unity Catalog lee y escribe el lake |
| Presupuesto mensual del grupo (opcional) | `budget-ecobici-mensual` | Opcional (`enable_cost_budget`), **encendido en el despliegue** y creado el 2026-11-03: 5 USD al mes, con avisos reales al 50, 80 y 100 % y uno pronosticado al 100 %. Cost Management sí funciona: la suscripción está en una cuenta Microsoft Customer Agreement individual ([costos.md](costos.md)) |
| Identidad para GitHub | `id-ecobici-github` | Despliegue de la Function con OIDC |

**Notas:**
- **Sufijo:** el `<sufijo>` son 5 caracteres al azar (`random_string`), porque los nombres de las cuentas y de la Function deben ser únicos en todo Azure.
- **Sin claves:** las dos cuentas tienen `shared_access_key_enabled = false`. Todo entra por identidad.
- **El workspace usa `azapi`:** `azurerm_databricks_workspace` no tiene `computeMode`, según su documentación en la versión 5.12.0. En la API 2026-01-01, `computeMode` es "Serverless" o "Hybrid", se fija al crear y, en serverless, no admite `managedResourceGroupId`.

**Identidades y roles** (sin secretos):

| Identidad | Rol | Sobre | Por qué |
| --- | --- | --- | --- |
| `id-ecobici-func` | Storage Blob Data Owner | cuenta `func` | Mínimo del host para `AzureWebJobsStorage` por identidad ("manage-connections"). También cubre el contenedor del paquete |
| `id-ecobici-func` | Storage Table Data Contributor | cuenta `func` | Eventos de diagnóstico del host |
| `id-ecobici-func` | Storage Blob Data Contributor | contenedor `lake` | Escribe bronze y, desde 0.1.5, lee `gold/live_inputs/` y escribe `gold/live/` |
| access connector | Storage Blob Data Contributor | cuenta del lake | Silver, gold y pronóstico desde Databricks |
| `id-ecobici-github` | Website Contributor | la Function | Desplegar, como pide "Deploy to Azure Functions by using GitHub Actions" |
| quien aplica Terraform (`azurerm_client_config`) | Storage Blob Data Contributor | cuenta del lake | Subir el bronze local y revisar el lake. Owner no da acceso a los datos, y la cuenta no tiene claves |

**App settings de la Function:**
- **Host por identidad:** `AzureWebJobsStorage__accountName`, `AzureWebJobsStorage__credential = managedidentity` y `AzureWebJobsStorage__clientId`.
- **Para el código:** `AZURE_CLIENT_ID`, con el que `DefaultAzureCredential` toma la identidad en `ecobici.storage.AdlsStorage`; `ECOBICI_BACKEND = adls`, `ECOBICI_ADLS_ACCOUNT` y `ECOBICI_ADLS_FILESYSTEM`.
- **Horarios:**
  - `ECOBICI_GBFS_SCHEDULE`: cada 5 min el primer mes (arranque) y cada 15 min después;
  - `ECOBICI_TRIPS_SCHEDULE`: lunes 06:00 UTC;
  - `ECOBICI_RISK_SCHEDULE` (variable `risk_live_schedule`, desde 0.1.5): `45 */15 * * * *`, 45 s después de cada cuarto de hora.
- `APPLICATIONINSIGHTS_CONNECTION_STRING` lo pone el proveedor desde `site_config`.

**Outputs:** `lake_uri`, `function_app_name`, `databricks_workspace_url`, `databricks_workspace_id`, `databricks_access_connector_id`, `github_deploy_client_id`, y `tenant_id` y `subscription_id` (para los secrets de GitHub). El stack `databricks` da `job_id`, `external_location_url` y `wheel_workspace_path`.

### Stack `databricks`

- **Acceso al lake:** `databricks_storage_credential` con `azure_managed_identity.access_connector_id`, y `databricks_external_location` hacia `abfss://lake@<cuenta>.dfs.core.windows.net/`. Serverless solo llega a almacenamiento externo por Unity Catalog ("You must use Unity Catalog to connect to external data sources").
- **Código:** `databricks_workspace_file` sube la wheel del proyecto a `/Shared/ecobici/`.
- **`databricks_job` "ecobici-semanal":**
  - **Horario:** lunes 07:00 `America/Mexico_City`, una hora después de la descarga de viajes. Empezó en pausa (`job_paused = true`) y quedó activo el 2026-11-22, al terminar el backfill.
  - **Límites:** `max_concurrent_runs = 1` y un tope de 2 h por corrida. Si falla, avisa por correo.
  - **Costo:** `performance_target = "STANDARD"`. Según la documentación de jobs serverless, "standard performance mode consumes fewer DBUs", a cambio de un arranque de 4 a 6 min.
  - **Entorno serverless versión 5**, con las dependencias `statsmodels==0.14.4` y la wheel.
  - **Tareas `python_wheel_task`:** `silver → gold → forecast → risk → export`, cada una con `--lake abfss://lake@…`. `export` (desde la 0.1.8) agrega `--export abfss://powerbi@…`. Van en orden alfabético de `task_key`, como recomienda el proveedor.
- **Acceso a la exportación:** `databricks_external_location` "ecobici-powerbi" hacia `abfss://powerbi@<cuenta>.dfs.core.windows.net/`, con la misma credencial que el lake. Serverless solo llega al almacenamiento por Unity Catalog.
- **Presupuesto de la cuenta de Databricks** (`budget.tf`):
  - **Por qué:** daría el aviso de Databricks por separado, a precio de lista. El de Cost Management ya cubre toda la suscripción.
  - **Aquí no se pudo crear,** porque no hay admin de la cuenta. Queda escrito por si eso cambia; con `databricks_account_id` vacío no se crea.
  - **Avisos:** un correo por umbral del mes, a precio de lista: 1, 2 y 4 USD (`budget_thresholds_usd`).
  - **Límites** según la documentación: hasta 24 h de retraso, y "Block usage" solo existe para Unity Gateway, así que no detiene el job.
  - **Cómo se crea:** con un segundo provider a nivel de cuenta (`accounts.azuredatabricks.net`), solo si `databricks_account_id` tiene valor. Hace falta ser admin de la cuenta. Está en vista previa pública según el proveedor.

**Por qué el job va en Terraform y no en "Declarative Automation Bundles"** (el nombre nuevo de los Databricks Asset Bundles): porque toda la infraestructura está en Terraform, y así `terraform validate` también revisa el job.

## Código que corre en Azure

- **La wheel** (`pip wheel . --no-deps -w dist`) lleva `ecobici` y `spark_jobs` (`[tool.setuptools]` en `pyproject.toml`). Las entradas `ecobici-silver`, `ecobici-gold`, `ecobici-forecast`, `ecobici-risk`, `ecobici-export` y `ecobici-contracts` apuntan a los `main()` de los jobs.
- **`spark_jobs/session.py`:** en Databricks (variable `DATABRICKS_RUNTIME_VERSION`), `get_spark` usa la sesión que ya existe y solo fija `spark.sql.session.timeZone = UTC`, que serverless permite. La configuración de `local[2]` no aplica ahí. `stop_spark` no detiene esa sesión.
- **El paquete de la Function** lo arma `python tools/package_function.py dist/function`: `function_app.py`, `host.json`, `requirements.txt` y una copia de `src/ecobici`. `requirements.txt` instala las dependencias de PyPI en la compilación remota, pero no `ecobici`.
- **`trips_fetcher`,** el segundo temporizador de la Function, baja los meses nuevos de la página de datos abiertos, como `ecobici fetch-trips --new`. Así el archivo mensual llega a bronze antes del job. La corrida falla si algún mes queda `failed` o `rejected`.
- **`risk_live`** (desde 0.1.5), el tercero, arma la lista de rebalanceo con la última foto y las entradas que deja el job de Risk (`docs/riesgo.md`, "Lista en vivo"). Por eso `functions/requirements.txt` agrega `numpy>=2.1,<3`. Si no hay foto reciente o entradas, no falla: lo deja en el log y la lista anterior se queda.
- **El job se salta lo que no cambió** (desde 0.1.5): silver corre siempre; gold, solo si cambian los viajes o las estaciones (`docs/gold.md`); Forecast reutiliza sin leer las series si gold no escribió (`docs/pronostico.md`); Risk corre siempre.

## Despliegue con OIDC

`.github/workflows/deploy.yml`:
- **Cuándo corre:** después de que el CI pasa en `main` (`workflow_run`), o a mano desde `main`. Solo si la variable de repositorio `AZURE_DEPLOY` es `true`.
- **Qué no lo dispara:** el CI de un pull request. `workflow_run` tiene acceso a los secrets y su filtro de rama también puede aceptar la rama `main` de un fork, así que el job exige que el CI venga de un push a este mismo repositorio.
- **Qué hace:** `azure/login@v3` con OIDC, `tools/package_function.py` y `Azure/functions-action@v1` con `remote-build: true`, como pide la guía para Flex Consumption.
- **La credencial federada** solo confía en la rama `main` de este repositorio: `repo:<dueño>@<id>/<repo>@<id>:ref:refs/heads/main`. La primera parte va en la variable `github_subject_prefix`, que no tiene valor por defecto.
  - **Por qué con ids:** los repos creados después del 2026-07-15 usan por defecto el subject inmutable de GitHub ("Immutable subject claims for GitHub Actions OIDC tokens"), y este es posterior. Con el formato anterior, `azure/login` falló con `AADSTS700213` (2026-11-04).
  - **Cómo se lee el prefijo:** `gh api repos/<dueño>/<repo>/actions/oidc/customization/sub`, campo `sub_claim_prefix`.
- **Se configura en GitHub:**
  - secrets `AZURE_CLIENT_ID` (output `github_deploy_client_id`), `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` y `AZURE_FUNCTIONAPP_NAME` (output `function_app_name`);
  - variable `AZURE_DEPLOY = true`.

## Antes del apply (Azure for Students)

Revisado el 2026-11-03 con `az`, todo de solo lectura. La suscripción estaba vacía: 0 recursos y 0 grupos.

1. **Herramientas:** Azure CLI 2.92.0 y Databricks CLI 1.22.1 (`winget install -e --id Microsoft.AzureCLI` y `winget install Databricks.DatabricksCLI`). Terraform las necesita para autenticarse, y `scripts/apagar_todo.ps1` también las usa.
2. **La oferta:** `quotaId = AzureForStudents_2018-01-01`, con `spendingLimit = On`. Al acabarse el crédito, la suscripción se deshabilita y no hay cobros.
3. **Roles:** Owner de la suscripción, asignado directamente. Alcanza para crear las asignaciones de roles del stack.
4. **Regiones permitidas:** la política "Allowed resource deployment regions" (definición `b86dabb9-…`, asignada a la suscripción) solo permite `belgiumcentral`, `brazilsouth`, `chilecentral`, `canadacentral` y `francecentral`. **Mexico Central no está.**
   - **Con las dos cosas que necesitamos** (Databricks serverless en "Features with limited regional availability" y Flex Consumption en `az functionapp list-flexconsumption-locations`) solo quedan `brazilsouth`, `canadacentral` y `francecentral`.
   - **Precio del DBU-hora de jobs serverless:** 0.47 USD en Canada Central, 0.50 en France Central y 0.59 en Brazil South (0.48 en Mexico Central).
   - **Decisión:** Canada Central (`location = "canadacentral"`).
5. **Directorio y admin de la cuenta de Databricks:** la suscripción está en un directorio de Entra ID en el que no se tienen roles de administrador.
   - **El problema:** "Databricks requires that a Microsoft Entra ID Global Administrator establish your account's first account admin role". Sin admin de la cuenta no hay presupuesto de Databricks, y las system tables ("Enable system tables and control who can access them") quedan fuera de alcance.
   - **Lo que sí funciona sin admin de la cuenta:** en los workspaces con Unity Catalog automático, los admins del workspace tienen por defecto `CREATE STORAGE CREDENTIAL` y `CREATE EXTERNAL LOCATION` en el metastore ("Admin privileges in Unity Catalog"). El stack `databricks` no necesita más.
   - **Se intentó mover la suscripción a un directorio propio y no se pudo** (ver abajo).
6. **Resource providers:** solo `Microsoft.Consumption` estaba registrado. Los demás los registra el stack al aplicar (`resource_providers_to_register`), salvo `Microsoft.Insights`, que hubo que registrar a mano.
7. **Costos:** la API de Cost Management (`query`) y la de uso (`usageDetails`) contestan en esta suscripción, y traen el consumo real desde el 2026-11-04 ([costos.md](costos.md)).

### Mover la suscripción a un directorio propio (no se pudo)

En un directorio propio habría admin de la cuenta de Databricks, y con eso el presupuesto de Databricks y `system.billing.usage`. El intento del 2026-11-03 falló: el portal respondió `401` y no se creó ningún directorio.

Azure Databricks no permite mover workspaces a otro directorio, así que solo se podía antes del primer `apply`. El proyecto siguió sin esas dos cosas: el gasto se vigila con Cost Management.

## Orden de aplicación

El runbook completo, con la prueba de humo, la Function, la corrida chica y el backfill, está en [despliegue.md](despliegue.md). Aquí va lo esencial:

```powershell
az login
cd infra/terraform/azure
copy terraform.tfvars.example terraform.tfvars   # llenar subscription_id y github_subject_prefix
terraform init
terraform apply
terraform output

cd ../../..
.venv\Scripts\python -m pip wheel . --no-deps -w dist
cd infra/terraform/databricks
copy terraform.tfvars.example terraform.tfvars   # con los outputs del stack azure y databricks_account_id
terraform init
terraform apply
```

**Entre los dos stacks:** sin acceso a la consola de la cuenta de Databricks, `databricks_account_id` se deja vacío y el stack se aplica sin ese presupuesto.

**Después:**
1. se configuran los secrets y variables de GitHub;
2. se mide una corrida chica (ver [costos.md](costos.md));
3. se hace el backfill;
4. se quita la pausa del job (`job_paused = false`).

## Apagado

`scripts/apagar_todo.ps1` es el freno, porque en Azure las alertas de presupuesto no apagan nada:
- detiene la Function;
- pausa el horario del job y cancela sus corridas;
- solo con `-DestruirDatabricks`, borra el workspace. El lake se conserva.

Con `-WhatIf` solo muestra lo que haría. Se probó así el 2026-11-02:

```powershell
.\scripts\apagar_todo.ps1 -ResourceGroup rg-ecobici -FunctionApp <nombre> -JobId <id> -WhatIf
```

## Verificación (2026-11-02)

- **Terraform:** `terraform fmt -check -recursive infra/terraform`, más `init -backend=false` y `validate` en los dos stacks. Todo en verde, en local y en el CI (job `infra`).
- **Wheel:** `pip wheel . --no-deps -w dist` da una wheel con `ecobici`, `spark_jobs` y las 6 entradas.
- **Pruebas en el host:**
  - `tests/test_package_function.py`: el paquete se importa con los dos temporizadores, y las entradas apuntan a funciones que existen;
  - `tests/test_function_app.py`: `trips_fetcher` con HTTP falso;
  - `tests/test_session.py`: la detección de Databricks.
- **Script de apagado:** el CI revisa la sintaxis con `pwsh`, y la corrida con `-WhatIf` se probó en local.
- **Ajuste a Azure for Students (2026-11-02):** `fmt` y `validate` en verde en los dos stacks.
  - **Stack `azure`:** con `terraform plan` se revisó la validación de las variables. Con `enable_cost_budget = true` sin correos ni fecha, salen los dos errores. Con los valores por defecto, `plan` solo se detiene en la autenticación (no hay Azure CLI).
  - **Stack `databricks`:** `plan -target=databricks_budget.monthly` no crea nada sin `databricks_account_id`. Con un id falso, propone el presupuesto con 3 umbrales y sus correos.

## Lo que se comprobó al desplegar

- **Regiones y cuotas:** los 22 recursos del stack `azure` se crearon en Canada Central (2026-11-03).
- **Unity Catalog:** el workspace quedó con metastore (`azure:canadacentral:…`), y la identidad que aplica pudo crear la credencial de almacenamiento como admin del workspace.
- **Roles:** alcanzan para el host de Flex Consumption y para el paquete de despliegue. Antes hubo que vaciar `AzureWebJobsStorage`, que `azurerm` llena con una clave vacía ([despliegue.md](despliegue.md)).
- **El código en serverless** (prueba de humo del 2026-11-03):
  - **`DeltaTable`** funciona con Spark Connect, sin `delta-spark` instalado: `MERGE` con `whenNotMatchedBySourceDelete`, `history`, `isDeltaTable`, `RESTORE` y `VACUUM` por ruta;
  - `DATABRICKS_RUNTIME_VERSION` vale `client.5.12`, y Spark es 4.2.0, contra 4.1.1 en local;
  - una `python_wheel_task` ignora lo que devuelve la entrada, así que los `main()` fallan con `SystemExit` (`spark_jobs.session.fail_on_error`);
  - en Spark Connect, un DataFrame no se puede usar después de `unpersist()`. Los jobs no lo hacen.
- **El tope de 1 GB de memoria de los UDF** (`applyInPandas`) alcanza: forecast y risk terminan en `SUCCESS` desde el 2026-11-09.
- **OIDC:** el despliegue con `Azure/functions-action` funciona desde el 2026-11-04.
- **Cost Management:** Azure sí dejó crear el presupuesto en esta oferta (`enable_cost_budget = true`), y el consumo de Databricks se puede consultar por día, sin el id de la corrida.

## Fuentes (revisadas el 2026-11-02)

- Workspaces serverless: <https://learn.microsoft.com/en-us/azure/databricks/admin/workspace/serverless-workspaces>
- What's coming (deprecación de la red administrada; SCC obligatorio): <https://learn.microsoft.com/en-us/azure/databricks/release-notes/whats-coming>
- SCC y NAT gateway: <https://learn.microsoft.com/en-us/azure/databricks/security/network/classic/secure-cluster-connectivity>
- Regiones: <https://learn.microsoft.com/en-us/azure/databricks/resources/feature-region-support>
- Limitaciones de serverless: <https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations>
- Jobs serverless y modo de costo: <https://learn.microsoft.com/en-us/azure/databricks/jobs/run-serverless-jobs>
- Dependencias de serverless: <https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/dependencies>
- Entorno 5: <https://learn.microsoft.com/en-us/azure/databricks/release-notes/serverless/environment-version/five>
- Limitaciones de Databricks Connect: <https://learn.microsoft.com/en-us/azure/databricks/dev-tools/databricks-connect/python/limitations>
- ARM `Microsoft.Databricks/workspaces` (`computeMode`): <https://learn.microsoft.com/en-us/azure/templates/microsoft.databricks/workspaces>
- Bundles (nombre nuevo): <https://docs.databricks.com/aws/en/dev-tools/bundles/>
- Flex Consumption (y su cuota de 15 núcleos para Azure for Students): <https://learn.microsoft.com/en-us/azure/azure-functions/flex-consumption-plan>
- Azure for Students: <https://learn.microsoft.com/en-us/azure/education-hub/azure-dev-tools-teaching/azure-students-program>
- Ofertas que soporta Cost Management: <https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/understand-cost-mgt-data>
- Presupuestos de Databricks: <https://learn.microsoft.com/en-us/azure/databricks/admin/account-settings/budgets>
- Primer admin de la cuenta de Databricks: <https://learn.microsoft.com/en-us/azure/databricks/admin/admin-concepts#establish-your-first-account-admin>
- Privilegios de los admins del workspace en Unity Catalog: <https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/manage-privileges/admin-privileges>
- Cambiar el directorio de una suscripción: <https://learn.microsoft.com/en-us/entra/fundamentals/how-subscriptions-associated-directory>, <https://learn.microsoft.com/en-us/azure/cost-management-billing/manage/subscription-change-directory> y <https://learn.microsoft.com/en-us/azure/role-based-access-control/transfer-subscription>
- Almacenamiento de Functions: <https://learn.microsoft.com/en-us/azure/azure-functions/storage-considerations>
- Conexiones por identidad (roles del host): <https://learn.microsoft.com/en-us/azure/azure-functions/manage-connections?pivots=functions-auth-identity&tabs=host>
- GitHub Actions con OIDC: <https://learn.microsoft.com/en-us/azure/azure-functions/functions-how-to-github-actions>
- Proveedores: `azurerm` 5.12.0 (guía de cambios de la 5.0 y documentación de cada recurso), `databricks` 1.141.0 (incluido `databricks_budget`) y `azapi` 2.13.0, en sus repositorios de GitHub.
