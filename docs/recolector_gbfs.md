# Recolector GBFS

Baja el estado en vivo de las estaciones de ECOBICI y lo guarda tal cual en bronze. El código está en `src/ecobici/gbfs.py`. Se ejecuta de dos formas, y ambas hacen una sola corrida:
- en Azure, con `functions/function_app.py` (Azure Function con temporizador);
- en local, con `ecobici gbfs`.

## Qué hace cada corrida

1. **Descubrimiento** (`gbfs.json`), una vez por día UTC. De ahí salen las URL de los demás feeds, en el idioma `ECOBICI_GBFS_LANG` (`es`). Si la descarga falla, se usan las URL del último descubrimiento guardado.
2. **`system_information` y `station_information`**, una vez por día UTC. `system_information` se guarda porque trae `license_url`: si ECOBICI publica una licencia, queda registrada.
3. **`station_status`**, en cada corrida. Se valida contra la capacidad del último `station_information` guardado.

Un feed "ya se bajó hoy" si existe algo bajo `bronze/gbfs/<feed>/date=<hoy UTC>/`. Esto supone que el `last_updated` de los feeds diarios es reciente. En las descargas del 15 y 16 de octubre, todos los feeds de una misma descarga traían el mismo `last_updated`, a segundos de la hora de descarga. Si un feed diario llegara con un `last_updated` de otro día, se volvería a bajar en cada corrida sin duplicar nada en bronze.

## Rutas en bronze

```
bronze/gbfs/<feed>/date=YYYY-MM-DD/hour=HH/<last_updated>.json.gz
bronze/gbfs/_rechazados/<feed>/date=YYYY-MM-DD/<YYYYMMDDTHHMMSSZ>.json.gz
bronze/gbfs/_rechazados/<feed>/date=YYYY-MM-DD/<YYYYMMDDTHHMMSSZ>.motivo.json
```

- **Fecha y hora:** van en UTC y salen del `last_updated` del propio feed, no de la hora de la corrida. En los rechazados se usa la hora de descarga, porque un JSON roto no tiene `last_updated`.
- **Contenido:** los bytes originales de la respuesta, comprimidos con `gzip.compress(raw, mtime=0)`. Al descomprimir se recupera exactamente lo que mandó el servidor.
- **Idempotencia:** si la ruta ya existe, no se escribe. En la prueba real, dos corridas con 2 s de diferencia recibieron el mismo `last_updated` y la segunda dio `duplicate`. El feed declara `ttl` de 10 s.

## Validación antes de escribir

| Feed | Se exige |
| --- | --- |
| todos | JSON válido, `last_updated` entero, `data` objeto |
| `gbfs` | `data.<idioma>.feeds` con `name` y `url` |
| `station_information`, `station_status` | `data.stations` no vacío |
| `station_status` | bicis disponibles + bicis deshabilitadas + anclajes disponibles + anclajes deshabilitados = capacidad, en cada estación con capacidad conocida y sin el registro vacío |

- **Si falla la identidad:** se vuelve a bajar `station_information` una vez, por si la capacidad guardada quedó vieja, y se revalida. Si sigue fallando, la foto completa va a `_rechazados/`. Ya pasó con el feed real el 2026-10-16: las corridas de las 03:22 y 19:34 UTC refrescaron `station_information` y aceptaron la foto. La capacidad cambia durante el día: 129 pasó de 36 a 35 y volvió a 36, 151 de 27 a 28 y volvió a 27, y 8 y 399 cambiaron en 1. Por eso `station_information` se baja más de una vez al día, y silver toma la capacidad vigente a la hora de cada foto, no una fija por día.
- **Estaciones sin capacidad conocida:** no se validan. Se aceptan y se cuentan en el detalle del resultado.
- **Registro vacío (desde 0.1.10, `EC-15`):** una estación con los cuatro conteos en 0 y `last_reported` anterior al arranque del sistema (2022-06-19; el feed manda 86400, el 1970-01-02) no se valida. Es como el feed publica una estación sin comunicación, aunque la marque instalada y rentando. La foto se guarda, y el detalle del resultado dice cuántas estaciones venían así. Antes, una sola estación así tiraba la foto completa.
- **Contenido del `.motivo.json`:** feed, URL, hora de descarga, `last_updated` (si lo hay), motivo, total de violaciones y hasta 10 ejemplos.

Un rechazo no es una falla de ejecución: el dato queda guardado y se registra con `warning`. Los contratos de datos ([contratos.md](contratos.md)) cuentan rechazos y huecos.

## Fallas de red

- **Cliente HTTP** (`src/ecobici/http_client.py`): biblioteca estándar, timeout de 10 s y `User-Agent: ecobici-demand-azure/<versión> (+https://github.com/eddieisoffline/ecobici-demand-azure)`.
- **Reintentos:** hasta 3 intentos, con esperas de 2 y 4 s, ante error de red, 5xx o 429. Un 4xx no se reintenta.
- **Feeds independientes:** lo que sí se bajó se guarda. Si algún feed falla tras los reintentos, la corrida termina con `CollectorError`; `ecobici gbfs` sale con código 1.
- **En Azure:** la ejecución queda marcada como fallida. El temporizador no reintenta, así que la siguiente corrida es la que toca.

## Configuración

| Variable | Valor por defecto | Uso |
| --- | --- | --- |
| `ECOBICI_GBFS_SCHEDULE` | (sin valor) | Solo para la Function: NCRONTAB en UTC. `0 */5 * * * *` el primer mes (arranque), `0 */15 * * * *` después |
| `ECOBICI_GBFS_URL` | `https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json` | descubrimiento |
| `ECOBICI_GBFS_LANG` | `es` | idioma de los feeds |
| `ECOBICI_BACKEND`, `ECOBICI_DATA_DIR`, `ECOBICI_ADLS_*` | ver `src/ecobici/config.py` | dónde se escribe |

En Flex Consumption el cron siempre va en UTC, porque `WEBSITE_TIME_ZONE` no se admite. Para cada 5 o 15 min no importa.

## Volumen (medido con las muestras del 2026-10-15)

| Archivo | Original | gzip | Por día |
| --- | --- | --- | --- |
| `station_status` | 166,581 bytes | 7,020 (4.2 %) | ~2.0 MB a 5 min (288 fotos), ~0.7 MB a 15 min (96) |
| `station_information` | 226,316 | 41,530 (18.4 %) | 41.5 KB |
| `gbfs.json` + `system_information` | 1,337 | 433 | <1 KB |

La primera corrida real (2026-10-16 01:37 UTC) escribió 7,077 bytes de `station_status` y 41,526 de `station_information`.

## Azure Function

`functions/` es la raíz de la app (modelo de programación v2 de Python):
- `function_app.py`: tres temporizadores con `run_on_startup=False`.
  - `gbfs_collector` (`%ECOBICI_GBFS_SCHEDULE%`) llama a `run_once()`.
  - `trips_fetcher` (`%ECOBICI_TRIPS_SCHEDULE%`) baja los meses nuevos de viajes, como `ecobici fetch-trips --new`.
  - `risk_live` (`%ECOBICI_RISK_SCHEDULE%`) arma la lista de rebalanceo en vivo ([riesgo.md](riesgo.md)).
- `host.json`: extension bundle `[4.0.0, 5.0.0)` y muestreo de Application Insights.
- `requirements.txt`: `azure-functions>=2.3`, `azure-identity` y `azure-storage-file-datalake`.
- `.funcignore` y `local.settings.json.example`. Copiarlo a `local.settings.json`, que no se versiona.

Corre en Python 3.13. `azure-functions` 2.x exige 3.13+ y tiene la misma API que la 1.x. El paquete `ecobici` sigue siendo compatible con 3.12 por Databricks.

**Despliegue e identidad** (en Terraform; [infra.md](infra.md)):
- `tools/package_function.py` agrega `src/ecobici` al paquete de despliegue.
- **Identidad administrada:** con Storage Blob Data Contributor sobre el contenedor `lake`.
- **`AzureWebJobsStorage` por identidad:** `__accountName`, `__credential` y `__clientId`, con Storage Blob Data Owner y Storage Table Data Contributor en la cuenta propia de la Function.

**No verificado:** `func start` necesita Azure Functions Core Tools, que no está instalado. La Function se prueba importándola y llamándola directo (`tests/test_function_app.py`).

## Recolección local (del 2026-10-16 al 2026-11-02)

El feed no guarda historia: lo que no se recolecta se pierde. Antes de desplegar la Function, un equipo con Windows corrió el recolector cada 15 min con el Programador de tareas. La tarea quedó deshabilitada el 2026-11-02. Lo de abajo describe cómo funcionaba.

- **Qué corre:** `tools/gbfs_local.py` con `pythonw.exe` del `.venv`. Hace una corrida de `ecobici gbfs` hacia `data/lake/` y agrega la salida a `data/logs/gbfs_local_AAAA-MM.log`.
- **Sin ventana:** `pythonw` no abre consola, así que no le quita el foco a un juego o app en pantalla completa.
- **Consumo medido** (2026-10-16, una corrida que además refrescó `station_information`): 1.25 s y 31 MiB de memoria pico. Entre corridas no queda ningún proceso.
- **Tarea `ecobici-gbfs`:** prioridad 7 (debajo de lo normal), límite de 5 min, una sola instancia a la vez. Corre solo con la sesión de Windows abierta, también con batería. El horario depende del modo (abajo).
- **Espera de red:** antes de bajar, `gbfs_local.py` espera hasta 60 s a poder abrir una conexión al host del feed, porque al despertar de la suspensión el Wi-Fi tarda unos segundos en volver. Si esperó 1 s o más, el log lo anota (`red: lista tras N s`). Si no hubo red, lo anota y corre de todos modos; esa corrida queda como `failed`.
- **Huecos:** con la PC apagada (o suspendida en modo `normal`) o sin sesión no hay fotos. Los contratos de datos los cuentan.

**Modos** (`tools/gbfs_tarea.ps1`, desde la raíz del repo):

| Modo | Horario | Despierta la PC |
| --- | --- | --- |
| `normal` (el de la instalación) | cada 15 min, todo el día | no |
| `despertar` (desde el 2026-10-19) | cada 15 min de 04:45 a 00:30, porque el servicio va de 05:00 a 00:30 | sí, de la suspensión y solo con el cargador conectado |

```powershell
.\tools\gbfs_tarea.ps1 despertar   # activarlo
.\tools\gbfs_tarea.ps1 normal      # desactivarlo: vuelve a como se instaló y borra ecobici-gbfs-tarde
.\tools\gbfs_tarea.ps1 estado      # horario, si despierta la PC, última y próxima corrida
```

**Cómo se arma `despertar`:**
- **Un disparador diario por marca (80), sin repetición.** El Programador de tareas solo programa la reactivación para el inicio de un disparador, no para sus repeticiones. Con un solo disparador diario a las 04:45 repetido cada 15 min, `powercfg /waketimers` mostró una sola reactivación, la de las 04:44:31 del día siguiente, aunque la siguiente corrida era a las 16:30.
- **Dos tareas de 40 disparadores**, porque una tarea admite 48 (el disparador número 49 da `0x8004131d`, "demasiados nodos del mismo tipo"):
  - `ecobici-gbfs`, de 04:45 a 14:30;
  - `ecobici-gbfs-tarde`, de 14:45 a 00:30, con la misma acción y configuración.
- **Sin choques:** sus marcas están separadas por 15 min, así que nunca corren a la vez.

- **Cuándo despierta la PC en modo `despertar`:**
  - Solo si está **suspendida**: apagada no hay nada que despertar.
  - En este equipo, los temporizadores de activación del plan de energía están activados con corriente alterna y desactivados con batería (`powercfg /query`, 2026-10-19). Con batería no se despierta y esa foto se pierde.
  - Tras la corrida, Windows la vuelve a suspender solo.
- **Primera prueba (2026-10-19, con un solo disparador repetido): no despertó.**
  - La laptop entró en S3 a las 14:11:39 y siguió suspendida hasta las 16:11:08. A las 16:11 tenía el cargador conectado y el registro no muestra cambios de alimentación; esto se dedujo, no se midió durante la suspensión. El origen de la reactivación fue `Power Button`, y entre esas horas no hay corridas: se perdieron las 8 marcas de 14:15 a 16:00.
  - Al encenderla, la tarea corrió a los 19 s, esperó 1 s a la red y guardó la foto.
  - Desde el 2026-07-31 (lo más viejo del registro), la laptop nunca se despertó con un temporizador.
  - Causa: no había temporizador para las repeticiones (arriba). Se cambió a un disparador por marca.
- **Segunda prueba (2026-10-19, un disparador por marca): sí despertó.**
  - Suspendida a las 16:42:47. Se despertó a las 16:44:33, y el origen que dio Windows fue "Unknown, but possibly due to timer", por la tarea `ecobici-gbfs-tarde`.
  - La corrida de las 16:45:00 esperó 1 s a la red y guardó la foto.
  - No volvió a suspenderse:
    - a las 16:44:43 Windows registró una entrada de un dispositivo (`566`, motivo `InputHid`), y con eso la reactivación cuenta como atendida;
    - el plan de energía tiene "suspender" y "apagar pantalla" en Nunca, con cargador y con batería.
    - Sin esa entrada, Windows la habría vuelto a suspender con el tiempo de espera desatendido. Ese ajuste está oculto en `powercfg`; su valor de fábrica es de 2 min.
    - Nadie tocó la laptop. Probablemente la entrada vino del teclado y el mouse USB al reconectarse (sin verificar). Si pasa siempre, después de la primera reactivación la laptop se queda prendida hasta que alguien la suspenda.
- **Cómo comprobar que despertó:** el log tiene corridas de horas en que la PC estaba suspendida. En el Visor de eventos aparece el evento 1 de `Power-Troubleshooter` con un temporizador como origen. `powercfg /waketimers` también los lista, pero pide administrador.

**Revisión del 2026-10-19** (de la tarde del jueves 15 al lunes 19 a las 13:15, hora de CDMX):
- **Archivos:** 109 en bronze (85 de `station_status`, 16 de `station_information`, 4 de `gbfs` y 4 de `system_information`). Todos se descomprimen, son JSON válido y su ruta coincide con su `last_updated`. No hay rechazados.
- **Fotos:** las 85 traen 677 estaciones. Ninguna rompe la identidad contra la capacidad vigente a su hora, es decir, el `station_information` más reciente anterior a la foto.
- **Log:**
  - 82 corridas, todas con `station_status: written`; ningún `failed` ni línea fuera de formato.
  - Cada foto del log está en bronze. Las 3 fotos de bronze que no salen del log son las corridas manuales de antes de crear la tarea.
- **Cobertura:**
  - 85 fotos de ~359 posibles en 89.6 h (24 %).
  - Desde que existe la tarea, los huecos largos (de 1.5 a 15.5 h) coinciden uno por uno con apagados de la PC: eventos 1074 y 13 en el registro del sistema, y no hay suspensiones.
  - Con la PC encendida, la tarea corrió en 80 de 83 marcas. Faltaron las 14:00 del sábado 17, las 00:00 del domingo 18 y las 21:00 del domingo 18; esta última llegó un minuto después de encender la PC.
  - Las otras dos faltas no tienen explicación, porque el registro operativo del Programador de tareas está deshabilitado.
- **Capacidad:** de las 16 descargas de `station_information`, 13 trajeron cambios respecto a la anterior, de ±1 en 2 o 3 estaciones (8, 129, 151, 173, 345, 353, 399, 447, 463, 522 y 537). La capacidad total bajó de 18,199 a 18,197.
- **Cierre nocturno:**
  - En las fotos de las 00:30 y 00:45 del domingo 18 hay 660 y 670 estaciones vacías, solo 22 y 10 rentando, y 151 y 69 bicis disponibles.
  - Es el cierre del servicio: los viajes no tienen retiros entre las 00:30 y las 05:00 ([reglas_viajes.md](reglas_viajes.md)).
  - Silver y el modelo de inventario deben tratar esa franja como cerrada, no como desabasto.

**Revisión del 2026-11-02** (del jueves 15 de octubre a las 19:38 al lunes 2 de noviembre a las 00:15, hora de CDMX; la recolección acordada terminó el 1 de noviembre):
- **Archivos:** 1,732 en bronze:
  - 1,066 de `station_status`;
  - 608 de `station_information`;
  - 29 de `gbfs`;
  - 29 de `system_information`.
  - Todos se descomprimen, son JSON válido y su ruta coincide con su `last_updated`.
- **Fotos:** las 1,066 traen 677 estaciones.
  - 31 no cuadran con la capacidad del `station_information` anterior, pero sí con la del que el recolector volvió a bajar hasta 120 s después. Es la regla de silver.
  - Ninguna falla con las dos.
- **Rechazadas:** 10 fotos en `_rechazados/`, cada una con su motivo.
  - 6 fotos (26, 27, 28 y 30 de octubre) difieren en ±1 de la capacidad en 2 estaciones, aun después de volver a bajarla. Son las estaciones 38, 95, 96, 151, 176, 244 y 311; la 176 y la 311 se repiten.
  - Las otras 4 son de la estación 389 (`short_name` 351, CE-351 Calle 27-Avenida Revolución), del 27 de 12:15 a 13:00, con bicis + anclajes 15 por debajo de la capacidad.
    - Esa estación se reconfiguró: su capacidad pasó de 15 a 4 el 27 a las 13:15 y volvió a 15 el 29 a las 11:44.
    - **Corrección del 2026-12-08:** la causa no fue la capacidad. En las 4 fotos la 389 trae el registro vacío (los cuatro conteos en 0 y `last_reported` del 1970-01-02), como la 518 en diciembre (`EC-15`). Con la regla de 0.1.10, `ecobici gbfs-recover` las recupera y deja rechazadas las otras 6.
- **Log:** 1,073 corridas: 1,063 `written` y 10 `rejected` en `station_status`, ninguna `failed`.
  - En 46 corridas el recolector esperó a la red, 30 de ellas 1 s.
  - Cada foto del log está en bronze. Las 3 de bronze que no salen del log son las corridas manuales de antes de crear la tarea.
- **Cobertura por día local**, con fotos válidas:

| Día | Fotos | 04:45-00:30 (80) | 06:00-22:00 (65) | Qué falta en 06:00-22:00 |
| --- | --- | --- | --- | --- |
| mar 20 a vie 23 | 80 cada día | 80 | 65 | nada |
| sáb 24 | 76 | 76 | 65 | nada (faltan 23:45 a 00:30: apagado) |
| dom 25 | 47 | 47 | 37 | hasta las 12:45 (apagado de las 23:32 del sábado a las 12:54) |
| lun 26 | 77 | 77 | 62 | 3 rechazadas |
| mar 27 | 74 | 74 | 59 | 6 rechazadas |
| mié 28 | 78 | 78 | 64 | 22:00 (mudanza a `E:`; también 22:15) |
| jue 29 | 78 | 78 | 63 | 19:45 (reinicio) y 21:30 (rechazada) |
| vie 30 y sáb 31 | 80 cada día | 80 | 65 | nada |
| dom 1 de nov | 33 | 33 | 25 | apagados: 04:45-13:15, 18:45-19:30 y 20:45-22:15 |

- **Resumen de cobertura:**
  - 7 días tienen las 65 marcas de 06:00 a 22:00 seguidas.
  - En otros 4 faltan de 1 a 6, por fotos rechazadas, la mudanza y un reinicio.
- **Huecos:** todos los huecos sin foto coinciden con apagados o reinicios en el registro del sistema (eventos 1074, 13 y 12). Con la PC apagada, el modo `despertar` no puede hacer nada; solo despierta de la suspensión.
- **Fotos nocturnas:** solo hay una entre las 00:45 y las 04:30 (18 de octubre, 00:45).
- **Estado al cierre:** el 1 de noviembre la tarea volvió a modo `normal`: `ecobici-gbfs` cada 15 min y sin despertar la PC, y sin `ecobici-gbfs-tarde`. Siguió habilitada hasta el 2 de noviembre: su última corrida fue a las 11:45 de ese día, y después quedó deshabilitada (`Disabled`, revisado a las 12:33). `Enable-ScheduledTask -TaskName ecobici-gbfs` la reanuda.

Instalarla, desde la raíz del repo en PowerShell (queda en modo `normal`):

```powershell
$root = (Resolve-Path .).Path
$now = Get-Date
$start = $now.Date.AddMinutes([math]::Ceiling($now.TimeOfDay.TotalMinutes / 15) * 15)
$action = New-ScheduledTaskAction -Execute "$root\.venv\Scripts\pythonw.exe" -Argument "tools\gbfs_local.py" -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -Once -At $start -RepetitionInterval (New-TimeSpan -Minutes 15)
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 5) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName "ecobici-gbfs" -Action $action -Trigger $trigger -Settings $settings
```

Operarla:

```powershell
Get-ScheduledTaskInfo -TaskName ecobici-gbfs          # última corrida, resultado (0 = bien) y próxima
Disable-ScheduledTask -TaskName ecobici-gbfs          # pausarla (en modo despertar, también ecobici-gbfs-tarde)
Enable-ScheduledTask -TaskName ecobici-gbfs           # reanudarla
.\tools\gbfs_tarea.ps1 normal; Unregister-ScheduledTask -TaskName ecobici-gbfs -Confirm:$false   # quitarla (cuando la Function recolecte)
```

## Recolector a 15 min y registro vacío (revisión del 2026-12-08)

Listado de bronze en Azure del 1 al 8 de diciembre (hasta las 19:30 UTC del 8): 1,472 fotos de `station_status` aceptadas y 79 rechazadas, cada una con su motivo.
- **El cambio a 15 min:** la última foto a 5 min se guardó a las 04:00:03 UTC del 5 y la primera a 15 min a las 04:15:05. Desde ahí todas caen en :00, :15, :30 y :45, de 2 a 55 s después de su `last_updated` (mediana de 11 s). Todas las rutas coinciden con su `last_updated`.
- **Ninguna marca sin ejecución:** desde las 04 UTC del 5 hay 88 horas UTC. En 71 caen las 4 fotos aceptadas, y en las otras 17 los rechazos completan las 4 marcas (salvo las 19 UTC del 8, en curso al listar).
- **Rechazos:** 33 son el ±1 de siempre en 2 estaciones (de 0 a 12 por día). Los otros 46 traen el registro vacío (`EC-15`):
  - la 377 (`short_name` 169, CE-169 Prosperidad-Progreso), el 5 a las 15:15 UTC, una foto;
  - la 518 (`short_name` 691, CE-691 Melchor Ocampo - Dulce Olivia), **45 fotos seguidas** del 7 a las 23:15 al 8 a las 10:15 UTC (del 7 a las 17:15 al 8 a las 04:15 CDMX). Fueron 11 h sin ninguna foto válida, de ellas unas 7 en horario de servicio. A las 00:30 y 01:30 coincidió con un ±1 en otras dos estaciones.
  - En la foto aceptada de las 22:59 UTC, la 518 tenía 11 bicis y 11 anclajes. En la de las 10:29 volvió con 0 bicis disponibles, 20 deshabilitadas, 3 anclajes y sin renta.
- **Refrescos de `station_information`:** cada rechazo y cada foto con ±1 vuelven a bajarlo. Del 1 al 8 de diciembre se guardaron de 62 a 167 por día (889 en total).
- **La lista en vivo** no usó esas fotos: salta las estaciones con `last_reported` de más de 1 h, y una foto vieja no publica lista (`stale_snapshot`).

### Recuperación de rechazados (`ecobici gbfs-recover`, 0.1.10)

- **Qué hace:** revalida las fotos de `_rechazados/station_status/` con la regla de hoy. Usa el `station_information` vigente a la hora de la foto (el último con `last_updated` menor o igual) y, si con ese no cuadra, el primero publicado hasta 120 s después, como silver.
- **Lo que pasa** se guarda en bronze con la misma ruta y los mismos bytes que habría escrito el recolector. Correrlo dos veces da `duplicate`. El rechazado se queda donde está.
- **Lo que no pasa** queda como `still_rejected`, con el motivo.
- **Opciones:** `--since` filtra por el día UTC de descarga, y `--dry-run` muestra qué se guardaría sin escribir.
- **Con el lake local** (vista previa del 2026-12-08): de los 10 rechazos de octubre, recupera los 4 de la 389 y deja los 6 del ±1.
- **Silver inserta lo recuperado** en su siguiente corrida. Desde 0.1.13 silver solo lee los días nuevos, así que la recuperación deja una marca en `bronze/gbfs/recoveries/` con el día más viejo recuperado, y la ventana de silver empieza ahí.

## Fuentes
- Temporizador (decoradores v2, `%AppSetting%`, NCRONTAB, sin reintento, zona horaria en Flex): <https://learn.microsoft.com/en-us/azure/azure-functions/functions-bindings-timer>
- Referencia de Python (estructura, `requirements.txt`, pruebas, llamada directa con `azure-functions>=1.21`): <https://learn.microsoft.com/en-us/azure/azure-functions/functions-reference-python>
- Versiones de Python soportadas (3.13 GA hasta oct-2029): <https://learn.microsoft.com/en-us/azure/azure-functions/supported-languages>
- Extension bundles: <https://learn.microsoft.com/en-us/azure/azure-functions/extension-bundles>
- `azure-functions` 2.0.0 (misma API que 1.x, Python 3.13+): <https://github.com/Azure/azure-functions-python-library/releases/tag/2.0.0>
- Programador de tareas desde PowerShell: <https://learn.microsoft.com/en-us/powershell/module/scheduledtasks/register-scheduledtask> y <https://learn.microsoft.com/en-us/powershell/module/scheduledtasks/new-scheduledtasksettingsset>
- `-WakeToRun` y los disparadores con repetición: <https://learn.microsoft.com/en-us/powershell/module/scheduledtasks/new-scheduledtasksettingsset> y <https://learn.microsoft.com/en-us/powershell/module/scheduledtasks/new-scheduledtasktrigger>
