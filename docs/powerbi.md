# Reporte en Power BI

El reporte lee las tablas que exporta la tarea `export` del job semanal (`spark_jobs/export.py`) al contenedor `powerbi` de la cuenta del lake, en Parquet y en modo importación. No hay SQL warehouse ni servicio de Power BI: es Power BI Desktop. El reporte con datos **no se publica**; solo la plantilla y las capturas ([condiciones de los datos](../README.md#datos-licencia-y-atribución)).

**Qué se versiona:** solo la plantilla `powerbi/ecobici.pbit`, que trae consultas, modelo, medidas y páginas, sin datos. El `.pbix` y el proyecto PBIP (`.pbip`, `*.Report/` y `*.SemanticModel/`, cuyo `.pbi/cache.abf` guarda los datos importados) quedan fuera del repo (`.gitignore`).

## La exportación

Cada tabla es una carpeta con **un solo archivo Parquet**, reescrita cada lunes después de Risk. Junto al archivo, Databricks deja `_SUCCESS` y marcadores `_committed_*` / `_started_*`: las consultas toman solo el `.parquet`.

| Tabla | Grano | Columnas principales |
| --- | --- | --- |
| `stations` | estación vigente del feed | `station` (el `short_name`, la llave de los viajes), `station_id`, `name`, `lat`, `lon`, `capacity` |
| `demand_day` | estación × día | `pickups`, `arrivals`, `net_flow`, `pickups_coverage`, `arrivals_coverage`, `in_dim_station` |
| `demand_profile` | estación × día de la semana (1 = lunes) × hora | `pickups_mean`, `arrivals_mean`, `days`; promedio de las últimas 8 semanas con días completos, solo horas de servicio |
| `system_hour` | hora local | `date_local`, `hour_local`, `hour_label`, retiros y llegadas, `stations_observed`, `bikes_available`, minutos vacíos y llenos |
| `forecast_metrics` | grano × objetivo × modelo × clase | `mae`, `rmse`, `mase_mean`, `mase_median`, `beats_baseline_share`, `is_baseline`, `selected` |
| `demand_class` | estación × objetivo | `adi`, `cv2`, `demand_class` |
| `forecast_daily` | estación × objetivo × día | `kind` (`backtest` o `next`), `origin`, `selected_model`, `actual`, `forecast` (modelo elegido) y `forecast_naive` |
| `risk_latest` | estación en el último corte de Risk | `as_of`, `bikes`, `docks`, `min_bikes_3h`, `risk_empty_3h`, `risk_full_3h`, `minutes_to_empty`, nombre y coordenadas |
| `rebalance_plan` | movimiento | `as_of`, `rank`, `from_station`, `to_station`, `bikes`, `km`, `reason`, `status` |
| `risk_evaluation` | evento × horizonte × método × partición × clase | `threshold`, `precision`, `recall`, `f1`, `average_precision`, … |
| `risk_evaluation_hour` | método × partición × hora (vaciado a 3 h) | `origins`, `positives`, `alarms`, `alarm_share`, `tp`, `fp`, `fn`, `tn`, `precision`, `recall` |
| `feed_quality_day` | día local | `snapshots`, `stations`, `stale_share`, `out_of_service_share`, `empty_share` |
| `contract_incidents` | incidencia | `contract`, `scope`, `level`, `known_issue`, `value`, `threshold`, `message`, `run_at` |
| `export_manifest` | tabla exportada | `table_name`, `rows`, `generated_at`, `package`, `risk_as_of`, `last_complete_day` |

**Fechas y horas:**
- Las fechas son `date`.
- Las horas locales de la Ciudad de México van como `hour_local` (entero) y texto `AAAA-MM-DD HH:MM` (`hour_label` y `as_of`), nunca como `timestamp_ntz`.

## Conexión

**Requisitos:**
- Power BI Desktop, en Windows.
- Una cuenta con lectura de datos en la cuenta del lake: Storage Blob Data Reader o Contributor. Quien aplica Terraform ya tiene Contributor.

**Conector:**
- Es el de Azure Data Lake Storage Gen2, con cuenta organizacional, en modo importación.
- Según la documentación, en Power BI Desktop solo acepta la ruta del contenedor, no una subcarpeta: por eso la exportación tiene su propio contenedor.

En Power BI Desktop: **Obtener datos → Consulta en blanco** y, en el Editor avanzado, primero un parámetro y una función, y luego una consulta por tabla.

```powerquery
// Parámetro (texto): ExportRoot
"https://stecobicilakexxxxx.dfs.core.windows.net/powerbi"
```

```powerquery
// Función: LoadTable
(name as text) as table =>
let
    Files = AzureStorage.DataLake(ExportRoot),
    Parquet = Table.SelectRows(Files, each
        Text.Contains([Folder Path], "/" & name & "/") and [Extension] = ".parquet"),
    Data = Parquet.Document(Parquet{0}[Content])
in
    Data
```

```powerquery
// Una consulta por tabla, con el nombre de la tabla, por ejemplo:
let Source = LoadTable("demand_day") in Source
```

**De dónde salen estas funciones:**
- `AzureStorage.DataLake(endpoint, [options])` "Returns a navigational table containing the documents found in the specified container and its subfolders" (learn.microsoft.com, referencia de Power Query M).
- El conector Parquet lee archivos de Azure Data Lake Storage Gen2 (learn.microsoft.com, conector Parquet).
- La documentación no tiene página de `Parquet.Document`. Su nombre aparece en el mensaje de error que cita la página del conector, junto con `Binary.Buffer` como salida para archivos grandes de otros orígenes.

**Tipos:** al cargar, revisa que `date_local`, `origin` y `last_complete_day` queden como fecha, y `rows`, `bikes` y los conteos como enteros.

## Modelo

- **`Fecha`:** una tabla de fechas en DAX que cubre `demand_day`, `forecast_daily` y `feed_quality_day`:
  ```dax
  Fecha =
  ADDCOLUMNS (
      CALENDAR (
          MIN ( demand_day[date_local] ),
          MAX ( MAX ( forecast_daily[date_local] ), MAX ( feed_quality_day[date_local] ) )
      ),
      "Año", YEAR ( [Date] ),
      "Mes", FORMAT ( [Date], "yyyy-MM" ),
      "Día de la semana", WEEKDAY ( [Date], 2 )
  )
  ```
- **Relaciones de uno a varios:**
  - `stations[station]` → `demand_day[station]`, `demand_profile[station]`, `forecast_daily[station]`, `risk_latest[station]`, `rebalance_plan[to_station]`;
  - `Fecha[Date]` → `demand_day[date_local]`, `system_hour[date_local]`, `forecast_daily[date_local]`, `feed_quality_day[date_local]`.
- **Independientes:** `forecast_metrics`, `risk_evaluation`, `risk_evaluation_hour`, `contract_incidents` y `export_manifest` se filtran con sus propias columnas.

## Medidas

```dax
Retiros = SUM ( demand_day[pickups] )
Llegadas = SUM ( demand_day[arrivals] )
Retiros por día = DIVIDE ( [Retiros], DISTINCTCOUNT ( demand_day[date_local] ) )
Retiros (días completos) =
    CALCULATE ( [Retiros], demand_day[pickups_coverage] = "complete" )
Retiros promedio por hora = SUM ( demand_profile[pickups_mean] )

MASE del modelo elegido =
    CALCULATE ( MAX ( forecast_metrics[mase_median] ),
        forecast_metrics[selected] = TRUE (), forecast_metrics[demand_class] = "all" )
MASE del ingenuo =
    CALCULATE ( MAX ( forecast_metrics[mase_median] ),
        forecast_metrics[model] = "seasonal_naive", forecast_metrics[demand_class] = "all" )
Error absoluto medio (modelo) =
    AVERAGEX ( FILTER ( forecast_daily, forecast_daily[kind] = "backtest" && forecast_daily[complete] ),
        ABS ( forecast_daily[actual] - forecast_daily[forecast] ) )
Error absoluto medio (ingenuo) =
    AVERAGEX ( FILTER ( forecast_daily, forecast_daily[kind] = "backtest" && forecast_daily[complete] ),
        ABS ( forecast_daily[actual] - forecast_daily[forecast_naive] ) )

Estaciones en alarma de vaciado =
    CALCULATE ( COUNTROWS ( risk_latest ), risk_latest[risk_empty_3h] = TRUE () )
Proporción en alarma = DIVIDE ( [Estaciones en alarma de vaciado], COUNTROWS ( risk_latest ) )
Bicis a mover = CALCULATE ( SUM ( rebalance_plan[bikes] ), rebalance_plan[status] = "paired" )
Necesidad sin cubrir = CALCULATE ( SUM ( rebalance_plan[bikes] ), rebalance_plan[status] = "unmet_need" )

Precisión de la alarma =
    DIVIDE ( SUM ( risk_evaluation_hour[tp] ), SUM ( risk_evaluation_hour[tp] ) + SUM ( risk_evaluation_hour[fp] ) )
Exhaustividad de la alarma =
    DIVIDE ( SUM ( risk_evaluation_hour[tp] ), SUM ( risk_evaluation_hour[tp] ) + SUM ( risk_evaluation_hour[fn] ) )
Proporción de orígenes en alarma =
    DIVIDE ( SUM ( risk_evaluation_hour[alarms] ), SUM ( risk_evaluation_hour[origins] ) )
Tasa de vaciado = DIVIDE ( SUM ( risk_evaluation_hour[positives] ), SUM ( risk_evaluation_hour[origins] ) )

Fotos sin reportar = AVERAGE ( feed_quality_day[stale_share] )
Fuera de servicio = AVERAGE ( feed_quality_day[out_of_service_share] )
Estaciones vacías (feed) = AVERAGE ( feed_quality_day[empty_share] )

Exportado el = MAX ( export_manifest[generated_at] )
Corte de Risk = MAX ( export_manifest[risk_as_of] )
```

**Filtros de las medidas:**
- En las de la alarma, filtra `risk_evaluation_hour[method] = "forecast"` y `[split] = "test"` en la página.
- En las del pronóstico, segmenta por `grain` y `target`.

## Páginas

Cada página lleva en una esquina `Exportado el` y `Corte de Risk`.

1. **Demanda:**
   - retiros por día, con `Fecha` y una línea de los días completos;
   - una matriz `demand_profile` de día de la semana × hora con `Retiros promedio por hora`;
   - retiros por hora del sistema (`system_hour`);
   - un segmentador de estación.
2. **Mapa de riesgo:** un mapa con `stations[lat]` y `[lon]`, coloreado por `risk_latest[risk_empty_3h]` y del tamaño de `min_bikes_3h`; las tarjetas `Estaciones en alarma de vaciado` y `Proporción en alarma`.
3. **Lista de rebalanceo:** una tabla de `rebalance_plan` ordenada por `rank`, con origen, destino, bicis, km, motivo y estado; las tarjetas `Bicis a mover` y `Necesidad sin cubrir`. Es la lista semanal del job. La lista en vivo (cada 15 min) queda en `gold/live/` del lake y no entra al reporte.
4. **Desempeño:**
   - **Pronóstico:** `MASE del modelo elegido` contra `MASE del ingenuo` por clase (`forecast_metrics`), y la línea de lo real contra el elegido y el ingenuo en `forecast_daily`.
   - **Alarma:** `Proporción de orígenes en alarma`, `Tasa de vaciado`, `Precisión de la alarma` y `Exhaustividad de la alarma` por `hour_local` (`risk_evaluation_hour`), en calibración y en prueba.
5. **Calidad del feed:** `feed_quality_day` por día (fotos, estaciones, sin reportar, fuera de servicio, vacías) y la tabla de `contract_incidents`.

## Capturas

Reporte actualizado con la exportación del 2026-12-07, con corte de Risk a las 07:00 hora de la Ciudad de México. Las cifras cambian con cada corrida de los lunes.

**Demanda:** retiros por día y por año, y el promedio por día de la semana y hora de las últimas 8 semanas con días completos.

![Página Demanda: tarjetas de retiros por día entre semana y en fin de semana, hora pico y estaciones intermitentes; línea de retiros por día, barras por año y matriz de día de la semana por hora](img/powerbi-demanda.png)

**Mapa de riesgo:** cada estación al corte, en rojo si se vacía en 3 h y en morado si se llena, con la lista de las primeras en vaciarse.

![Página Mapa de riesgo: mapa de la Ciudad de México con las estaciones por alarma, tarjetas de alarmas de vaciado y llenado, y tabla de las primeras en vaciarse](img/powerbi-mapa-riesgo.png)

**Lista de rebalanceo:** los movimientos del job semanal, en orden de prioridad, y las bicis que quedan sin pareja.

![Página Lista de rebalanceo: tarjetas de bicis a mover, necesidad sin cubrir y sobrante sin destino; barra de bicis por estado y tabla de movimientos](img/powerbi-rebalanceo.png)

**Desempeño:** el MASE del pronóstico contra el ingenuo estacional, lo real contra lo pronosticado, y la alarma de vaciado a 3 h por hora del origen en la partición de prueba. Esta corrida probó la alarma de viernes a domingo, con menos vaciados que en la calibración; por eso su precisión queda en 0.50 (ver [riesgo.md](riesgo.md)).

![Página Desempeño: barras de MASE del modelo elegido contra el ingenuo, línea de real contra pronóstico, tasa de vaciado y proporción en alarma por hora, precisión y exhaustividad por hora y tabla de vaciado a 3 h por método](img/powerbi-desempeno.png)

**Calidad del feed:** proporción diaria de estaciones sin reportar, fuera de servicio y vacías, con las fechas en que cambió la cadencia del recolector, y los avisos de los contratos de la última carga.

![Página Calidad del feed: tarjetas de días con fotos, errores y avisos de contrato; línea diaria de calidad del feed con los cambios de cadencia y tabla de avisos de la última carga](img/powerbi-calidad-feed.png)

## Actualizar y guardar

1. **Inicio → Actualizar.** Las credenciales de la cuenta organizacional quedan en Power BI Desktop, no en el archivo.
2. Guardar el `.pbix` fuera del repo, o en `powerbi/` (lo ignora `.gitignore`).
3. **Archivo → Exportar → Plantilla de Power BI** y guardar como `powerbi/ecobici.pbit`. Es lo que se versiona: al abrirla pide `ExportRoot` y vuelve a cargar los datos.
4. Para las capturas, tacha el nombre de la cuenta y los ids si aparecen. Van en `docs/img/`.
