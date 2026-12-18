# Pronóstico por estación

Pronóstico de retiros y llegadas por estación, por día y por hora, con backtesting de origen móvil contra el ingenuo estacional. Sale de gold (`docs/gold.md`) y alimenta el riesgo de desabasto (`docs/riesgo.md`) y Power BI.

**Dónde está el código:**
- `src/ecobici/forecasting.py`: modelos, clases, métricas y ventanas. Se prueba sin Spark.
- `spark_jobs/forecast.py`: arma las series, corre los modelos por estación con `applyInPandas` y agrega las métricas.

```powershell
docker compose run --rm spark python -m spark_jobs.forecast              # las 677 estaciones
docker compose run --rm spark python -m spark_jobs.forecast --sample 30  # prototipo con 30
docker compose run --rm spark python -m pytest -q tests/spark/test_forecast.py
```

**Opciones de la línea de comandos:**
- `--sample N`: N estaciones repartidas por turnos entre las clases de retiros (`sample_stations`).
- `--train-days`: 182 por defecto.
- `--origins`: 8 por defecto.
- `--horizon`: 7 por defecto.
- `--next-days`: 42 por defecto.
- `--shuffle-partitions`: 8 por defecto.
- `--driver-memory`: 2g por defecto.
- `--no-vacuum`.

## Datos de entrada

- **Tablas:** `gold/demand_station_day` y `gold/demand_station_hour`, solo con las estaciones de `dim_station` (`in_dim_station`).
- **Horas:** por hora, solo las horas de servicio (`is_service_hour`: las 00 y de las 05 a las 23 h), que son 20 por día. Las de 01 a 04 h casi siempre valen cero y no son demanda.
- **Objetivos:** `pickups` (retiros) y `arrivals` (llegadas). El riesgo de desabasto necesita los dos.
- **Último día:** es el último con retiros `complete` en gold. En la corrida de Azure del 2026-11-11 es el 2026-10-30. El 31 queda partial a la espera del archivo de noviembre.

## Ventanas

- **Backtesting:** 8 semanas de prueba de 7 días seguidas, que terminan en el último día completo. El origen es el primer día de cada semana.
  - En la corrida de Azure del 2026-11-11 van del 5 al 11 de septiembre hasta del 24 al 30 de octubre de 2026.
- **Entrenamiento:** los 182 días (26 semanas) anteriores al origen. El modelo no ve nada del origen en adelante, y una prueba lo revisa: cambiar los datos posteriores a un origen no cambia sus pronósticos.
- **Ventana incompleta:** si a una estación le falta un día `complete` en su entrenamiento, o no tiene los 182 días, ese origen se salta para ese grano y se cuenta en `skipped_windows`.
  - Hoy ningún entrenamiento toca los huecos de gold (mayo de 2024 y febrero de 2025).
- **`forecast_next`:** empieza el día siguiente al último completo y dura 42 días (en la corrida de Azure del 2026-11-11, del 2026-10-31 al 2026-12-11). Así cubre la espera hasta el siguiente archivo mensual de viajes.

## Clases de demanda

- **Método:** Syntetos-Boylan con ADI (periodos / periodos con demanda) y CV² (desviación poblacional / media, al cuadrado, de las demandas distintas de cero).
- **Umbrales:** 1.32 y 0.49. Dan `smooth`, `erratic`, `intermittent` y `lumpy`, más `no_demand` si no hubo ninguna.
- **Serie:** la horaria de servicio de los últimos 182 días hasta el último día completo, por estación y objetivo.
- **Para qué se usa:** la clase solo agrupa las métricas y decide el modelo de `forecast_next`. No entra a ningún ajuste.
  - Como se calcula con los últimos 182 días, incluye las semanas de prueba del backtesting.
- **Código:** se calcula en Spark (`demand_classes`). `classify_demand` es la versión pura, y una prueba revisa que den lo mismo.

## Modelos

| Grano | Modelo | Detalle |
| --- | --- | --- |
| día | `seasonal_naive` | ŷ(t) = y(t − 7). Es la línea base |
| día | `ets` | statsmodels `ExponentialSmoothing(trend=None, seasonal="add", seasonal_periods=7, initialization_method="estimated")` |
| día | `arima` | statsmodels `SARIMAX(order=(1,0,1), seasonal_order=(0,1,1,7))`, con órdenes fijos y sin búsqueda, para que el costo no dependa de los datos |
| hora | `seasonal_naive` | la misma hora, el mismo día de la semana anterior. Es la línea base |
| hora | `croston` | tamaño e intervalo suavizados aparte, con α = 0.1 |
| hora | `sba` | Croston × (1 − α/2) |
| hora | `tsb` | probabilidad de demanda (β = 0.1) × tamaño (α = 0.1) |

**Detalles comunes:**
- **Series por hora:** cada estación tiene 20 series, una por hora de servicio, con un valor por día. El ingenuo estacional es el lag 7 de cada una.
- **Pronósticos planos:** Croston, SBA y TSB dan el mismo valor en todo el horizonte. El perfil semanal no lo capturan, porque cada serie es de una sola hora.
- **Recorte:** los pronósticos se recortan a ≥ 0. Una serie de puros ceros pronostica cero sin ajustar nada.
- **Ajustes que fallan:** el pronóstico queda nulo y se cuenta en `failed_forecasts`, sin tumbar el job. Los avisos de convergencia de statsmodels se silencian; el resultado se mide igual.
- **Determinismo:** todos los modelos son deterministas. `SEED` queda fija en cada grupo por si algo usa aleatoriedad.

## Métricas

- **Por estación, objetivo, grano, modelo y origen:** MAE, RMSE y MASE, solo sobre días `complete`.
- **Escala de MASE:** el MAE del ingenuo estacional (lag 7) dentro de la ventana de entrenamiento de ese origen. En el caso horario se juntan las 20 series.
  - Con escala 0 (una serie que se repite exacta o puros ceros) la MASE queda nula.
- **MAPE no se usa:** con tantos ceros no está definido.
- **`forecast_metrics`:** promedia cada estación sobre sus orígenes y agrega por grano, objetivo, modelo y clase, más la clase `all`:
  - `stations`;
  - `mae`, `rmse` y `mase_mean` (medias entre estaciones);
  - `mase_median` (`percentile_approx`);
  - `beats_baseline_share`: la proporción de estaciones con MASE menor que la del ingenuo. Para el ingenuo queda nula.
- **Modelo elegido (`selected`):** por grano, objetivo y clase, el de menor MASE mediana; si empata, el ingenuo. Una estación cuya clase no tiene modelo elegido (`no_demand`) usa el de `all`.

## Tablas

Todas se reescriben enteras en cada corrida (overwrite) dentro de `gold/`.

| Tabla | Grano | Columnas |
| --- | --- | --- |
| `demand_class` | estación × objetivo | `adi`, `cv2`, `nonzero`, `periods`, `demand_class`, `window_start`, `window_end` |
| `forecast_backtest` | grano × objetivo × estación × modelo × origen × día (× hora) | `actual`, `forecast`, `complete`, `scale`; partición por `grain` |
| `forecast_metrics` | grano × objetivo × modelo × clase | las de arriba, `is_baseline` y `selected` |
| `forecast_next` | grano × objetivo × estación × modelo × día (× hora) | `forecast`, `demand_class` y `selected`; partición por `grain` |

`hour_local` es nula en el grano `day`. Al final, `VACUUM` con 7 días de retención en las cuatro tablas, como en gold.

## Corrida real (2026-10-21, contenedor, `data/lake`)

**Prototipo (`--sample 30`):** 99 s en total, de los que 75.7 s fueron ajustes de modelos, y ARIMA se llevó 52.9 s. Extrapolado a 677 estaciones daba unos 1,708 s de modelos, unos 14 min con los 2 núcleos de la sesión local (`local[2]`), más el resto del job. Con eso no hizo falta recortar nada.

**Corrida completa (sin `--sample`):**
- **Duración:** 909 s (15 min 9 s) dentro del job y 916 s con el arranque del contenedor. La VM de WSL llegó a 4,149 MB.
- **Ventanas:** último día completo, 2026-09-29. Hubo 8 orígenes, del 2026-08-05 al 2026-09-23, y `forecast_next` va del 2026-09-30 al 2026-11-10.
- **Cobertura:** 676 de 677 estaciones, con 0 pronósticos fallidos y 0 escalas de MASE nulas.
- **Estación saltada:** la 699 (`station_id` 626, CE-699 San Gregorio - Felipe Carrillo Puerto). No tiene viajes después del 2026-06-29, así que ninguna ventana tiene sus 182 días y se salta en las 9 de cada grano y objetivo: son las 18 de `skipped_windows`.
  - En las 165 fotos de silver (del 2026-10-15 al 2026-10-20) aparece instalada, sin renta ni retorno y con 0 bicis.
- **Filas:** `forecast_backtest` tiene 6,284,096 (19 MB) y `forecast_next` 4,713,072 (3.6 MB). De estas, 1,192,464 son del modelo elegido, para 676 estaciones por grano y objetivo.

**Tiempo de los modelos** (suma de los grupos, en los 2 núcleos):

| Grano | Modelo | Segundos |
| --- | --- | --- |
| día | `arima` | 1,065.3 |
| día | `ets` | 175.5 |
| día | `seasonal_naive` | 4.0 |
| hora | `tsb` | 80.2 |
| hora | `croston` | 77.1 |
| hora | `sba` | 76.4 |
| hora | `seasonal_naive` | 66.2 |

ARIMA es el 69 % de los 1,544.7 s de modelos. Es lo primero que hay que mirar si el job semanal en Databricks sale caro. La medición posterior en Azure se registra en la sección de la corrida del 2026-11-09.

### Clases de demanda

| Objetivo | smooth | erratic | intermittent | lumpy |
| --- | --- | --- | --- | --- |
| retiros | 256 | 165 | 112 | 144 |
| llegadas | 253 | 163 | 123 | 138 |

La clase depende sobre todo de si se cuentan las horas de cierre. Con la misma función (`classify_demand`) sobre gold, con retiros:

| Ventana | Horas | Estaciones | Horas en cero | smooth | erratic | intermittent | lumpy |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-09 | las 24 | 676 | 35.3 % | 50 | 15 | 330 | 281 |
| 2026-09 | de servicio | 676 | 22.4 % | 256 | 167 | 124 | 129 |
| 182 días | las 24 | 677 | 35.3 % | 45 | 21 | 323 | 288 |
| 182 días | de servicio (el job) | 677 | 22.4 % | 256 | 165 | 112 | 144 |

- **La primera fila reproduce exacto la medición del 2026-10-15** (330, 281, 50 y 15).
- **Las 4 horas de cierre** casi siempre valen cero. En 2026-09, contarlas deja con ADI de 1.32 o más a 611 de 676 estaciones (`intermittent` y `lumpy`); sin ellas son 253.
- **Sin ellas,** 256 estaciones quedan `smooth` y 165 `erratic`.
- **Las `erratic` son las de más demanda:** 105.7 retiros diarios en promedio (mediana 90.9), contra 89.6 de las `smooth`, 42.7 de las `lumpy` y 32.3 de las `intermittent`.
  - Su CV² alto viene sobre todo del perfil horario. Con la varianza dentro de cada hora del día, en lugar de la de todas las horas juntas, su CV² mediano baja de 0.583 a 0.408.
  - Así, 128 de las 165 quedarían por debajo de 0.49. En las `lumpy`, 72 de 144 siguen por encima: su variación no es solo el perfil horario.
  - Medido el 2026-10-21 con los retiros de los 182 días y las horas de servicio.
- **El job usa las horas de servicio,** porque solo esas se pronostican.

### Métricas del backtesting

MASE mediana entre estaciones (`mase_median`) y proporción de estaciones que le ganan al ingenuo estacional (`beats_baseline_share`). En la clase `all`:

| Grano | Objetivo | Ingenuo | ETS | ARIMA | Croston | SBA | TSB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| día | retiros | 0.969 | 0.732 (99.1 %) | **0.727** (99.3 %) | | | |
| día | llegadas | 0.972 | 0.734 (99.1 %) | **0.727** (99.6 %) | | | |
| hora | retiros | 0.982 | | | 0.852 (94.2 %) | **0.847** (95.1 %) | 0.851 (94.5 %) |
| hora | llegadas | 0.987 | | | 0.858 (89.8 %) | **0.854** (89.9 %) | 0.855 (90.1 %) |

**MAE por estación en la clase `all`:**
- **Por día:** el ingenuo erra en 14.5 retiros y ARIMA en 11.0.
- **Por hora:** el ingenuo erra en 2.22 retiros y SBA en 1.97.

**Modelo elegido por clase:**

| Grano | Objetivo | smooth | erratic | intermittent | lumpy |
| --- | --- | --- | --- | --- | --- |
| día | retiros | arima (0.725) | arima (0.726) | ets (0.725) | arima (0.726) |
| día | llegadas | arima (0.729) | arima (0.717) | ets (0.735) | arima (0.713) |
| hora | retiros | sba (0.820) | sba (0.893) | sba (0.820) | sba (0.883) |
| hora | llegadas | tsb (0.837) | sba (0.900) | sba (0.839) | tsb (0.902) |

**Lo que dicen las métricas:**
- **En todas las clases y granos, cada modelo le gana al ingenuo estacional.** Por día lo hace en 97 a 100 % de las estaciones.
  - Por día, la MASE mediana del modelo elegido es unos 25 % menor que la del ingenuo.
  - Por hora es de 7.3 a 16.5 % menor, según la clase: más en `smooth` e `intermittent` y menos en `erratic` y `lumpy`.
- **La clase más difícil por hora es `lumpy` en llegadas:** MASE mediana de 0.902 a 0.906, y le ganan al ingenuo en 76.1 % de las estaciones.
- **Entre los métodos para demanda intermitente casi no hay diferencia.** Croston, SBA y TSB quedan a menos de 0.01 de MASE mediana en cada clase, y la elección entre ellos es casi un empate.
  - En retiros `intermittent`, TSB tiene menor MASE media (0.818 contra 0.836 de SBA), pero SBA tiene menor mediana (0.820 contra 0.824). Se elige por la mediana.
- **ETS y ARIMA también están parejos:** de 0.003 a 0.017 de diferencia en la mediana. ARIMA cuesta 6 veces más tiempo que ETS.

## Paralelismo y memoria

- **Grupos:** `applyInPandas` recibe cada grupo (estación × objetivo) entero en memoria. Databricks advierte que un grupo muy grande o sesgado puede quedarse sin memoria, y que `maxRecordsPerBatch` no aplica a los grupos.
- **Tamaño:** aquí cada grupo trae unos 238 días × 21 filas (el día más 20 horas), unas 5,000 filas. Hay 1,354 grupos (677 × 2).
- **En local:** la sesión es `local[2]`, así que corren 2 grupos a la vez. El tiempo escala casi lineal con los núcleos. En Databricks serverless la asignación de cómputo la gestiona el servicio; los tiempos observados se registran por corrida.
- **Salida:** la del grupo es un `StructType` fijo (`OUTPUT`). Las filas de `timing` y `skip` viajan en la misma salida y se separan después por `kind`.

## Corrida en Azure (2026-11-09)

Salida sin truncar de la tarea `418104521032400`, corrida `684424188379814`. Último día completo: **2026-09-29**; las mismas 8 ventanas de backtesting y pronóstico de **2026-09-30 a 2026-11-10**.

- 677 estaciones consideradas, sin muestreo; no equivale a confirmar que las 677 recibieron pronóstico. Se reportan 18 ventanas omitidas por grano y 0 pronósticos fallidos. Las omisiones coinciden en cantidad con el caso local; el resumen no identifica las estaciones omitidas ni da conteos finales de las tablas.
- Las clases de ambos objetivos y las 20 selecciones de modelo coinciden con lo documentado en local.
- De los 28 valores comparados de `metrics_all` (MASE y proporción que mejora al ingenuo, para 14 combinaciones), 24 coinciden al redondeo publicado. Las cuatro diferencias son de ETS diario: MASE de retiros **0.731 frente a 0.732** local y de llegadas **0.733 frente a 0.734**; proporción que mejora al ingenuo **99.0 % frente a 99.1 %** en ambos objetivos. La causa de esa pequeña variación no se determinó.

| Grano / objetivo | MASE ingenuo | MASE del elegido | Modelo |
| --- | ---: | ---: | --- |
| Día / retiros | 0.969 | 0.727 | ARIMA |
| Día / llegadas | 0.972 | 0.727 | ARIMA |
| Hora / retiros | 0.982 | 0.847 | SBA |
| Hora / llegadas | 0.987 | 0.854 | SBA |

La salida agrega métricas para la clase `all` y enumera los modelos seleccionados por clase; no aporta las métricas numéricas completas de cada clase para una conciliación adicional.

**Tiempos:** 2,255 s internos (37 min 35 s), frente a 2,441 s de ejecución y 2 s de preparación en Databricks. La suma de tiempos de modelos es 2,098.0 s; ARIMA ocupa 1,661.6 s (**79.2 %**). Esa proporción no es una medición de DBU ni de costo. Mantenimiento confirmado para las cuatro tablas.

**Vigencia:** repetir la ejecución con los mismos viajes no desplaza el horizonte: termina el 2026-11-10 porque el último día completo sigue siendo septiembre. Antes de activar el horario, revisar la llegada del siguiente mes y comprobar que el pronóstico cubre el periodo de operación.

**Comprobación corregida del 2026-11-10:** la consulta no encontró manifiestos de octubre en bronze, pero el CSV sí está publicado. El catálogo inglés consultado inicialmente llega hasta septiembre; el [catálogo español](https://ecobici.cdmx.gob.mx/datos-abiertos/), revisado directamente a las 17:32 UTC (11:32 CDMX), incluye octubre. El [CSV de octubre](https://ecobici.cdmx.gob.mx/wp-content/uploads/2026/10/public_data_web_2026-10.csv) pasó la validación completa local: 1,599,384 filas, 0 malformadas y todos los arribos en octubre. Su ingesta en Azure y el nuevo pronóstico siguen pendientes. El horizonte depende del último día completo de viajes; deberá comprobarse después de procesar octubre. No se amplió manualmente el horizonte ni se lanzó otra ejecución.

## Fuentes

- pandas function APIs en Azure Databricks (`applyInPandas`, memoria por grupo, Arrow), revisada el 2026-10-21 y actualizada el 2026-09-11: <https://learn.microsoft.com/en-us/azure/databricks/pandas/pandas-function-apis>
- Databricks Runtime 18 LTS for Machine Learning (statsmodels 0.14.4, scipy 1.15.3): <https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/18ml>
- Databricks Runtime 18 LTS (pyarrow 21.0.0, scipy 1.15.3; sin statsmodels): <https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/18>
- statsmodels 0.14.4: `ExponentialSmoothing` y `SARIMAX`, <https://www.statsmodels.org/v0.14.4/>

## Reutilización de entrenamiento preparada en 0.1.4 (2026-11-12)

Forecast calcula una huella del contenido de las series que consume y de la configuración. Si coincide con un entrenamiento completo guardado y las cuatro tablas de resultados conservan su identidad y versión, devuelve el estado reused y utiliza ese pronóstico. Un cambio de demanda, cobertura, muestreo, ventanas, parámetros, versión del paquete o versión de Spark produce un nuevo entrenamiento. La CLI también permite forzar el recálculo.

La huella agrega cantidad de filas y dos hashes por fila mediante sumas en decimal y extremos. Es independiente del orden y de las particiones físicas. Se calculan los mismos modelos diarios y horarios cuando corresponde entrenar. Las lecturas de entrada se fijan a versiones Delta para que la huella y el ajuste consulten la misma instantánea de cada tabla. [Lecturas por versión de Delta](https://docs.delta.io/delta-batch/#query-an-older-snapshot-of-a-table-time-travel), [xxhash64 de Spark](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.xxhash64.html).

La tabla auxiliar gold/forecast_run_state guarda la huella, el resumen y las identidades y versiones de las cuatro salidas. Se publica después de completar las escrituras y su mantenimiento. Una salida modificada, una ejecución interrumpida o un resumen con pronósticos fallidos requiere recalcular. Las tablas creadas por versiones anteriores reciben su primer marcador después de un entrenamiento completo con 0.1.4.

Una reconstrucción de Gold con el mismo contenido permite reutilizar el entrenamiento. El resumen conserva trained_at y las fechas del horizonte, identifica la invocación como reused y presenta model_seconds vacío junto con training_model_seconds del entrenamiento original. Se conserva así la fecha real de entrenamiento al consultar los resultados.

La reutilización se activa desde la entrada normal del job. El entrenamiento se concentra en llegadas y correcciones de demanda histórica. La programación semanal puede comprobar las entradas y continuar con Risk a partir de los pronósticos disponibles.

### Verificación local

Pasaron 329 pruebas locales, con 8 omitidas y 2 deseleccionadas, y 13 pruebas de Forecast con Spark y Delta. Ruff y la comprobación del diff pasaron. Las pruebas verifican reconstrucción de Gold idéntica, conservación de métricas, selección y horizonte, correcciones históricas, cambios de parámetros y código, salidas alteradas o recreadas, publicación interrumpida, estados inválidos, fallos de ajuste y recálculo forzado.

Se midió en modo lectura la resolución de versiones, el último día completo y la huella de las series de Gold local. Con Spark iniciado, tardó **25.274 s**, para el intervalo **2026-02-04–2026-09-29**. La medición cubre la comprobación de entradas sobre la referencia local hasta septiembre. El tiempo de una ejecución reutilizada y su costo en Azure requieren medición adicional.

Wheel local 0.1.4 construida y verificada contra el código, con SHA256 8232706f211208af2038a0b7c0505d8b4b84b5ecbc26b94ab2378e441087c7d9. La configuración local de Terraform apunta a esa wheel. La wheel 0.1.4 quedó desplegada el 2026-11-12. Sus primeras ejecuciones en Azure están pendientes de validar.

### Reanudación

Commit y CI, revisión del plan para publicar 0.1.4 y medición en Azure de un entrenamiento completo y una invocación con demanda idéntica. El presupuesto mensual se comprobará con esas mediciones y los demás servicios. Costo Azure de este trabajo local de implementación y pruebas de 0 USD. Horario PAUSED y cargo de Risk del día 12 pendiente de aparecer.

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

### Forecast reutilizado tras reconstruir Gold (2026-11-17)

La tarea 312561596972164, corrida 911577116136332, confirma reused con cero fallos, model_seconds vacío y 13 s internos. Coinciden doce campos frente al entrenamiento inicial. Entre ellos están las 20 selecciones, los 28 valores publicados de métricas, trained_at, input_signature y el horizonte 2026-10-31–2026-12-11. Las identidades de las tablas de demanda se conservan y sus versiones pasan de 8 a 11. Los tiempos originales se conservan en training_model_seconds.

trained_at sigue en 2026-11-13T03:29:10.685026+00:00 y la huella en 11ce6cc63eb4bfd3524e626932efe2d8a3caad758b73c59bee7493efde99018a. El código lee las series desde el inicio de entrenamiento de la primera ventana, 2026-03-07, hasta el último día completo, 2026-10-30. Febrero de 2025 queda fuera de ese intervalo. El contenido relevante conserva la huella después de la carga histórica y la reconstrucción de Gold. La comparación corresponde a los resúmenes publicados. Ejecución de tarea de 25 s y preparación de 1 s.

### Forecast reutilizado en el ciclo del 18 de noviembre

La tarea 235143667356853, corrida 808790569354204, confirma reused, cero pronósticos fallidos y model_seconds vacío. Se compararon trece campos con la salida del día 17 y coinciden. Entre ellos están las 20 selecciones, los 28 valores publicados de métricas, trained_at, input_signature y training_model_seconds. Las tablas de demanda conservan sus identidades y avanzan de versión Delta 11 a 14.

trained_at sigue en 2026-11-13T03:29:10.685026+00:00 y la huella en 11ce6cc63eb4bfd3524e626932efe2d8a3caad758b73c59bee7493efde99018a. Se conservan último día completo 2026-10-30 y horizonte 2026-10-31–2026-12-11. El resumen registra 26 s internos, con 197 s de ejecución de tarea y 1 s de preparación. La comparación usa los resúmenes publicados.

## Reutilización sin leer las series (0.1.5, preparada el 2026-11-19)

En 0.1.4, cada reutilización leía las series de gold y calculaba la firma de contenido: 172 a 197 s de ejecución. Como gold se salta cuando no hay viajes nuevos (`docs/gold.md`, "Cuándo se salta"), sus tablas de demanda conservan la versión, y basta compararla.

- **Comprobación previa** (`cached_by_sources`, antes de `series()`): si el estado tiene las mismas identidades (id y versión) de `demand_station_day` y `demand_station_hour`, los mismos parámetros (`sample`, `train_days`, `origins`, `horizon` y `next_days`) y el mismo código de Forecast, y las cuatro salidas siguen siendo las publicadas, se reutiliza en el acto. El resumen dice `reuse_check = "source_versions"`.
- **Si no coincide:** sigue el camino de 0.1.4, con la firma de contenido. Si la demanda tiene el mismo contenido con otra versión (gold se reconstruyó igual), se reutiliza con `reuse_check = "content_signature"` y el estado se vuelve a publicar con las versiones nuevas, para que la siguiente corrida use la comprobación previa.
- **Código en vez de versión del paquete:** la firma ya no lleva la versión de la wheel, sino una huella del código que ajusta los modelos (`ecobici/forecasting.py`, `spark_jobs/forecast.py` y `spark_jobs/forecast_cache.py`). Una wheel nueva por cambios en Risk o en la Function no obliga a reentrenar.
- **Transición desde 0.1.4:** el estado de Azure lo publicó 0.1.4, con la firma de formato 1 y la versión del paquete. El ajuste de modelos no cambió entre las dos versiones (`git diff 94126da` no toca `ecobici/forecasting.py` ni `make_forecaster`), así que ese estado se acepta una vez con su firma vieja (`reuse_check = "legacy_signature"`) y se vuelve a publicar con la nueva. Sin esto, la primera corrida con 0.1.5 reentrenaría, a unos 1.02 USD.
- **Pruebas** (contenedor): con la demanda sin reescribir, una segunda corrida reutiliza aunque leer las series falle; otros parámetros sí leen las series; el estado de 0.1.4 se acepta solo si no trae `code`.

### Transición desde 0.1.4 validada en Azure (2026-11-19)

Corrida `1110891509493495`, tarea `460791780180282`.
- `reused` con `reuse_check = "legacy_signature"`: el estado de 0.1.4 se aceptó sin reentrenar.
- Se conservan `trained_at` (2026-11-13T03:29:10.685026Z), las 20 selecciones y el horizonte hasta el 2026-12-11, con 0 fallas.
- 20 s internos y 33 s de ejecución, contra 197 s el día 18.
- La siguiente corrida, con gold `skipped`, debe reutilizar con `source_versions` sin leer las series.

### Primera reutilización por `source_versions` en Azure (2026-11-20)

Corrida `893409356741861`, tarea `802580351392703`.
- `reused` con `reuse_check = "source_versions"`: no leyó las series. 9 s internos y 22 s de ejecución, contra 197 s del día 18.
- Conserva `trained_at`, las 20 selecciones y `metrics_all`. La salida trae `settings`, `code` (`2ec4f1de378e1a31`) y la firma de formato 2 (`7142dd0f…`) que publicó el día A.

## ARIMA fuera del registro diario (0.1.6, preparada el 2026-11-21)

Decisión del 2026-11-21, para que un mes normal quede debajo de 5 USD con margen (`docs/costos.md`, escenario del 2026-11-21).
- **Qué cambia:** `DAILY_MODELS` queda con `seasonal_naive` y `ets`. `fit_arima` se conserva para reproducir los backtests anteriores, pero ya no se ajusta ni compite en la selección.
- **Por qué ARIMA:**
  - fue 1,693.3 de los 2,125.9 s de modelos del entrenamiento en Azure del 2026-11-13 (79.7 %);
  - en el backtest de ese entrenamiento, ETS queda a 0.003 de MASE mediana en retiros por día (0.861 contra 0.864) y a 0.006 en llegadas (0.849 contra 0.843);
  - Risk no lo usa: lee solo el grano hora (`selected` y el ingenuo), donde se eligió SBA en todas las clases.
- **Qué cambia en las tablas:** en el grano día, las clases que elegían ARIMA pasan a elegir ETS o el ingenuo, lo que gane en MASE; `forecast_backtest` y `forecast_metrics` dejan de tener filas de `arima`. El grano hora no cambia.
- **Reentrenamiento:** cambia `ecobici/forecasting.py`, que es parte de la huella de Forecast, así que la primera corrida con 0.1.6 reentrena. Así se mide el costo del entrenamiento sin ARIMA. El incremento medido con ARIMA era de 0.960885 USD; el ahorro esperado es una estimación hasta medirlo.
- **Pruebas:** el registro diario sin `arima`, y ETS y ARIMA deterministas y no negativos llamados directo. Host: 347 aprobadas y 10 omitidas. La de conteos de Forecast con Spark ahora usa los registros de modelos ([despliegue.md](despliegue.md)); el CI la confirma.

### Entrenamiento sin ARIMA en Azure (2026-11-23)

Primera corrida programada (`905101712159588`), tarea `1047340372522316`.
- `trained` porque cambió la huella del código, con la misma demanda (versión 17, hasta el 2026-10-30).
- **Tiempo:** 421.8 s de modelos contra 2,125.9 s del entrenamiento del 13 (−80.2 %), y 786 s de ejecución contra 2,474 s (−68.2 %).
- **Selección:** ETS en todas las combinaciones diarias y SBA en todas las horarias.
- **Métricas:** las mismas de ETS y del grano hora que en el entrenamiento anterior. ETS diario: MASE de 0.861 en retiros y 0.849 en llegadas, contra 1.141 y 1.126 del ingenuo.
- **Costo:** pendiente de la consulta del 24.

### Reentrenamiento con el CSV de noviembre (2026-12-07)

Corrida programada `351462535172268`, tarea `588531076659901`.
- `trained` porque cambió la demanda: `source_versions` 20 en día y hora (17 en el entrenamiento del 23 de noviembre), con último día completo el 2026-11-29.
- **Ventanas:** 8 semanas del 2026-10-05 al 2026-11-29; `forecast_next` del 2026-11-30 al 2027-01-10. 677 estaciones, 0 pronósticos fallidos y 4 ventanas omitidas por grano.
- **Tiempo:** 444.2 s de modelos (ETS 147.1, TSB 78.5, Croston 75.1, SBA 74.3, ingenuo horario 65.1 e ingenuo diario 4.1) contra 421.8 s del 23; 620 s internos y 766 s de ejecución contra 786.
- **Selección:** ETS en todo el grano día y SBA en el grano hora, salvo retiros `lumpy`, donde gana TSB.
- **Métricas** (MASE mediana, `all`):
  - ETS: 0.929 en retiros y 0.930 en llegadas, contra 1.246 y 1.243 del ingenuo. Le gana al ingenuo en el 99.3 % y el 99.6 % de las estaciones.
  - SBA: 0.887 en retiros y 0.900 en llegadas, contra 1.033 y 1.041. Le gana en el 96.3 % y el 91.0 %.
  - No se comparan directo con el 0.861 del 23: la ventana de backtesting es otra (hasta el 29 de noviembre contra hasta el 30 de octubre).
- **Clases** (retiros / llegadas): smooth 230 / 245, erratic 175 / 155, lumpy 158 / 142 e intermittent 114 / 135.
- **Costo:** pendiente de la consulta del 2026-12-08.
