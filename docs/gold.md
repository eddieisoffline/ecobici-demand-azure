# Capa gold

Tablas Delta para el pronóstico (`docs/pronostico.md`), el riesgo de desabasto (`docs/riesgo.md`) y Power BI. Salen de silver (`docs/silver.md`). El código está en `spark_jobs/gold.py`, y las reglas de cobertura en `src/ecobici/coverage.py`, que se prueba sin Spark.

```powershell
docker compose run --rm spark python -m spark_jobs.gold                         # data/lake/silver → data/lake/gold
docker compose run --rm spark python -m pytest -q tests/spark/test_gold.py      # pruebas
```

**Opciones de la línea de comandos:**
- `--gbfs-interval-min`: la cadencia de las fotos (15 por defecto; 5 en el primer mes en Azure; máximo 60).
- `--shuffle-partitions`: 8 por defecto, en modo local.
- `--driver-memory`: 2g por defecto.
- `--no-vacuum`.
- `--force`: reconstruye aunque no hayan cambiado los viajes ni las estaciones (ver "Cuándo se salta").

## Cómo se arma

- **Reconstrucción completa:** cuando corre, gold se rehace entero (overwrite, partición por mes local). Desde 0.1.5 se salta si no cambió nada de lo que decide la demanda (ver "Cuándo se salta").
- **Rango:** del primer día del primer mes cargado en silver al último día del último. Hoy es de 2022-07-01 a 2026-09-30.
  - Los retiros de antes del rango no entran y se cuentan aparte (`pickups_outside_range`), sin que sean error. Por ejemplo, los de mayo y junio de 2022 que trae el archivo de 2022-08.
- **Hora local:** la hora es la local de CDMX (`pickup_local`, `dropoff_local` y `snapshot_local`).
  - El 2022-10-30, la hora repetida de las 01:00 cae en el cierre nocturno y se junta en una sola.
- **Unión con el GBFS:** los viajes se unen con el feed por `short_name` (`check_join_key`, `docs/contratos.md`).

### Cobertura de cada día

silver.trips guarda cada viaje en el archivo del mes en que **llegó**. Por eso un día puede tener sus llegadas completas y sus retiros no. Cada fila de gold trae el estado de su día:

| Estado | Llegadas del día D | Retiros del día D |
| --- | --- | --- |
| `complete` | el archivo del mes de D trae llegadas ese día | hay llegadas en D y en D + 1 |
| `partial` | — | hay llegadas solo en D o solo en D + 1 |
| `missing` | no hay llegadas | no hay llegadas en D ni en D + 1 |

- **Por qué D + 1:** un viaje retirado en D puede llegar al día siguiente, y si D es fin de mes, viene en el archivo del mes siguiente.
- **Por hora:** el estado es `partial` cuando ese día hay viajes con fecha pero sin hora (2022-09, `EC-02`). En la tabla por día esos viajes sí cuentan.
- **Los conteos siempre son los reales de silver,** rellenos con 0, y el estado dice si se puede confiar en ellos. Un día `missing` no es demanda cero, es sin dato (`EC-01` y `EC-03`). El pronóstico debe usar solo días `complete`.
- **Lo que queda `partial` o `missing` con los datos de hoy:**
  - `missing`: del 16 al 31 de mayo de 2024 y febrero de 2025.
  - `partial`, por el día D + 1 que falta: el 15 de mayo de 2024, el 31 de enero de 2025, el 28 de febrero de 2025 (sus viajes que llegan el 1 de marzo) y el 30 de septiembre de 2026 (hasta que llegue el archivo de 2026-10).
  - `partial`, por los viajes sin hora: todos los días de 2022-09 en la vista por hora.

### Estaciones

- **Cuáles:** cada ID que sale en silver.trips.
- **Relleno de ceros:** solo entre su primer y su último día con actividad dentro del rango. Antes de existir, una estación no tiene demanda cero: no tiene dato.
- **`in_dim_station`:** el ID es un `short_name` de `dim_station`, en cualquier versión.
  - Quedan en falso las 9 estaciones retiradas de 2022, `1000`, `1002`, los kioscos, las `Temporal` y `4422222` (`docs/reglas_viajes.md`). Están en gold para que la conciliación cubra todos los viajes; el modelo las filtra.
- **`is_current`:** la estación está en el feed hoy.

## Tablas

Todas viven en `<lake>/gold/<tabla>` y, salvo `reconciliation`, se parten por `month` (`AAAA-MM` local).

### `demand_station_hour`

Una fila por estación, día y hora local (las 24 horas, dentro de la vida de la estación).

| Columna | Qué es |
| --- | --- |
| `station`, `date_local`, `hour_local`, `hour_start` | la llave; `hour_start` es timestamp_ntz local |
| `pickups`, `arrivals` | retiros y llegadas con hora; 0 si no hubo |
| `net_flow` | `arrivals − pickups` |
| `is_service_hour` | falso de 01 a 04 h, el cierre nocturno (de 00:30 a 05:00) |
| `pickups_coverage`, `arrivals_coverage` | estado por hora del día (arriba) |
| `in_dim_station`, `is_current` | banderas de la estación |

### `demand_station_day`

Lo mismo por día, con `pickups_coverage` y `arrivals_coverage` por día. Incluye los viajes sin hora, por `pickup_date` y `dropoff_date`.

### `availability_station_hour`

Una fila por estación y hora local **con observación** (no se rellena), a partir de `silver.station_status`.

- **Duración de cada foto:** vale hasta la siguiente foto de la misma estación, con un tope de un intervalo (15 min por defecto). Más allá es hueco, no observación.
- **Corte por hora:** el tramo se parte en el borde de la hora local; por eso el intervalo no puede pasar de 60 min.

| Columna | Qué es |
| --- | --- |
| `minutes_observed` | minutos de la hora cubiertos por fotos |
| `minutes_empty` | en horario de servicio, instalada, rentando y con 0 bicis disponibles |
| `minutes_full` | en horario de servicio, instalada, recibiendo y con 0 anclajes disponibles |
| `minutes_out_of_service` | no instalada o sin rentar |
| `minutes_stale` | con `last_reported` de más de 1 h (`is_stale`) |
| `bikes_min`, `bikes_mean`, `bikes_last` | bicis disponibles: mínimo, media ponderada por minutos y la última de la hora |
| `capacity` | la vigente en la última foto de la hora |
| `snapshots` | fotos tomadas dentro de la hora |

Vacía y llena no cuentan en el cierre nocturno: ahí la estación está cerrada, no desabastecida (`EC-07`).

### `system_hour`

Una fila por hora local:
- **De los viajes:** `pickups`, `arrivals`, `stations_with_pickups` y la cobertura del día.
- **Del feed:** `stations_observed`, `bikes_available` (la suma de `bikes_mean`) y `station_minutes_empty` y `station_minutes_full`.
- **Las horas de los viajes y las del feed se unen con un full outer join.** Hoy no se traslapan: los viajes llegan hasta 2026-09 y las fotos empiezan en 2026-10. Por eso las horas de octubre tienen la parte del feed y la de viajes queda nula.

### `reconciliation`

Gold contra silver, por mes y por chequeo, sin tolerancia:

| Chequeo | Gold | Silver |
| --- | --- | --- |
| `hour_pickups` | suma de `pickups` por hora | viajes con estación y hora de retiro, por mes de retiro |
| `hour_arrivals` | suma de `arrivals` por hora | lo mismo con la llegada |
| `day_pickups` | suma de `pickups` por día | viajes con estación y fecha de retiro (incluye los sin hora) |
| `day_arrivals` | suma de `arrivals` por día | lo mismo con la llegada |
| `system_pickups` | suma de `system_hour` | suma de `demand_station_hour` |

**Si un chequeo no cuadra:**
- las tablas de gold vuelven a la versión anterior con `RESTORE TABLE ... TO VERSION AS OF`;
- queda un error `gold.reconciliation` en `silver/contract_incidents`;
- el job sale con 1.

La corrida que sí cuadra borra ese incidente. Si gold no tenía versión anterior (la primera corrida), no hay a qué volver: queda la tabla y el error.

## Corrida real (2026-10-20, contenedor, `data/lake`)

**Tiempo y memoria:** `python -m spark_jobs.gold` tardó 8 min 14 s, con salida 0. La VM de WSL llegó a 4,226 MB, y en 10 de 49 muestras (cada 10 s) el equipo tuvo menos de 0.5 GB libres.

**Resultado:**
- **Rango:** de 2022-07-01 a 2026-09-30, es decir 1,553 días.
- **Tamaños:** `demand_station_hour` tiene 22,518,360 filas (938,265 días-estación × 24) y `demand_station_day`, 938,265. Gold ocupa 119 MB.
- **Estaciones:** 702 con actividad dentro del rango, 677 de ellas en `dim_station`.
- **Unión:** sobre los 707 IDs de todos los viajes, 677 coinciden por `short_name`. Por `station_id` coinciden 552, y 550 de esos apuntan a otra estación.
- **Conciliación:** 255 chequeos (51 meses × 5) y 0 diferencias. Las horas suman 67,653,230 retiros y 67,656,314 llegadas.
- **Fuera del rango:** quedaron 3,071 retiros, casi todos de mayo y junio de 2022.
- **Cobertura de los retiros por día:** 1,506 días `complete`, 5 `partial` y 42 `missing`.
  - `missing`: del 16 al 30 de mayo de 2024 y del 1 al 27 de febrero de 2025.
  - `partial`: el 15 y el 31 de mayo de 2024, el 31 de enero y el 28 de febrero de 2025 y el 30 de septiembre de 2026.
  - Se revisó día por día; 2022-09 queda `complete` por día y `partial` por hora.
- **Retiros fuera de horario:** hay 2,899 entre la 01 y las 04 h, 2,720 de ellos en abril de 2023 ([reglas_viajes.md](reglas_viajes.md)). La rejilla de 24 horas los cuenta.
- **Horas sin retiros:** en las estaciones de `dim_station`, en horario de servicio y en días `complete`, el 25.6 % de las horas no tiene ningún retiro.
- **Disponibilidad:** 35,204 horas-estación de 677 estaciones, con 1,629,822 minutos observados, 203,996 vacía y 29,602 llena.
- **`system_hour`:** 37,324 horas, que incluyen las de octubre de 2026, que solo tienen datos del feed.

## Mantenimiento

Al final de silver y de gold corre `VACUUM` con la retención por defecto de 7 días. Borra los archivos que ya no usa ninguna versión reciente, como los que deja `replaceWhere` al reemplazar un mes de viajes o el overwrite de gold.
- No se baja la retención ni se toca `retentionDurationCheck`.
- **Velocidad en local:** `VACUUM` reparte el listado de archivos en `spark.sql.sources.parallelPartitionDiscovery.parallelism` tareas, 10,000 por defecto.
  - En `local[2]` eso tomaba de 21 a 31 s por tabla chica; con 8 (en `spark_jobs/session.py`), 1.2 s.
  - Sin ese ajuste, el CI tardó 34 min 27 s (run 39669652071), porque las pruebas corrían silver muchas veces con `VACUUM`. Con el ajuste, y con `VACUUM` solo en las dos pruebas dedicadas, bajó a 11 min 52 s (run 39676649865).
  - En Databricks no se ha medido por separado.
- Hasta el 2026-10-27 no libera nada, porque las versiones viejas de `silver/trips` son del 19 y 20 de octubre.

## Corrida en Azure (2026-11-09)

La salida completa de la tarea `570832595498744`, corrida `684424188379814`, confirma **255 chequeos de conciliación y 0 diferencias**, sin restauraciones, errores ni avisos de gold. Los 38 avisos de la corrida anterior de silver corresponden a otra etapa y se conservan en su registro.

| Tabla | Filas |
| --- | ---: |
| demand_station_hour | 22,518,360 |
| demand_station_day | 938,265 |
| availability_station_hour | 215,963 |
| system_hour | 37,591 |
| reconciliation | 255 |

Los conteos de demanda por hora y día y el número de diferencias de conciliación coinciden con los tres campos disponibles de gold en `dist/local_reference.json`. Es una comparación de los resúmenes recibidos; no una comparación fila por fila de las tablas.

Rango de viajes: 2022-07-01 a 2026-09-30, 702 estaciones con actividad y 677 en la dimensión. Cobertura de retiros: 1,506 días completos, 5 parciales y 42 sin dato; 3,071 retiros fuera de rango. De los 707 IDs de viajes, 677 coinciden por `short_name`; por `station_id` coinciden 552, de los cuales 550 corresponden a otra estación.

Mantenimiento confirmado para las cinco tablas. El programa reportó 111 s internos; Databricks reportó 282 s de ejecución y 245 s de preparación. Son mediciones de distinto alcance. Disponibilidad y las métricas de riesgo tienen más fotos que la referencia local histórica.

## Fuentes

- `VACUUM` (7 días por defecto; `retentionDurationCheck`): <https://docs.databricks.com/aws/en/delta/vacuum>
- `RESTORE TABLE ... TO VERSION AS OF` (no se puede volver a versiones cuyos archivos borró `VACUUM`): <https://docs.databricks.com/aws/en/delta/history>

### Gold de Azure revisado (2026-11-17)

La tarea 422157319451402, corrida 911577116136332, cubre 2022-07-01–2026-10-31 y pasa 260 chequeos de conciliación con cero diferencias, cero restauraciones, cero errores y cero avisos. Registra 23,020,224 filas de demanda por hora, 959,176 por día, 400,107 de disponibilidad y 38,325 del sistema por hora. Demanda incluye 702 estaciones, 677 en la dimensión.

La cobertura de retiros registra 1,566 días completos, 15 sin dato y 3 parciales, frente a 1,537, 42 y 5 en la corrida del día 11. Se incorporó febrero de 2025 en Silver. Se mantienen 3,071 retiros fuera del rango. Las dos tablas de demanda tienen versión Delta 11. Tiempo interno de 135 s y mantenimiento confirmado de las cinco tablas.

### Gold del ciclo revisado (2026-11-18)

La tarea 20821691325627, corrida 808790569354204, pasa 260 chequeos sin diferencias, restauraciones, errores ni avisos. Conserva el rango 2022-07-01–2026-10-31, 23,020,224 filas de demanda por hora y 959,176 por día, con 702 estaciones y 677 en la dimensión. Disponibilidad registra 417,709 filas y sistema por hora 38,351.

La cobertura de retiros conserva 1,566 días completos, 15 sin dato y 3 parciales, y 3,071 retiros fuera del rango. Las tablas de demanda tienen versión Delta 14. Tiempo interno de 96 s y mantenimiento confirmado de las cinco tablas. Forecast reutiliza resultados sobre el contenido relevante de demanda.

## Cuándo se salta (0.1.5, preparado el 2026-11-19)

Con el job semanal, gold se reconstruía cada semana aunque no hubiera un CSV nuevo: el archivo de viajes llega una vez al mes. Decisión del 2026-11-19: gold corre solo si cambian los viajes o las estaciones.

- **Firma barata** (`gold_signature`, sin leer los viajes):
  - cada mes de `silver/trips_loads` con su sha256, estado, filas escritas y `processed_at`. Silver solo reprocesa un mes si cambió en bronze o con `--full`, y entonces cambia la firma. Los meses `rejected` se revisan en cada corrida y no entran a gold, así que van sin `processed_at`;
  - de `dim_station`: los `short_name` conocidos y vigentes (lo que usa `station_lifetimes`) y las parejas `station_id`–`short_name` (el contrato de la llave);
  - la cadencia de las fotos (`--gbfs-interval-min`) y la huella del código de gold (`spark_jobs/gold.py` y `ecobici/coverage.py`). Una wheel nueva por cambios en otro paso no obliga a reconstruir.
  - No usa versiones de silver: el `MERGE` de fotos y `VACUUM` las cambian en cada corrida.
- **Estado:** `gold/gold_run_state`, una tabla Delta de una fila con la firma, el resumen y la identidad (id y versión) de las cinco tablas. Se publica al final, después de `VACUUM`, y solo si la conciliación no tuvo diferencias.
- **Se salta si** la firma coincide y las cinco tablas siguen siendo las publicadas. Devuelve el resumen anterior con `status = "skipped"`, `built_at` (la corrida que lo armó) y los segundos de la comprobación, sin escribir ni hacer `VACUUM`.
- **Se reconstruye si** cambia algo de la firma, si alguna tabla cambió (por ejemplo, después de un `RESTORE` por conciliación) o con `--force`.
- **Consecuencia:** `availability_station_hour` y `system_hour` solo se actualizan cuando gold corre, es decir, al llegar un CSV. Risk no las usa: lee las fotos de silver.
- **Pruebas** (contenedor): una foto nueva sola deja gold `skipped` sin cambiar ninguna tabla, `--force` lo reconstruye y un mes nuevo de viajes también.
- **Primera corrida con 0.1.5:** no hay estado, así que gold se reconstruye una vez y publica el estado.

### Gold 0.1.5 en Azure (2026-11-19)

Corrida `1110891509493495`, tarea `794901394392362`.
- `status = "built"`: es la primera corrida sin estado, y publicó `gold_run_state`.
- 260 chequeos sin diferencias; demanda igual al día 18 (23,020,224 filas por hora y 959,176 por día).
- Ejecución de 309 s y 161 s internos. La corrida que debe salir `skipped` es la siguiente, sin CSV nuevo.

### Primer `skipped` en Azure (2026-11-20)

Corrida `893409356741861`, tarea `880400226005042`.
- `status = "skipped"`, con `built_at` del día A (2026-11-19T21:09:34.773818Z): 11 s internos y 22 s de ejecución, contra 309 s del día A y 109 s del día 18.
- Sin escrituras ni `VACUUM`: la demanda conserva la versión 17, y por eso Forecast reutilizó sin leer series.
- `availability_station_hour` se queda en 435,311 filas hasta la siguiente reconstrucción.
