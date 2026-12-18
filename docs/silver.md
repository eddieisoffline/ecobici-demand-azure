# Capa silver

Tablas Delta construidas desde bronze con Spark. El código está en `spark_jobs/silver.py` y corre en el contenedor de `docker/spark`, que tiene la misma versión de Spark y Delta que Databricks Runtime 18 LTS (`docs/entorno.md`). En Databricks es la primera tarea del job semanal ([infra.md](infra.md)).

```powershell
docker compose run --rm spark python -m spark_jobs.silver                 # data/lake → data/lake/silver/
docker compose run --rm spark python -m spark_jobs.silver --full          # vuelve a cargar todos los meses
docker compose run --rm spark python -m pytest -q -m spark                # pruebas de Spark
```

`--lake` acepta una ruta local o un URI (`abfss://...`). `--driver-memory` (por defecto `2g`) solo aplica en modo local.

**`VACUUM`:** al final de cada corrida se limpian las tablas de silver con la retención por defecto de 7 días (`--no-vacuum` lo salta). Ver "Mantenimiento" en [gold.md](gold.md).

**Memoria:** en local, con 3g y la VM de WSL sin límite, el equipo se quedó sin memoria. Con 2g y la VM limitada a 5 GB alcanzó para los 50 meses. El límite se pone en `%UserProfile%\.wslconfig` con `[wsl2]` y `memory=5GB`, y se aplica al reiniciar WSL.

## Tablas

Todas viven en `<lake>/silver/<tabla>`.

| Tabla | Una fila por | Escritura | Partición |
| --- | --- | --- | --- |
| `dim_station` | versión de estación | se reconstruye completa en cada corrida | ninguna |
| `station_status` | estación y foto del feed | MERGE por `snapshot_date`, `snapshot_ts` y `station_id`: inserta fotos nuevas y actualiza `short_name` o `capacity` si cambiaron | `snapshot_date` (UTC) |
| `station_information` | estación y foto de `station_information` (0.1.13) | `replaceWhere` de los días leídos | ninguna |
| `gbfs_state` | una sola fila: hasta qué día se cargó el feed (0.1.13) | se reemplaza al final de cada corrida | ninguna |
| `trips` | viaje | `replaceWhere` por `file_month` | `file_month` |
| `trips_loads` | mes de bronze | MERGE por `file_month` | ninguna |
| `contract_incidents` | contrato y alcance | MERGE por `contract` y `scope`; borra las que ya no aplican en lo que se volvió a evaluar ([contratos.md](contratos.md)) | ninguna |

Cada lote pasa por los contratos de datos antes de escribirse ([contratos.md](contratos.md)): un mes de viajes con un error no se escribe, y una foto con error de identidad no entra.

Los nombres de columna van en inglés, como el resto del código.

### `dim_station`

Sale de **todas** las fotos de `station_information`. Desde 0.1.13 se leen de `silver/station_information`, que las acumula, y no de los JSON de bronze.

- **Versiones:** se llevan por `station_id`, el ID interno del GBFS. Hay versión nueva cuando cambia `short_name`, `name`, `lat`, `lon` o `capacity`, o cuando la estación vuelve después de faltar en una foto.
- **Columnas:** `station_id`, `short_name`, `name`, `lat`, `lon`, `capacity`, `version`, `valid_from`, `valid_to` e `is_current`.
  - `valid_from` es el `last_updated` de la primera foto con esa versión.
  - `valid_to` es el de la primera foto en que ya no está. Es nulo si sigue vigente.
- **Clave de unión:** con los viajes se une por `short_name`, nunca por `station_id` ([contratos.md](contratos.md)).
- **Por qué se reconstruye completa:** es chica (en el feed real cambian ±1 de capacidad varias veces al día) y así siempre sale igual de bronze.

### `station_status`

- **Columnas:** `snapshot_date`, `snapshot_ts` (el `last_updated` de la foto), `station_id`, `short_name`, `capacity`, los 4 conteos (`num_bikes_available`, `num_bikes_disabled`, `num_docks_available` y `num_docks_disabled`), `is_installed`, `is_renting` e `is_returning` (booleanos; el feed manda 0 y 1) y `last_reported`.
- **Marcas para los contratos** (dan avisos, no descartan fotos):
  - `snapshot_local` (timestamp_ntz): la hora de la foto en CDMX;
  - `in_service_hours`: falso de 00:30 a 05:00, el cierre nocturno;
  - `is_stale`: `last_reported` de hace más de 1 h.
- **Migración:** si la tabla existente tiene otras columnas (las de una versión anterior), se reconstruye completa desde bronze.
  - Antes se activa la característica `timestampNtz` (`ALTER TABLE ... SET TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')`). Delta solo la activa sola al crear una tabla, no al agregar una columna TIMESTAMP_NTZ a una que ya existe.
  - Pasó con la tabla real el 2026-10-20: el primer intento falló con `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT`, sin escribir nada.
- **`short_name` y `capacity`** son los de la versión de `dim_station` vigente a la hora de la foto, no los del último `station_information`. Si la estación ya no está en el feed a esa hora, quedan nulos.
- **Excepción:** si la foto no cuadra con esa versión (bicis + anclajes ≠ capacidad) y sí con la siguiente, que empieza a lo más 120 s después (`REFRESH_S`), se usa la siguiente.
  - Es lo que hace el recolector: si una foto no cuadra, vuelve a bajar `station_information` y valida contra esa (`docs/recolector_gbfs.md`). Esa descarga llega segundos *después* de la foto.
  - Pasó con datos reales: la foto del 2026-10-19 22:30:06 UTC y la descarga de las 22:30:17. Con la versión anterior no cuadraban 3 estaciones (033, 120 y 554); la 120 pasó de 14 anclajes a 1.
  - Una foto que sí cuadra con su versión vigente se queda con ella, aunque haya otra versión dentro de los 120 s.
- **Correcciones:** como el MERGE actualiza `short_name` y `capacity`, una corrida después de un cambio en `dim_station` corrige las fotos ya guardadas.
- **Fotos rechazadas:** las de `_rechazados/` no entran. Las que el recolector rechazó por el registro vacío se pueden recuperar a bronze (`docs/recolector_gbfs.md`), y la siguiente corrida las inserta.
- **Registro vacío del feed (0.1.10, `EC-15`):** una fila con los cuatro conteos en 0 y `last_reported` anterior al 2022-06-19 no entra. La estación queda sin observación en esa foto, no como vacía.
  - Los contratos la cuentan aparte y no la validan (`docs/contratos.md`).
  - Cada corrida borra las que ya estuvieran en la tabla: entraron cuando la capacidad publicada a esa hora también era 0, como la 537 el 2026-10-30. La condición incluye `last_reported`, así que la omisión de archivos por estadísticas de Delta solo abre los que tienen uno de 1970.
  - El resumen trae `placeholder_rows` (filas así en bronze) y `placeholder_rows_deleted` (las que se borraron de la tabla en esa corrida).
  - En Azure, la corrida del 2026-12-14 borró 380 filas, pero `placeholder_rows_deleted` reportó 0: el contador lee el último commit del historial, y en Databricks el último era un `OPTIMIZE` de la compactación automática que disparó el `MERGE`, no el `DELETE` (confirmado con el historial; `docs/despliegue.md`). Desde entonces no queda nada que borrar.
  - Desde 0.1.11, el contador cuenta las filas antes de borrar, sin leer el historial. Si no hay ninguna, no llama a `DELETE`.
- **Métricas del `MERGE` (0.1.12):** `inserted` y `updated` salen del commit del propio `MERGE`, buscado por versión: el primer `MERGE` posterior a la versión que había antes de escribir.
  - No se lee el último commit, porque en Databricks la compactación automática (`OPTIMIZE` con `auto = true`) puede confirmar sus lotes antes.
  - Si el `MERGE` no cambió nada y no hay commit, las dos dan 0.
- **Lectura (0.1.13):** cada corrida lee solo una ventana de días UTC, de `station_status` y de `station_information`.
  - **Por qué:** hasta 0.1.12 releía todas las fotos, y el listado de ADLS costaba más en cada corrida ([costos.md](costos.md)).
  - **Empieza dos días antes de lo último cargado,** según `silver/gbfs_state`. El último día local quedó a medias, y los contratos comparan contra el día anterior completo.
  - **Empieza antes** si hay fotos recuperadas por `gbfs-recover` desde la corrida anterior, o con `--gbfs-from AAAA-MM-DD` (por ejemplo, si cambió un umbral).
  - **Lee todo** con `--full`, si no hay estado, si `station_status` o `station_information` se reemplazaron, si `station_status` tiene otras columnas o si la ventana sale vacía.
  - **El estado se publica al final.** Una corrida cortada no lo avanza, y la siguiente repite su ventana.
  - **Candado:** crear o reconstruir `station_status` con una ventana falla antes de escribir, porque borraría el histórico.
  - **Una foto vieja que llegue a bronze por otro camino no entra sola.** Hay que pedirla con `--gbfs-from`.
  - El resumen trae `gbfs_window`: desde qué día leyó, por qué, cuántas fotos y desde qué día reevaluó los contratos. `placeholder_rows` y `rejected_snapshots` solo cuentan la ventana.
  - No usa Auto Loader, porque no corre en el contenedor local.

### `trips`

| Columna | Tipo | Regla |
| --- | --- | --- |
| `file_month` | string | mes del archivo (AAAA-MM), el del manifiesto |
| `pickup_station`, `dropoff_station` | string | `normalize_station_id`, y luego cada mitad de estación doble se convierte a la doble |
| `pickup_date`, `dropoff_date` | date | fecha local; existe aunque la hora no se pueda leer |
| `pickup_local`, `dropoff_local` | timestamp_ntz | hora local de CDMX, sin fracción de segundo |
| `pickup_at`, `dropoff_at` | timestamp | instante UTC: `to_utc_timestamp(local, 'America/Mexico_City')` |
| `duration_s` | bigint | `dropoff_at − pickup_at`; nulo si falta una hora |
| `has_time` | boolean | las dos horas se pudieron leer |
| `is_under_1min`, `is_over_24h`, `same_station` | boolean | nunca nulos: falso si no se puede calcular |
| `station_remapped` | boolean | algún extremo era una mitad de estación doble |
| `source_sha256` | string | sha256 de la versión de bronze cargada |

- **Datos personales:** género, edad y bici no llegan a silver.
- **Duplicados:** las líneas repetidas exactas, con las 9 columnas originales incluidas, se quitan una vez y se cuentan en `trips_loads`.
- **Paridad con pandas:** la normalización (IDs y horas) es la misma que `ecobici.trips.read_trips` (`docs/reglas_viajes.md`). La prueba `test_normalization_matches_pandas_read_trips` compara las dos con los 5 fixtures.
- **Por qué `try_to_timestamp`:** Spark 4 trae ANSI por defecto, y con ANSI `to_timestamp` falla ante una hora ilegible como `47:14.4` de 2022-09. `try_to_timestamp` devuelve nulo.
- **Zona horaria:** `America/Mexico_City` aplica UTC−5 hasta el 2022-10-30 (horario de verano) y UTC−6 después. La hora repetida de ese día (01:00-01:59) cae en el cierre nocturno del servicio.
- **Mitades de estaciones dobles:** `ecobici.trips.double_station_halves` arma el mapa con los `short_name` de `dim_station`.
  - Ejemplo: `271` y `272` pasan a `271-272`.
  - No se convierte una mitad que también es estación propia, ni una que aparece en dos dobles.
  - En los datos reales, solo 2022-07 a 2022-09 traen mitades.
- **Sistema anterior:** los meses anteriores a 2022-07 no se leen. Quedan en `trips_loads` con `status = discarded_old_system` y las filas de su manifiesto.

### `trips_loads`

Una fila por mes de bronze, con estas columnas:
- `file_month`, `source_sha256`, `file_name`;
- `status`: `loaded`, `discarded_old_system` o `rejected` (no pasó un contrato de nivel error);
- `manifest_rows`, `rows_read`, `duplicates_dropped`, `rows_written` y `remapped_trips`;
- `processed_at`.

**Qué meses se cargan:**
- Una corrida carga un mes si el sha256 de su manifiesto más reciente es distinto del de esta tabla; con `--full`, todos.
- Un mes `rejected` se vuelve a revisar en cada corrida, por si cambió un error conocido o un umbral.
- Se cumple `rows_read = rows_written + duplicates_dropped`. El contrato `trips.rows_match_manifest` revisa además que `rows_read` sea igual a las filas del manifiesto.

## Pruebas

`tests/spark/test_silver.py` corre en el contenedor con los fixtures:
- paridad con pandas;
- columnas sin datos personales;
- UTC−5 y UTC−6;
- filas de 2022-09 sin hora;
- corrida repetida sin cambios;
- `--full` con los mismos conteos;
- mitades, duplicados y viajes de más de 24 h (con un mes sintético);
- versión nueva de un mes en bronze;
- versiones de `dim_station` y capacidad vigente por foto;
- `station_information` bajado segundos después de la foto, y la corrección de una fila ya guardada;
- tipos e identidad de `station_status`.

`tests/spark/test_silver_window.py` revisa la lectura por ventana (0.1.13):
- cargar por partes da las mismas `dim_station`, `station_status` e incidencias que cargar todo, aunque ya no estén en bronze los días anteriores a la ventana;
- fotos recuperadas, `--gbfs-from`, corrida cortada, tabla con otras columnas y ventana vacía.

## Corrida real (2026-10-19, contenedor, `data/lake`)

**La primera corrida se cortó y se retomó sin rehacer nada.**
- Se detuvo con 38 de 50 meses cargados, porque el equipo se quedó sin memoria: 0.9 GB libres, con la VM de Docker en 4.7 GB.
- Al volver a correrla (con `--driver-memory 2g` y la VM limitada a 5 GB en `.wslconfig`), cargó solo los 12 meses que faltaban.
- Ningún mes quedó a medias: hay 50 transacciones en `trips` y 50 en `trips_loads`.

**Verificación contra bronze**
- **Meses:** los 50 cumplen `rows_read` = filas del manifiesto, `rows_read = rows_written + duplicates_dropped` y sha256 igual al de bronze.
- **Viajes:** `trips` tiene 67,785,855 filas, 2 menos que bronze por las 2 líneas repetidas de 2022-08.
- **Mitades convertidas:** 43,513 viajes en 2022-07, 42,132 en 2022-08 y 30,421 en 2022-09; ninguno desde 2022-10.
- **Extremos fuera de `dim_station`:** quedan 9,576, 6,822 y 3,760 en esos tres meses. Son las 9 estaciones retiradas (`docs/reglas_viajes.md`), que no tienen a dónde convertirse.
- **Sin hora:** 129,550 viajes en 2022-09 y 4 en 2022-07, las filas `NULL`.
- **Banderas y huecos:** 0 duraciones negativas, 12,513 viajes de más de 24 h, 6,551 de menos de 1 min y 13 estaciones nulas. Coincide con la revisión de integridad del 2026-10-19.
- **UTC menos hora local:** 5 h en 1,180,327 viajes antes del 2022-10-30 y en 64 del 2022-10-30 entre las 00:01 y las 00:28 (el horario de verano terminó a las 02:00). Son 6 h en los 66,475,910 restantes.
- **`dim_station`:** 732 versiones de 677 estaciones, y ningún `short_name` repetido entre las vigentes. El mapa de mitades tiene 24 entradas, de las 12 estaciones dobles.
- **`station_status`:** 69,731 filas de 103 fotos, ninguna sin `short_name` y ninguna que rompa la identidad, después de la corrección de arriba.

**Segunda corrida, sin cambios en viajes:** 45 s. Se saltaron los 50 meses, entraron 2,031 filas de 3 fotos nuevas y se corrigieron 3 filas.

**Tamaño:** `trips` ocupa 1.8 GB en Parquet, contra 4.25 GB de CSV en bronze.

**Carga completa medida (`--full`, 2026-10-19 de 19:54 a 20:23, hora de CDMX):**
- **Tiempo:** 28 min 45 s para los 50 meses. Los meses chicos tardaron unos 10 s; los de ~1.8 M viajes, unos 40 s.
- **Memoria:** la VM de WSL llegó a 4,843 MB, contra su tope de 5 GB.
  - En 50 de 170 muestras (cada 10 s) el equipo tuvo menos de 0.5 GB libres, hasta que se cerraron otras aplicaciones.
  - Con poca memoria, hacer la carga completa en local es arriesgado. La de Databricks no depende del equipo local.
- **Resultado:** la verificación contra bronze dio exactamente lo mismo que la carga anterior. En `station_status` entró 1 foto nueva (677 filas) y no se actualizó ninguna.
- **Disco:** `trips` pasó de 1.8 a 3.5 GB. `replaceWhere` deja los archivos de la versión anterior para el viaje en el tiempo de Delta, y no se borran hasta correr `VACUUM`, que por defecto conserva 7 días. En esa corrida el `VACUUM` todavía no estaba en el job.

**Carga completa con contratos (`--full`, 2026-10-20):**
- **Tiempo:** unos 42 min. Es lo que va del commit de `dim_station` (15:07:25) al último de `trips_loads` (15:49:07), hora de CDMX. No incluye el arranque de Spark, así que es un mínimo.
- **Por qué tarda más:** cada mes se guarda en disco (`persist`) y se agrega para los contratos antes de escribirse ([contratos.md](contratos.md)).
- **Resultado:** 50 meses `loaded`, 0 `rejected`, 67,785,855 viajes y 2 duplicados.
- **Disco:** `trips` ocupa 5.2 GB, con 150 versiones en `_delta_log`. Cada `--full` suma ~1.7 GB hasta que corra `VACUUM`. Por eso se agregó el `VACUUM` al final de cada corrida.

## Fuentes

- `try_to_timestamp` (devuelve NULL si no puede leer; DBR 11.3 LTS+): <https://docs.databricks.com/aws/en/sql/language-manual/functions/try_to_timestamp>
- `to_utc_timestamp`: <https://docs.databricks.com/aws/en/sql/language-manual/functions/to_utc_timestamp>
- `TIMESTAMP_NTZ` en Delta (la característica se activa al crear la tabla; DBR 13.3 LTS+, Public Preview): <https://docs.databricks.com/aws/en/sql/language-manual/data-types/timestamp-ntz-type>
- `replaceWhere` (los datos deben cumplir el predicado): <https://docs.databricks.com/aws/en/delta/selective-overwrite>

### Silver de Azure y febrero de 2025 revisados (2026-11-17)

La tarea 104852012174245, corrida 911577116136332, reporta 52 meses de 2022-07 a 2026-10. Cargó febrero de 2025 y omitió los otros 51. Para 2025-02.csv coinciden manifiesto, filas leídas y escritas en 1,745,620, con cero duplicados y cero conversiones de mitades. SHA-256 f61d8be8138e1f6f922335b807626db6649d7936bc859ad22a889f2f1401bd87. La carga resuelve el mes faltante EC-03 en Azure.

El total conciliado por resultados reportados es 71,130,859 viajes, suma de los 69,385,239 ya conciliados y los 1,745,620 incorporados. La referencia local anterior conserva su fecha y alcance. La dimensión registra 4,921 versiones y 677 estaciones actuales. station_status reporta 3,078,996 filas, 1,053,412 insertadas, cero actualizadas y ninguna foto rechazada.

El resumen registra cero errores y 44 avisos, con 15 de fotos faltantes, 7 de estaciones sin renta y 22 de reportes antiguos. En known_issues aparece EC-06 con 11 incidencias. El mantenimiento de las cinco tablas está confirmado. El log incluye un aviso de Spark por una ventana sin partición. La tarea terminó en SUCCESS.

### Ciclo de Silver con los meses ya cargados (2026-11-18)

La tarea 612169079872961, corrida 808790569354204, reporta los 52 meses como skipped. La referencia conciliada por resultados reportados conserva 71,130,859 viajes. La dimensión registra 5,173 versiones y 677 estaciones actuales. station_status reporta 3,284,127 filas, 205,131 insertadas, cero actualizadas y ninguna foto rechazada.

Silver registra cero errores y 47 avisos de GBFS, con 15 de fotos faltantes, 8 de estaciones sin renta y 24 de reportes antiguos. En known_issues aparece EC-06 con 11 incidencias. El mantenimiento de las cinco tablas está confirmado. El volumen nuevo de GBFS fue 205,131 filas, frente a 1,053,412 en la corrida del día 17. La tarea ejecutó 376 s, con 325 s de preparación.
