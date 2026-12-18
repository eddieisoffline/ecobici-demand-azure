# Contratos de datos

Reglas que revisan cada lote antes de que entre a silver.
- **Código:** las reglas son funciones puras en `src/ecobici/contracts.py` y se prueban sin Spark. Las métricas las calcula Spark en `spark_jobs/contracts.py`.
- **Error:** detiene su lote.
  - Un mes de viajes no se carga a `silver/trips` y queda `status = rejected` en `trips_loads`. En la siguiente corrida se vuelve a revisar.
  - Una foto de GBFS no entra a `silver/station_status`.
  - `python -m spark_jobs.silver` sale con 1.
- **Aviso:** se registra y no detiene nada.
- **Errores conocidos:** los de [errores_conocidos.md](errores_conocidos.md) bajan a aviso **solo en su alcance**.

Los umbrales salen de los 50 meses de 2022-07 a 2026-09 (revisión del 2026-10-19). Están en `Thresholds`, y la línea de comandos cambia algunos.

## Viajes

Un mes es un lote. Las métricas se calculan sobre el mes ya normalizado, antes de escribirlo.

| Contrato | Nivel | Regla | Medido en los 50 meses | Error conocido |
| --- | --- | --- | --- | --- |
| `trips.columns` | error | el encabezado del manifiesto se lleva a las 9 columnas canónicas con el mapa de alias | todos pasan | — |
| `trips.rows_match_manifest` | error | filas leídas del CSV = filas del manifiesto de bronze | todos iguales | — |
| `trips.empty` | error | el mes no tiene viajes | ninguno vacío | — |
| `trips.dates_parse` | error | más de 0.1 % de viajes sin fecha de retiro o de llegada | máximo 0.003 % (las filas `NULL` de 2022-09) | — |
| `trips.missing_time` | error | más de 1 % de viajes sin hora (`has_time = false`) | 38.95 % en 2022-09; el resto, casi 0 | `EC-02` |
| `trips.arrivals_in_month` | error | menos de 99 % de llegadas del mes del archivo (la misma regla de la ingesta) | 100 % en todos | — |
| `trips.missing_days` | error | algún día del mes sin llegadas | solo 2024-05 (16 días) | `EC-01` |
| `trips.unknown_stations` | aviso / error | estaciones de retiro o de llegada fuera de `dim_station`: aviso arriba de 0.1 %, error arriba de 2 % (`--unknown-stations-error`) | 1.18 %, 0.95 % y 0.57 % en 2022-07 a 2022-09; desde 2022-10, máximo 0.03 % | `EC-04` |
| `trips.over_24h` | aviso | más de 0.1 % de viajes de más de 24 h | 2.80 % en 2022-08; el resto, menos de 0.08 % | `EC-05` |
| `trips.under_1min` | aviso | más de 0.1 % de viajes de menos de 1 min | máximo 0.015 % | — |
| `trips.missing_months` | error | falta un mes entre el primero (desde 2022-07) y el último de bronze | falta 2025-02 | `EC-03` |

`trips.missing_months` no es de un mes sino de la serie, así que no detiene ninguna carga: el error hace que el job salga con 1.

## GBFS

Una foto es un lote. Los avisos se agrupan en uno por contrato y día local, con el peor valor y cuántas fotos afectó; sin eso habría uno por foto.

| Contrato | Nivel | Regla | Error conocido |
| --- | --- | --- | --- |
| `gbfs.capacity_identity` | error | alguna estación con bicis + anclajes (disponibles y deshabilitados) ≠ capacidad, con la capacidad vigente según silver. Las del registro vacío del feed no se validan, ni cuentan en los demás contratos de GBFS: silver no las guarda (desde 0.1.10) | `EC-15` |
| `gbfs.unknown_station` | aviso | estaciones sin versión en `dim_station` a la hora de la foto | — |
| `gbfs.station_count` | aviso | el número de estaciones se aleja más de 2 % de la mediana del día local anterior | — |
| `gbfs.stale_reports` | aviso | más de 10 % de las estaciones instaladas con `last_reported` de más de 1 h, **solo de 07:00 a 21:00** (`stale_hours`). Al abrir y cerca del cierre las estaciones pasan más de 1 h sin reportar por falta de actividad, no por falla (ver "Patrón por hora" abajo) | `EC-07` deja fuera de 00:30 a 05:00 |
| `gbfs.not_renting` | aviso | más de 10 % de las instaladas con `is_renting = 0`, solo en horario de servicio | `EC-07` |
| `gbfs.missing_snapshots` | aviso | hueco de más de 2 intervalos sin foto. Solo cuenta el tiempo en horario de servicio. El intervalo es de 15 min por defecto (`--gbfs-interval-min`; 5 en el primer mes en Azure) | `EC-06` |

**Las fotos no se descartan por estos avisos: se marcan.** `silver/station_status` tiene tres columnas para eso:
- `is_stale`: `last_reported` de hace más de 1 h;
- `in_service_hours`: fuera de la franja de 00:30 a 05:00, hora de CDMX;
- `snapshot_local`: la hora de la foto en CDMX.

## Unión entre fuentes

| Contrato | Nivel | Regla |
| --- | --- | --- |
| `join.station_key` | error | unir viajes con el GBFS por `station_id` en lugar de `short_name` |

`ecobici.contracts.check_join_key(key, ...)` da error si `key` es `station_id`. El job de gold la llama antes de unir.

La prueba usa `tests/fixtures/gbfs/station_keys.csv`, con las 677 estaciones. De los 676 IDs de los viajes de 2026-09:
- **Por `short_name`:** coinciden los 676.
- **Por `station_id`:** coinciden 537 por casualidad numérica, y 535 de esos apuntan a otra estación.

## Gold

| Contrato | Nivel | Regla |
| --- | --- | --- |
| `gold.reconciliation` | error | gold suma lo mismo que silver, mes por mes y sin tolerancia: retiros y llegadas por hora y por día, y el resumen del sistema ([gold.md](gold.md)) |

**Si no cuadra:** las tablas de gold vuelven a su versión anterior con `RESTORE`, el incidente queda con alcance `AAAA-MM/<chequeo>` y `python -m spark_jobs.gold` sale con 1.

## Dónde quedan las incidencias

- **Tabla:** `silver/contract_incidents` (Delta). Se actualiza por `contract` y `scope`, así que volver a correr no la duplica.
- **Limpieza:** cada corrida borra las incidencias de lo que volvió a evaluar y ya no fallan, por ejemplo después de cambiar un umbral. Usa `whenNotMatchedBySourceDelete` con una condición.
  - Se vuelven a evaluar: GBFS, desde el segundo día de la ventana que leyó silver (0.1.13; antes, todas las fotos), la serie de meses y los meses de viajes procesados en esa corrida.
  - Un mes que se salta conserva sus incidencias.
- **Columnas:** `contract`, `scope`, `level`, `original_level`, `known_issue`, `value`, `threshold`, `message` y `run_at`.
- **Valores de `scope`:**
  - el mes (`AAAA-MM`) en viajes;
  - el día local (`AAAA-MM-DD`) en los avisos de GBFS;
  - la foto (`AAAA-MM-DDTHH:MM:SSZ`) en los errores de identidad.
- **Resumen:** `python -m spark_jobs.silver` lo imprime al final.

## Auditoría

```powershell
docker compose run --rm spark python -m spark_jobs.contracts   # solo lee data/lake/silver; sale con 1 si hay errores
```

Evalúa todos los contratos sobre lo que ya está en silver: los 50 meses, la serie de meses y todas las fotos. No escribe nada.
- **Para qué sirve:** después de cambiar un umbral o un error conocido, sin volver a cargar los meses.
- **Opciones:** acepta las mismas de umbrales y de intervalo que el job de silver.

## Corrida real (2026-10-20, `data/lake`)

**`python -m spark_jobs.silver`** (salida 0, 67 s):
- **Migración de `station_status`:** se reconstruyó con las columnas nuevas, con 108,997 filas de 161 fotos y ninguna rechazada.
- **Viajes:** se saltaron los 50 meses porque no cambiaron, así que en esta corrida no se revisaron sus contratos.

**Auditoría** (`python -m spark_jobs.contracts`, salida 0): 50 meses, 161 fotos, **0 errores** y 14 avisos, con `stale_reports` ya en 07:00-21:00.

| Contrato | Avisos | Error conocido |
| --- | --- | --- |
| `trips.missing_days` | 2024-05 (16 días, bajado de error) | `EC-01` |
| `trips.missing_time` | 2022-09 (bajado de error) | `EC-02` |
| `trips.missing_months` | 2025-02 (bajado de error) | `EC-03` |
| `trips.unknown_stations` | 2022-07, 2022-08 y 2022-09 | `EC-04` |
| `trips.over_24h` | 2022-08 | `EC-05` |
| `gbfs.missing_snapshots` | 5 días, del 2026-10-15 al 2026-10-19 | `EC-06` |
| `gbfs.stale_reports` | 2 fotos: el 15 a las 19:38 (13.6 %, la primera foto, manual) y el 16 a las 20:30 (10.3 %) | — |

- **Antes de la ventana** (10 % en todo el horario de servicio) salían 6 avisos de `stale_reports`, uno por día del 15 al 20.
- **El rango de `EC-06` se corrigió en esta corrida.** Empezaba el 2026-10-16 y ahora empieza el 2026-10-15, en días locales. Las primeras fotos son del 15 a las 19:38 hora de CDMX (01:38 UTC del 16), y el hueco de esa noche salía sin etiqueta.
**`python -m spark_jobs.silver --full`** (2026-10-20), con los contratos en cada mes:
- **Meses:** los 50 quedaron `loaded` y ninguno `rejected`. Hay 67,785,855 viajes y 2 duplicados, igual que antes de los contratos.
- **`silver/contract_incidents`:** quedaron 14 incidencias, todas avisos, y son las mismas de la auditoría de arriba, una por una.
- **Tiempo:** unos 42 min, contra 28 min 45 s sin contratos ([silver.md](silver.md)).

### Patrón por hora de `gbfs.stale_reports` (decidido el 2026-10-20)

Proporción de estaciones instaladas sin reportar en más de 1 h, por hora local, con las 161 fotos del 2026-10-15 al 2026-10-20:

| Hora local | 05 | 06 | 07 a 19 | 20 | 21 | 22 | 23 | 00 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Mediana | 35.3 % | 18.9 % | 3.8 a 7.7 % | 5.9 % | 11.4 % | 14.6 % | 20.1 % | 33.1 % |
| Máximo | 41.1 % | 36.9 % | 13.6 % (una foto, 19:38) | 10.3 % | 15.5 % | 22.6 % | 31.6 % | 38.7 % |

**Lectura:** las estaciones reportan cuando tienen actividad. Al acercarse el cierre y justo después de abrir, muchas pasan más de 1 h sin reportar, y eso no es una falla. Con 10 % en todo el horario de servicio, el aviso salía casi todos los días.

**Decisión:** revisar solo de 07:00 a 21:00 (`Thresholds.stale_hours`), con el mismo 10 %. Así el aviso sirve para lo que importa: estaciones que dejan de reportar mientras hay demanda.

**Pendiente de revisar con más datos:** con dos semanas de fotos de mañana, sobre todo de 07:00 a 09:00, que entonces casi no había porque el equipo de la recolección local estaba apagado, confirmar que la ventana y el 10 % siguen bien.

`gbfs.not_renting` no tiene este problema y sigue en todo el horario de servicio: máximo 8 % a las 05 h y 4.4 % en el resto del día.

## Fuentes

- MERGE con `WHEN NOT MATCHED BY SOURCE ... THEN DELETE` (`whenNotMatchedBySourceDelete` en Python; DBR 12.2 LTS+): <https://docs.databricks.com/aws/en/delta/merge>
- Activar `timestampNtz` a mano en una tabla que ya existe: <https://docs.databricks.com/aws/en/sql/language-manual/data-types/timestamp-ntz-type>
