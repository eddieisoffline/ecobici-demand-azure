# Errores conocidos de las fuentes

Problemas de los datos de ECOBICI ya medidos, con su causa y lo que se hace con cada uno. Las cifras salen de la revisión de integridad y de la verificación de silver del 2026-10-19 (`docs/reglas_viajes.md`, `docs/silver.md`, `docs/recolector_gbfs.md`).

**Para qué sirve:** los contratos de datos (`docs/contratos.md`) detienen la carga de un mes cuando falla una regla de nivel error. Un error de esta lista **baja a aviso solo en el alcance indicado**: el mismo problema en otro mes sí detiene la carga. Cada entrada tiene un ID fijo, y `EC-01` a `EC-07` están en `KNOWN_ISSUES` de `src/ecobici/contracts.py`. Una prueba revisa que el código y esta página digan lo mismo.

**Regla para agregar una entrada:** debe estar medida con los archivos completos y tener la causa (o "sin causa conocida") y la evidencia. No se agregan entradas para que pase una carga.

## 1. Errores que bajan a aviso

Sin esta lista, los contratos propuestos detendrían estos meses.

| ID | Alcance | Contrato que dispararía | Medido | Causa | Qué se hace |
| --- | --- | --- | --- | --- | --- |
| `EC-01` | viajes 2024-05 | `trips.missing_days`: días sin llegadas (error si falta uno) | 969,184 viajes; llegadas solo del 1 al 15 de mayo, última fila el 15/05/2024 a las 22:26. Faltan 16 días. 2024-04 tiene 1,961,633 y 2024-06 tiene 1,893,520 | el archivo de la fuente está cortado (59.5 MB, contra 120.4 MB de 2024-04 y 116.2 MB de 2024-06) | se carga con aviso. El gold y el pronóstico deben tratar del 16 al 31 de mayo de 2024 como **sin dato**, no como demanda cero |
| `EC-02` | viajes 2022-09 | `trips.missing_time`: viajes sin hora (error arriba del 1 %) | 129,550 de 332,614 viajes (38.95 %) sin hora del día: traen `MM:SS.f` (`47:14.4`). Son las filas con ID de bici de 7 dígitos. La fecha sí viene | parte del archivo parece haber pasado por Excel | se carga con aviso. Esos viajes cuentan para la demanda diaria (`pickup_date`) y no para la horaria (`has_time = false`) |

## 2. Huecos de la fuente

No es un contrato de un archivo, sino de la serie de meses. Baja de error a aviso, igual que la sección 1.

| ID | Alcance | Contrato que dispararía | Medido | Causa | Qué se hace |
| --- | --- | --- | --- | --- | --- |
| `EC-03` | viajes 2025-02 | `trips.missing_months`: falta un mes en la serie | detección original en el catálogo inglés, cuyo enlace /2025/02/2025-01.csv repetía enero, con 110,988,817 bytes y las mismas primeras y últimas filas. Resuelto en Silver de Azure el 2026-11-17 con 1,745,620 viajes de 2025-02.csv, SHA-256 f61d8be8138e1f6f922335b807626db6649d7936bc859ad22a889f2f1401bd87 | error del enlace original de datos abiertos | Azure ya incorpora el mes y Gold concilia sin diferencias. Se conserva el registro histórico de la incidencia y la referencia local mantiene su fecha y alcance |

## 3. Avisos esperados

No hacen falta excepciones porque ninguno llega a error con los umbrales propuestos. Están aquí para que un aviso conocido no se confunda con uno nuevo.

| ID | Alcance | Contrato | Medido | Causa |
| --- | --- | --- | --- | --- |
| `EC-04` | viajes 2022-07, 2022-08 y 2022-09 | `trips.unknown_stations`: IDs fuera de `dim_station` (aviso arriba de 0.1 %, error arriba de 2 %) | 9,576 extremos (1.18 %), 6,822 (0.95 %) y 3,760 (0.57 %), ya con las mitades convertidas a estaciones dobles | sobre todo 9 estaciones que ya no están en el GBFS: `350`, `379`, `400`, `403`, `408`, `410`, `418`, `431` y `435` |
| `EC-05` | viajes 2022-08 | `trips.over_24h`: viajes de más de 24 h (aviso arriba de 0.1 %) | 10,039 de 358,890 (2.80 %). Los 7,002 retiros de meses anteriores (874 de mayo, 2,120 de junio y 4,008 de julio de 2022) llegan sobre todo entre el 1 y el 10 de agosto | arrastre del cambio de sistema del 2022-06-19: hay retiros de antes del arranque |
| `EC-06` | GBFS local, del 2026-10-15 al 2026-11-01, en días locales (la primera foto fue el 15 a las 19:38 hora de CDMX, 01:38 UTC del 16) | `gbfs.missing_snapshots`: fotos faltantes (huecos de más de 2 intervalos en horario de servicio) | cobertura de 24 % hasta el 2026-10-19; huecos de 1.5 a 15.5 h | el equipo de la recolección local estaba apagado. Terminó al pasar el recolector a Azure (2026-11-04) |
| `EC-07` | GBFS, todos los días de 00:30 a 05:00 | `gbfs.stale_reports` y `gbfs.not_renting`: estaciones con `last_reported` de más de 1 h y con `is_renting = 0`. Las reglas ya dejan fuera esta franja; `stale_reports` además solo cuenta de 07:00 a 21:00, porque al abrir y cerca del cierre las estaciones pasan más de 1 h sin reportar por falta de actividad (`docs/contratos.md`) | 660 a 670 estaciones vacías y solo 10 a 22 rentando a las 00:30 y 00:45; hasta 261 estaciones sin reportar en más de 1 h | cierre nocturno del servicio: no hay retiros entre las 00:30 y las 05:00. Una estación vacía en esa franja no es desabasto |

## 4. Resueltos antes de los contratos

No llegan a disparar nada, porque bronze o silver ya los manejan. Se listan para que no se vuelvan a investigar.

| ID | Alcance | Problema | Dónde se resuelve |
| --- | --- | --- | --- |
| `EC-08` | viajes 2022-07 a 2022-09 | se usan las mitades de las estaciones dobles (`271`, `272`) en lugar del ID doble (`271-272`) | silver convierte cada mitad a su doble: 43,513, 42,132 y 30,421 viajes (`ecobici.trips.double_station_halves`) |
| `EC-09` | viajes 2022-08 | 2 líneas repetidas exactas | silver las quita y las cuenta en `trips_loads.duplicates_dropped` |
| `EC-10` | viajes 2022-07 y 2022-09 | 4 y 9 filas sin estación ni hora de retiro (`NULL` en el CSV) | quedan con estación de retiro nula (13 en total) y sin hora (`has_time = false`) |
| `EC-11` | viajes, varios periodos | encabezados distintos (2022-09 con `CE_retiro`, `Fecha Arribo` con espacio), BOM, años de 2 dígitos, todo entre comillas (2024-08 y 2024-09), fracción de segundo, edad decimal | mapa de alias y normalización (`docs/reglas_viajes.md`) |
| `EC-12` | viajes 2022-08, 2022-09 y 2026-06 | el archivo no termina en salto de línea | ninguno: la última fila está completa |
| `EC-13` | GBFS, 2026-10-19 22:30:06 UTC | la foto no cuadra con la capacidad vigente en 3 estaciones (033, 120 y 554); el recolector bajó `station_information` 11 s después y con esa sí cuadra | silver usa la versión de hasta 120 s después si solo con esa cuadra (`REFRESH_S`, `docs/silver.md`) |
| `EC-14` | viajes antes de 2022-07 | sistema anterior: los IDs se solapan con los del nuevo en 309 valores, sin verificar que sean las mismas estaciones | silver no los carga; quedan como `discarded_old_system` en `trips_loads` |
| `EC-15` | GBFS: casos medidos el 2026-10-27, 2026-10-30, 2026-12-05 y del 2026-12-07 al 08. En Azure, 451 de las 562 fotos rechazadas hasta el 2026-12-08 traen solo este caso, 403 de ellas de noviembre (`docs/despliegue.md`) | registro vacío: una estación con los cuatro conteos en 0, `last_reported` = 86400 (1970-01-02) y marcada instalada y rentando. Es como el feed publica una estación sin comunicación. Rompe la identidad y tiraba la foto completa: 4 fotos por la 389 (`short_name` 351) el 27 de octubre de 18:15 a 19:00 UTC, 1 por la 377 (`169`) el 5 de diciembre a las 15:15 y 45 seguidas por la 518 (`691`) del 7 de diciembre a las 23:15 al 8 a las 10:15 UTC. Las 2 fotos de la 537 (`573`) del 30 de octubre, a las 16:30 y 16:45 UTC, sí entraron, porque `station_information` publicó capacidad 0 en ese momento. En silver de Azure había 380 filas así; la corrida del 2026-12-14 las borró (2 del 30 de octubre, 82 del 10 de noviembre, 283 del 28, 8 del 29, 1 del 4 de diciembre y 4 del 5; el resumen reportó 0) | desde 0.1.10, el recolector no valida esa estación y guarda la foto, y silver no guarda la fila y borra las que ya tenía. `ecobici gbfs-recover` copia a bronze las rechazadas que ahora pasan (`docs/recolector_gbfs.md`). La lista en vivo ya las saltaba, por su `last_reported` viejo |

## Para el correo a ECOBICI

Quedan por confirmar el archivo completo de mayo de 2024 (`EC-01`) y las horas completas de septiembre de 2022 (`EC-02`). Febrero de 2025 (`EC-03`) quedó cargado y conciliado en Azure el 2026-11-17. El registro histórico conserva la detección original y el cierre verificado por entorno. Los cambios de archivos se identifican por SHA-256 para actualizar sus meses en Silver.
