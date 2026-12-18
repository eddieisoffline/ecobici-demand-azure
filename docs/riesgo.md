# Riesgo de desabasto y rebalanceo

¿Qué estaciones se van a quedar sin bicis, o sin anclajes, en las próximas 3 h, y de dónde conviene sacar bicis para llevarlas ahí? Se proyecta el inventario de cada foto del feed con el pronóstico por hora (`docs/pronostico.md`) y se compara con lo que de verdad pasó en las fotos siguientes.

**Dónde está el código:**
- `src/ecobici/risk.py`: proyección, etiquetas, umbrales, métricas y rebalanceo. Se prueba sin Spark.
- `spark_jobs/risk.py`: corre todo por estación con `cogroup` + `applyInPandas`, escribe las tablas y deja las entradas de la lista en vivo.
- `src/ecobici/live_risk.py`: la lista en vivo que calcula la Function cada 15 min (ver "Lista en vivo").

```powershell
docker compose run --rm spark python -m spark_jobs.risk                         # todas las fotos
docker compose run --rm spark python -m spark_jobs.risk --as-of 2026-10-31T18:00 # lista de otra hora
docker compose run --rm spark python -m pytest -q tests/spark/test_risk_spark.py
```

**Opciones de la línea de comandos:**
- `--as-of`: la hora local de la lista de rebalanceo. Por defecto, la última foto evaluable.
- `--calibration-end`: el último día de calibración. Por defecto, el día en que se acumula la mitad de los orígenes evaluables.
- `--max-km`: 3 por defecto.
- `--min-precision`: 0.70 por defecto. Es la precisión mínima de la alarma de vaciado a 3 h en calibración; con 0 se usa el máximo F1.
- `--shuffle-partitions`: 8 por defecto.
- `--driver-memory`: 2g por defecto.
- `--no-vacuum`.

## Datos de entrada

- **`silver/station_status`:** las fotos, con su capacidad vigente. La unión con el pronóstico es por `short_name`, nunca por `station_id`.
- **`silver/dim_station`:** la versión vigente de cada estación, para el nombre y las coordenadas.
- **`gold/forecast_next`:** solo el grano hora. Se usan las filas `selected` (método `forecast`) y las del ingenuo estacional (método `seasonal_naive`). Desde 0.1.9, Risk las copia a `gold/forecast_issues` cada vez que Forecast las reescribe, y evalúa con esa copia (ver "Pronóstico vigente").
- **`gold/demand_class`:** la clase de retiros para el vaciado y la de llegadas para el llenado.

## Proyección

- **Origen:** una foto por estación y marca de 15 min (ver "Muestreo"). Se proyectan 12 pasos de 15 min, o sea 3 h.
- **Tasa de cada paso:** el pronóstico de la hora en que empieza el paso, entre 4. Para un origen a las 10:15, los pasos de las 10:15, 10:30 y 10:45 usan la hora 10, y el de las 11:00 la hora 11.
  - Las horas de cierre (01 a 04 h) valen 0.
  - Una hora de servicio sin pronóstico deja ese método fuera para ese origen.
- **Trayectorias:**
  - bicis_k = bicis de la foto − Σ retiros + Σ llegadas;
  - anclajes_k = anclajes de la foto + Σ retiros − Σ llegadas.
- **Por horizonte h (1, 2 y 3 h):** `min_bikes_h` y `min_docks_h`, el mínimo de los primeros 4·h pasos.
- **Métodos:**
  - `forecast`: el modelo elegido por clase en el pronóstico;
  - `seasonal_naive`: la misma proyección con el ingenuo estacional, como línea base;
  - `stock`: sin flujo; el puntaje son las bicis (o anclajes) de la foto. Es la otra línea base: el feed solo, sin historia.
- **Estaciones sin pronóstico,** como la 699: solo entran con `stock` en las proyecciones; desde 0.1.3 quedan fuera de la evaluación comparativa.

## Muestreo

Desde el 2026-11-04 el recolector corre cada 5 min, así que a cada marca de 15 min le caen 3 fotos de cada estación.

- **El error (hasta 0.1.4):** cada foto se redondeaba a su marca, y la proyección se quedaba con una de las 3 según el orden de las filas, que Spark no garantiza. Las etiquetas y los orígenes dependían del reparto en particiones.
- **La regla (decisión del 2026-11-19):** por estación y marca se usa la foto más cercana a la marca; a igual distancia, la más temprana. Con fotos cada 15 min el resultado no cambia, y "se vació" significa lo mismo con cualquier cadencia.
- **Salvaguarda:** la proyección falla si le llegan dos fotos de la misma marca.
- **Pruebas:** fotos cada 5 min con señuelos a ±5 min (bicis invertidas), en orden revuelto y en 7 particiones, con dos semillas, dan los mismos umbrales, métricas, orígenes y lista que las fotos cada 15 min.

## Orígenes y etiquetas

- **Orígenes:** fotos de 05:15 a 21:15 hora local, con la estación rentando e instalada, y sin `is_stale`.
  - La foto de las 05:00 todavía está cerrada en el feed: medido el 2026-11-02, 3 estaciones rentando contra 623 a las 05:15.
  - A las 21:15, la ventana de 3 h termina a las 00:15, antes del cierre de las 00:30.
- **Etiqueta observada:** `observed_empty_h` es verdadera si alguna foto en (t, t+h] tiene 0 bicis. `observed_full_h` es lo mismo con los anclajes.
  - Es nula si en ese horizonte falta alguna marca o la estación no renta en alguna. Las fotos rechazadas (`_rechazados/`) cuentan como faltantes.
- **Eventos breves:** se cuenta cualquier foto en 0 (decisión del 2026-11-02). `empty_longest_run` es la racha más larga de fotos en 0 dentro de las 3 h; con 1, el evento es de una sola foto. La proporción se reporta como `brief_share`.
- **Qué se evalúa:** para vaciado, los orígenes con al menos 1 bici; para llenado, los que tienen al menos 1 anclaje libre. Los que ya están vacíos o llenos entran a `stockout_risk`, pero no a la evaluación.

## Umbral y evaluación

- **Partición por fecha:**
  - **calibración:** desde el primer día compartido hasta la mitad de los orígenes comunes evaluables, reservando un día posterior para prueba y excluyendo etiquetas que crucen a ese periodo;
  - **prueba:** el resto.
- **Puntaje:** `min_bikes_h` o `min_docks_h`; en `stock`, las bicis o anclajes de la foto. Se predice el evento si el puntaje es menor que θ.
- **Cómo se elige θ:**
  - Spark cuenta positivos y negativos por método, evento, horizonte, partición, clase y cubeta de 0.5 del puntaje.
  - **La alarma que se usa (vaciado a 3 h):** θ es la que más avisa con una precisión de al menos 70 % en calibración (clase `all`). Si empatan, la menor.
    - Es decisión del 2026-11-02, para que la alarma no suene de la nada.
    - Con el máximo F1, la mitad de las estaciones quedaba en alarma.
  - **Lo demás** (llenado, y vaciado a 1 y 2 h): la de mayor F1 en calibración, solo como referencia.
    - Ahí los métodos casi no llegan a 70 % de precisión, y una meta así daba umbrales absurdos.
    - Medido el 2026-11-02: el ingenuo la alcanzaba en llenado a 3 h con θ = −16.5 y 5.8 % de exhaustividad, y en vaciado a 1 h con θ = −4.5 y 3.6 %.
  - `risk_evaluation.threshold_rule` dice qué regla salió en cada caso: `min_precision` o `max_f1`.
  - Cada método tiene su θ, así que la comparación es pareja: un valor esperado de 0 bicis no es lo mismo que 0 bicis en la foto.
- **Métricas en prueba,** con esa θ: precisión, exhaustividad y F1. Además, la precisión promedio (AP), que no depende del umbral; los empates de una cubeta cuentan como un bloque.
- **Sin fuga:** θ solo ve calibración; sus etiquetas deben terminar antes del primer día de prueba. Las pruebas revisan ese límite y que cambiar etiquetas de prueba no cambia θ.

## Rebalanceo

Se arma para una foto (`--as-of`, por defecto la última evaluable) con el método `forecast` y sus θ de 3 h.

- **Receptoras:** las que se vacían en 3 h, por urgencia (`minutes_to_empty`, luego lo que piden).
  - Piden `ceil(θ_vaciado − min_bikes_3h)` bicis, al menos 1 y como mucho sus anclajes libres. Es lo justo para salir de la alarma.
- **Donadoras:**
  - Las que se llenan en 3 h dan `ceil(θ_llenado − min_docks_3h)`, al menos 1 y como mucho sus bicis.
  - Las que no tienen alarma dan `floor(min_bikes_3h − θ_vaciado)`, lo que pueden dar sin caer en alarma de vaciado.
- **Asignación voraz:** cada receptora toma de las donadoras a ≤ 3 km (haversine con las coordenadas de `dim_station`), **de la más cercana a la más lejana**. A igual distancia, primero la que se llena.
  - Es decisión del 2026-11-02. Antes iban primero las que se llenan, y la lista salía partida en movimientos chicos y más lejanos.
  - Lo que no se cubre queda como `unmet_need`.
  - Lo que sobra de las que se llenan queda como `unplaced_surplus`.
- **Qué no es:** no hay rutas, ni capacidad de camión, ni tiempos de traslado. Es una lista de pares para priorizar.

## Tablas

Se reescriben enteras en cada corrida, dentro de `gold/`, y al final se les hace `VACUUM` con 7 días de retención. Además, `gold/live_inputs/` (JSON Lines, no Delta) lleva las entradas de la lista en vivo.

| Tabla | Grano | Columnas |
| --- | --- | --- |
| `stockout_risk` | foto × estación × método | `mark_local`, `bikes`, `docks`, `capacity`, `min_bikes_1h..3h`, `min_docks_1h..3h`, `observed_empty_1h..3h`, `observed_full_1h..3h`, `empty_longest_run`, `class_empty`, `class_full`, `split`, `risk_empty_3h`, `risk_full_3h`, `minutes_to_empty`, `minutes_to_full` e `is_latest`; partición por `date_local` |
| `risk_evaluation` | evento × horizonte × método × partición × clase | `threshold`, `threshold_rule`, `origins`, `positives`, `base_rate`, `tp`, `fp`, `fn`, `tn`, `precision`, `recall`, `f1`, `average_precision` y `brief_share` |
| `risk_evaluation_hour` (desde 0.1.7) | método × partición × hora local del origen, para el vaciado a 3 h | `threshold`, `origins`, `positives`, `base_rate`, `alarms`, `alarm_share`, `tp`, `fp`, `fn`, `tn`, `precision` y `recall`; la suma de las horas da la fila global de `risk_evaluation` |
| `rebalance_plan` | movimiento | `as_of`, `rank`, `from_station`, `from_name`, `to_station`, `to_name`, `bikes`, `km`, `to_minutes_to_empty`, `reason` (`full_risk` o `surplus`) y `status` (`paired`, `unmet_need` o `unplaced_surplus`) |
| `forecast_issues` (desde 0.1.9) | publicación × estación × objetivo × método × hora | `issue_us`, `issued_at`, `valid_from` (partición), `method`, `station`, `target`, `date_local`, `hour_local` y `forecast`. No se reescribe: solo se le agrega cada publicación nueva |

## Corrida real (2026-11-02, contenedor, `data/lake`)

**Primero, silver otra vez,** para que entraran las fotos nuevas. Tardó 318 s y la VM de WSL llegó a 3,243 MB.
- **Fotos:** entraron 902 nuevas (610,654 filas). `station_status` queda con 722,359 filas: 1,067 fotos × 677 estaciones.
- **Viajes:** los 50 meses se saltaron porque no cambiaron.
- **Contratos:** 0 errores y 32 avisos, de fotos faltantes, estaciones sin rentar y estaciones sin reportar.

**El job:**
- **Primera corrida,** con el máximo F1 y "primero las que se llenan": 122 s (115 dentro del job), con la VM hasta 3,658 MB.
- **Con las reglas nuevas del mismo día:** 145 s (139 dentro del job); la memoria no se midió.
- **Orígenes:** 514,981 por método. `stockout_risk` tiene 1,544,943 filas y ocupa 42 MB.
- **Partición:** calibración del 16 al 24 de octubre y prueba del 25 de octubre en adelante.
- **Umbrales elegidos en calibración (3 h):**

  | Método | Vaciado (precisión ≥ 70 %) | Vaciado con máximo F1 (antes) | Llenado (máximo F1) |
  | --- | --- | --- | --- |
  | `forecast` | menos de 2 bicis proyectadas | menos de 5 | menos de 3 anclajes |
  | `seasonal_naive` | menos de 1 | menos de 4.5 | menos de 2.5 |
  | `stock` | 1 bici o menos | 6 bicis o menos | 5 anclajes o menos |

  - Como la proyección es un valor esperado, el umbral queda por encima de 0.

**Resultados en prueba, clase `all`, a 3 h:**

| Evento (positivos / orígenes) | Método | Precisión | Exhaustividad | F1 | AP |
| --- | --- | --- | --- | --- | --- |
| Vaciado (74,428 / 175,408; 42.4 %) | `forecast` | 0.712 | 0.523 | 0.603 | 0.683 |
| | `seasonal_naive` | 0.715 | 0.458 | 0.559 | 0.690 |
| | `stock` | 0.726 | 0.278 | 0.402 | 0.624 |
| Llenado (11,373 / 202,762; 5.6 %) | `forecast` | 0.489 | 0.535 | 0.511 | 0.437 |
| | `seasonal_naive` | 0.454 | 0.600 | 0.517 | 0.462 |
| | `stock` | 0.397 | 0.461 | 0.427 | 0.344 |

Con el máximo F1 (primera corrida), el vaciado daba precisión 0.593 y exhaustividad 0.800 con `forecast`, 0.590 y 0.832 con `seasonal_naive`, y 0.550 y 0.782 con `stock`. La AP no depende del umbral y no cambió.

**Vaciado a 3 h con la alarma calibrada, por clase de demanda (prueba):** exhaustividad, con la precisión entre paréntesis.

| Clase | `forecast` | `seasonal_naive` | `stock` |
| --- | --- | --- | --- |
| smooth | **0.465** (0.753) | 0.440 (0.720) | 0.265 (0.755) |
| intermittent | **0.600** (0.686) | 0.435 (0.689) | 0.355 (0.713) |
| erratic | **0.540** (0.705) | 0.493 (0.722) | 0.241 (0.710) |
| lumpy | **0.582** (0.670) | 0.476 (0.713) | 0.298 (0.699) |

**AP por horizonte (prueba, `all`):**

| Evento | Método | 1 h | 2 h | 3 h |
| --- | --- | --- | --- | --- |
| Vaciado | `forecast` | 0.517 | 0.621 | 0.683 |
| | `seasonal_naive` | 0.496 | 0.616 | 0.690 |
| | `stock` | 0.464 | 0.566 | 0.624 |
| Llenado | `forecast` | 0.409 | 0.429 | 0.437 |
| | `seasonal_naive` | 0.400 | 0.438 | 0.462 |
| | `stock` | 0.344 | 0.348 | 0.344 |

**AP a 3 h por clase de demanda (prueba):**

| Evento | Clase | `forecast` | `seasonal_naive` | `stock` |
| --- | --- | --- | --- | --- |
| Vaciado | smooth | **0.721** | 0.698 | 0.668 |
| | intermittent | **0.687** | 0.673 | 0.623 |
| | erratic | 0.676 | **0.698** | 0.599 |
| | lumpy | 0.653 | **0.692** | 0.576 |
| Llenado | smooth | **0.405** | 0.384 | 0.370 |
| | intermittent | **0.401** | 0.370 | 0.373 |
| | erratic | 0.459 | **0.513** | 0.361 |
| | lumpy | 0.488 | **0.518** | 0.324 |

**Lo que dicen los resultados:**
- **La historia de viajes sí aporta sobre el feed solo.** La proyección con el modelo elegido le gana al stock en los tres horizontes y en los dos eventos, y a 3 h también en todas las clases. Por clase solo se revisó el horizonte de 3 h.
  - A 3 h, la AP sube de 0.624 a 0.683 en vaciado y de 0.344 a 0.437 en llenado.
  - Con la alarma calibrada (precisión de ~71 %), el modelo elegido detecta el 52.3 % de los vaciados, el ingenuo el 45.8 % y la foto sola el 27.8 %.
  - El ingenuo también le gana al stock, salvo en llenado de estaciones `intermittent` (0.370 contra 0.373).
- **Contra el ingenuo estacional depende de dónde se mire.**
  - **En AP,** que promedia todos los umbrales, el elegido no le gana a 2-3 h. A 1 h sí: 0.517 contra 0.496 en vaciado y 0.409 contra 0.400 en llenado. A 3 h pierde: 0.683 contra 0.690 en vaciado y 0.437 contra 0.462 en llenado.
  - **El patrón de AP por clase es parejo en los dos eventos:** el elegido gana en `smooth` e `intermittent`, y el ingenuo en `erratic` y `lumpy`.
  - **En el punto de operación** (vaciado a 3 h con ~70 % de precisión), el elegido detecta más que el ingenuo en las cuatro clases. La ventaja va de 2.5 puntos en `smooth` a 16.5 en `intermittent`.
- **Hipótesis, no verificada.** En el pronóstico, la serie horaria es por estación y hora del día, con todos los días de la semana juntos.
  - Croston, SBA y TSB dan un solo nivel por hora para lunes y domingo por igual. El ingenuo repite el mismo día de la semana anterior.
  - Al sumar 12 pasos, ese sesgo entre semana y fin de semana se acumula, y pesa más en las estaciones `erratic` y `lumpy`, las de más demanda y variación.
  - Además, el modelo se eligió por MASE del pronóstico, no por la métrica de riesgo.
- **El 32 % de los vaciados a 3 h son de una sola foto** (de 21 % en `lumpy` a 38 % en `smooth`). Son vaciados breves que una foto cada 15 min apenas alcanza a ver.
- **El umbral de máximo F1 daba demasiadas alarmas.** A las 11:45 del 2026-11-02, la mitad de las estaciones quedaba en alarma de vaciado (322 de 617), con precisión de 0.593. Con la precisión mínima de 70 %, el umbral baja de 5 a 2 bicis proyectadas: quedan 151 estaciones en alarma, con precisión de 0.712 y exhaustividad de 0.523.

**Lista de rebalanceo del 2026-11-02 a las 11:45** (lunes; la tarea siguió en modo `normal` y esa es la última foto):
- **Estaciones con pronóstico:** 617. De ellas, 151 en alarma de vaciado y 27 de llenado.
- **Movimientos emparejados:** 183, con 331 bicis, a 0.36 km en promedio y 0.81 km como máximo.
  - 6 salen de estaciones que se llenan: 7 bicis, a 0.29 km en promedio.
  - 177 salen de estaciones con sobrante: 324 bicis, a 0.36 km en promedio.
- **Receptoras:** 150. A 122 las cubre un solo movimiento, a 25 dos y a 3 tres o cuatro.
- **Sin cubrir:** ninguna.
- **Sobrante sin destino:** 21 estaciones que se llenan, con 62 bicis, no tienen receptora cerca.
- **Antes, con máximo F1 y "primero las que se llenan":**
  - 414 movimientos con 971 bicis, a 0.81 y 1.93 km en promedio, y 66 receptoras sin cubrir;
  - por ejemplo, la 235-236 recibía de 5 estaciones que se llenan, de 1 a 3 bicis cada una y hasta a 2.6 km, antes de usar una con sobrante a 0.36 km.

## Límites de la primera evaluación (2026-11-02)

- **Antigüedad del pronóstico:** `forecast_next` se entrenó hasta el 2026-09-29, así que en la prueba pronostica con 26 a 34 días de anticipación. Las evaluaciones posteriores, con el pronóstico reentrenado, están más abajo.
- **Movimientos del operador:** los camiones de rebalanceo no están en los viajes. El feed sí los ve, así que la evaluación los cuenta como error de todos los métodos por igual.
- **Lista en vivo:** el job semanal no da una lista operativa. Desde el 2026-11-19 la calcula la Function cada 15 min (ver "Lista en vivo").
- **Noche:** de 21:15 a 05:15 no se evalúa. Además, entre una foto y la siguiente (15 min) se pueden escapar vaciados muy breves.

## Corrida en Azure (2026-11-09)

Salida sin truncar de la tarea `78168035580347`, corrida `684424188379814`. Reporta **555,916 orígenes por método**. Calibración hasta el **2026-10-25 inclusive**; prueba a partir del 26. La corrida local usó 514,981 orígenes por método y calibración hasta el 24: las métricas corresponden a cortes distintos y no miden por sí solas una mejora del modelo entre entornos.

**Prueba a 3 h, clase all:**

| Evento | Método | Orígenes | Positivos | Precisión | Exhaustividad | F1 | AP |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Vaciado | forecast | 184,640 | 84,796 | 0.764 | 0.453 | 0.569 | 0.717 |
| Vaciado | seasonal_naive | 184,640 | 84,796 | 0.751 | 0.418 | 0.537 | 0.717 |
| Vaciado | stock | 184,640 | 84,796 | 0.743 | 0.273 | 0.400 | 0.647 |
| Llenado | forecast | 216,427 | 11,883 | 0.453 | 0.556 | 0.499 | 0.441 |
| Llenado | seasonal_naive | 216,427 | 11,883 | 0.441 | 0.607 | 0.511 | 0.456 |
| Llenado | stock | 216,427 | 11,883 | 0.366 | 0.419 | 0.390 | 0.307 |

En vaciado a 3 h, el elegido detecta más casos con la alarma calibrada; la AP de forecast y del ingenuo coincide **a tres decimales**, sin demostrar igualdad exacta. En llenado a 3 h, el ingenuo conserva mayor AP. La regla de precisión mínima de 70 % se aplica al vaciado a 3 h; las demás usan máximo F1. El 31.6 % de los vaciados de prueba a 3 h se observa en una sola foto.

**Lista de rebalanceo:** corte `as_of = 2026-11-04T21:15:00`, hora local CDMX. De 650 estaciones, 256 tienen alarma de vaciado y 55 de llenado. Hay 329 movimientos emparejados con 586 bicis, 9 registros de necesidad sin cubrir (20 bicis) y 51 de sobrante sin destino (259 bicis). El resumen no incluye distancia media.

Aunque se calculó el 9 de noviembre, la lista describe el estado del **4 de noviembre a las 21:15**. Silver se omitió en esta corrida y el resumen no demuestra que se hayan procesado fotos posteriores. Es un resultado del backfill, no una lista operativa actual. La siguiente corrida completa debe actualizar silver y comprobar el nuevo corte de riesgo y la vigencia de `forecast_next`, que termina el 2026-11-10.

Mantenimiento confirmado para las tres tablas. El programa reportó 165 s internos; Databricks, 470 s de ejecución, 1 s de preparación y 1 s de limpieza. No son el mismo alcance de medición.

## Bloqueo de calibración en la corrida del 2026-11-11

La tarea Risk terminó en SUCCESS, con salida sin truncar, pero su resultado no habilita la operación. El corte es **2026-11-11 13:30 CDMX**; hay 635 estaciones en el resumen del plan, 0 alarmas de vaciado/llenado y ningún movimiento. Los **12 umbrales de forecast y seasonal_naive son null**; sus métricas de alarma tienen precisión y F1 nulos y exhaustividad 0. El cero de alarmas no demuestra ausencia de riesgo.

**Diagnóstico a partir del código local y las salidas:** read_rates usa solo forecast_next, cuyo horizonte nuevo empieza el **2026-10-31**. calibration_end elige la mitad de los orígenes evaluables de stock y devuelve **2026-10-29**. Por tanto, no hay orígenes de forecast/ingenuo dentro del periodo de calibración. evaluate recibe histogramas vacíos para esos métodos y choose_threshold devuelve None; _below mantiene falsas las alarmas sin umbral. No se inspeccionó la wheel remota ni cada fila de las tablas, pero la ruta del código local explica los resultados reportados.

Los orígenes totales son 778,107 para stock y 313,830 para cada método de pronóstico. En vaciado a 3 h, forecast e ingenuo se evalúan sobre 245,508 casos (98,864 positivos): AP 0.661 y 0.658. Stock usa 279,912 casos (114,700 positivos), AP 0.614, precisión 0.720 y exhaustividad 0.279. **No son poblaciones iguales**: no comparar directamente esas AP con stock ni con la corrida del día 9. En llenado a 3 h, AP 0.435/0.422/0.292, también con distintos conjuntos para stock.

**Pendiente antes de activar el horario:** corregir la selección temporal para que calibración y prueba tengan orígenes evaluables de los métodos comparados, sin usar el periodo de prueba para elegir umbrales; añadir una validación que impida presentar una calibración vacía como un plan operativo sin alertas. Reproducir este caso en pruebas locales y validar la salida corregida. No se cambió código, no se relanzó Databricks y no se modificaron umbrales en esta revisión.

## Corrección local de calibración — 0.1.3 (2026-11-11)

La corrección usa la intersección de estación y origen disponible para forecast, seasonal_naive y stock. El corte automático toma la mitad de los orígenes comunes con etiqueta a 3 h y reserva al menos un día posterior para prueba. Se exige un mínimo de dos días; el corte manual también debe producir histogramas válidos. Stock conserva sus proyecciones fuera de la intersección, pero esas filas ya no se usan para comparar métodos.

La calibración excluye los orígenes cuya ventana de 3 h alcanza el día de prueba. Los umbrales se eligen solo con calibración. La evaluación exige observaciones en ambos periodos para cada método, evento y horizonte; si falta población o no hay positivos suficientes para obtener un umbral, falla antes de escribir las tres tablas de Risk. No reemplaza una calibración inválida por cero alertas.

Las pruebas cubren pronósticos que empiezan después del corte antiguo de stock, poblaciones iguales por método, corte manual inválido sin escrituras, días insuficientes, histogramas vacíos, ausencia de positivos, etiquetas que cruzan el corte y cambios de etiquetas de prueba que no alteran los umbrales. Los conteos históricos de evaluación no se sustituyen: las métricas nuevas usarán una población común y pueden cambiar.

Wheel local 0.1.3 preparada; la configuración local de Terraform apunta a esa versión. Falta desplegarla y validar Risk en Azure. La última corrida cloud sigue siendo la del día 11 con calibración inválida. No se aplicó infraestructura ni se ejecutó Databricks; costo Azure de esta corrección local: 0. El horario continúa pausado y el costo de la corrida anterior sigue pendiente.

Validación final local de 0.1.3 (2026-11-11): 329 pruebas aprobadas, 7 omitidas y 2 deseleccionadas en la suite sin Spark; 12 pruebas de Risk con Spark/Delta aprobadas, incluida la regresión y la purga temporal. Ruff sin incidencias. Wheel verificada contra el código fuente; SHA256 3216ecd641fd719b52e653fb0c2f15d310058421d2ff0c1487c7c378d7867a9e. No se ejecutaron las demás suites de integración Spark ni una corrida cloud de la corrección.

### Wheel 0.1.3 desplegada (2026-11-12)

La salida de aplicación de Terraform confirma 1 recurso agregado, 1 actualizado y 1 eliminado. El archivo wheel 0.1.1 se eliminó en 10 s, la wheel 0.1.3 se creó en 3 s y el job 251286548500947 se actualizó en 4 s. La ruta publicada es /Workspace/Shared/ecobici/ecobici_demand_azure-0.1.3-py3-none-any.whl. La ubicación externa devuelta es abfss://lake@stecobicilakexxxxx.dfs.core.windows.net/.

El despliegue de la corrección está confirmado. La solicitud para ejecutar solo risk en modo STANDARD devolvió la corrida 87331392289278. Quedan revisar sus metadatos y salida detallada. Comprobar población común, corte de calibración, umbrales válidos y plan resultante. La aplicación corresponde al plan revisado con horario PAUSED.

El costo de la próxima validación y el de la corrida completa del día 11 siguen pendientes de medición. CI y despliegue de la Function con el respaldo de catálogos también siguen por confirmar.

### Resultado de ejecución de Risk 0.1.3 (2026-11-12)

La corrida 87331392289278 del job 251286548500947 terminó en TERMINATED / SUCCESS, con modo efectivo STANDARD y trigger ONE_TIME. Comenzó el 2026-11-12 a las 17:51:04.570 UTC y terminó a las 18:01:06.574 UTC, equivalentes a 11:51:04.570–12:01:06.574 CDMX. La duración total del job fue 602,004 ms, equivalente a 10 min 2.004 s.

La tarea risk 1038975057703349 terminó en SUCCESS en intento 0. Reporta 245 s de preparación, equivalentes a 4 min 5 s, y 356 s de ejecución, equivalentes a 5 min 56 s. Limpieza reportada de 0. Silver, Gold y Forecast figuran SKIPPED / DISABLED por selección parcial.

Los metadatos confirman la terminación de la tarea. Queda revisar su salida detallada para validar población común, corte de calibración, umbrales y plan de rebalanceo. El costo de esta validación y de la corrida completa del día 11 sigue pendiente. Horario PAUSED según el plan aplicado.

## Métricas de Risk 0.1.3 sobre población común (2026-11-12)

La salida de la tarea 1038975057703349, corrida 87331392289278, está completa y reporta logs_truncated = false. La corrección usa evaluation_population = common_station_origin, calibra hasta el 2026-11-07 y obtiene los 18 umbrales finitos. Se comprobaron conteos iguales de orígenes y positivos entre los tres métodos en las seis combinaciones de evento y horizonte de prueba.

En vaciado a 3 h, los tres métodos tienen 110,186 orígenes y 44,124 positivos. Forecast alcanza precisión 0.706, exhaustividad 0.488, F1 0.577 y AP 0.658. El ingenuo obtiene 0.726, 0.279, 0.404 y 0.660, respectivamente. Stock obtiene 0.709, 0.271, 0.392 y 0.596. Forecast mejora la exhaustividad en 20.9 puntos porcentuales frente al ingenuo con el umbral calibrado, mientras la AP del ingenuo es 0.002 mayor. La selección para vaciado a 3 h usa min_precision en los tres métodos.

El plan tiene corte 2026-11-11 13:30 CDMX, con 635 estaciones, 230 alarmas de vaciado y 54 de llenado. Reporta 280 movimientos emparejados con 458 bicis y 47 registros de sobrante sin destino con 147 bicis. El corte corresponde a las fotos de Silver usadas en esta ejecución parcial.

Mantenimiento confirmado para stockout_risk, risk_evaluation y rebalance_plan. Tiempo interno del programa de 191 s. La revisión valida los resúmenes, las métricas y los umbrales reportados. La comparación fila por fila de las tablas queda fuera de esta revisión.

La corrección de calibración queda validada en Azure. Sigue medir el consumo de la corrida completa del día 11 y de esta validación del día 12, comprobar presupuesto y confirmar CI y despliegue de la Function con el respaldo de catálogos. El horario figura PAUSED según el plan aplicado.


| Evento a 3 h | Método | Precisión | Exhaustividad | F1 | AP |
| --- | --- | --- | --- | --- | --- |
| Vaciado | forecast | 0.706 | 0.488 | 0.577 | 0.658 |
| Vaciado | seasonal_naive | 0.726 | 0.279 | 0.404 | 0.660 |
| Vaciado | stock | 0.709 | 0.271 | 0.392 | 0.596 |
| Llenado | forecast | 0.538 | 0.537 | 0.538 | 0.496 |
| Llenado | seasonal_naive | 0.472 | 0.605 | 0.530 | 0.492 |
| Llenado | stock | 0.371 | 0.400 | 0.385 | 0.304 |

En llenado a 3 h, cada método se evalúa sobre 126,243 orígenes y 7,548 positivos. Los conjuntos comunes por evento/horizonte son vaciado 1 h 114,517/22,654, vaciado 2 h 112,343/35,419, llenado 1 h 131,132/3,372 y llenado 2 h 128,665/5,622, expresados como orígenes/positivos. La proporción de vaciados breves a 3 h es 0.299 en calibración y 0.313 en prueba.

origins_by_method conserva el volumen total de proyecciones disponible para cada método, con 778,107 de stock y 313,830 por cada método de pronóstico. La tabla de métricas usa los conjuntos comunes verificados en test_all.

### Costo de la validación pendiente de registro (corte del 2026-11-12)

El reporte parcial del día 12 suma 0.022059 USD y el cargo de cómputo serverless de la corrida Risk 87331392289278 sigue pendiente de aparecer. La corrida completa del día 11 ya tiene 2.998416 DBU-hora y 1.409256 USD de cómputo atribuidos por día UTC. Detalle en [costos.md](costos.md#consumo-medido-consulta-del-2026-11-12).

### Risk de Azure revisado (2026-11-17)

La tarea 267392776243659, corrida 911577116136332, usa calibración hasta 2026-11-10, evaluación common_station_origin y 18 umbrales finitos. Los seis grupos de evento y horizonte tienen los mismos orígenes y positivos para los tres métodos. En vaciado a 3 h se comparan 186,916 orígenes y 60,897 positivos; en llenado a 3 h, 208,327 y 10,512. El corte y la población difieren de la validación del día 12.

| Evento a 3 h | Método | Precisión | Exhaustividad | F1 | AP |
| --- | --- | --- | --- | --- | --- |
| Vaciado | forecast | 0.641 | 0.497 | 0.560 | 0.594 |
| Vaciado | seasonal_naive | 0.611 | 0.330 | 0.429 | 0.564 |
| Vaciado | stock | 0.678 | 0.279 | 0.395 | 0.555 |
| Llenado | forecast | 0.459 | 0.559 | 0.504 | 0.426 |
| Llenado | seasonal_naive | 0.378 | 0.639 | 0.475 | 0.393 |
| Llenado | stock | 0.365 | 0.495 | 0.420 | 0.332 |

La precisión objetivo de 70 % se usa para elegir el umbral de vaciado a 3 h en calibración. En prueba, Forecast registra 64.1 % de precisión y 49.7 % de exhaustividad. El ingenuo registra 61.1 % y 33.0 %, y stock 67.8 % y 27.9 %.

El plan corresponde al 2026-11-17 a las 11:45 CDMX, con 613 estaciones, 283 alarmas de vaciado y 58 de llenado. Contiene 345 movimientos y 608 bicicletas, 5 necesidades sin cubrir con 10 bicicletas y 51 sobrantes sin destino con 158 bicicletas. Tiempo interno de 222 s y mantenimiento confirmado de las tres tablas.

### Risk del ciclo revisado (2026-11-18)

La tarea 838446675051182, corrida 808790569354204, conserva calibración hasta 2026-11-10, evaluación common_station_origin y los mismos 18 umbrales finitos y reglas de selección del día 17. La población de prueba se amplía y sigue siendo igual entre los tres métodos en los seis grupos de evento y horizonte. Vaciado a 3 h usa 219,594 orígenes y 79,519 positivos; llenado a 3 h usa 250,679 y 12,871.

| Evento a 3 h | Método | Precisión | Exhaustividad | F1 | AP |
| --- | --- | --- | --- | --- | --- |
| Vaciado | forecast | 0.684 | 0.505 | 0.581 | 0.637 |
| Vaciado | seasonal_naive | 0.655 | 0.331 | 0.440 | 0.608 |
| Vaciado | stock | 0.708 | 0.289 | 0.410 | 0.591 |
| Llenado | forecast | 0.475 | 0.562 | 0.515 | 0.444 |
| Llenado | seasonal_naive | 0.387 | 0.633 | 0.480 | 0.400 |
| Llenado | stock | 0.369 | 0.479 | 0.417 | 0.328 |

El plan corresponde al 2026-11-18 a las 13:15 CDMX, con 626 estaciones, 303 alarmas de vaciado y 54 de llenado. Contiene 336 movimientos y 553 bicicletas, 42 necesidades sin cubrir por 66 bicicletas y 43 sobrantes sin destino con 119 bicicletas. Tiempo interno de 223 s y mantenimiento confirmado de las tres tablas. La precisión objetivo de 70 % se utiliza en calibración para vaciado a 3 h. En esta población de prueba, Forecast registra 68.4 % de precisión y 50.5 % de exhaustividad.

## Lista en vivo (0.1.5, preparada el 2026-11-19)

El job es semanal, pero la lista de rebalanceo sirve en el momento. La Function la calcula cada 15 min con la última foto, sin Databricks.

- **Lo que deja el job** (`gold/live_inputs/`, JSON Lines en un archivo `part-*.json`, sobrescrito en cada corrida):
  - una fila por estación con foto en el corte y pronóstico: `station`, `station_id`, `name`, `lat`, `lon` y las tasas por hora del modelo elegido (`forecast_next`, `selected`) para retiros y llegadas, desde el día del corte hasta 8 días después;
  - repetidos en cada fila: el esquema, `generated_at`, el corte (`as_of`), `horizon_end` (el último día con tasas), θ de vaciado y de llenado a 3 h del método `forecast`, `max_km` y la versión del paquete.
- **Lo que hace la Function** (temporizador `risk_live`, `ECOBICI_RISK_SCHEDULE`, 45 s después de cada cuarto de hora):
  - lee la última foto de `bronze/gbfs/station_status/`; si tiene más de 10 min, no hace nada;
  - redondea la foto a su marca local de 15 min y solo calcula de 05:15 a 21:15, como los orígenes del job;
  - descarta las estaciones que no rentan, no están instaladas o no reportan hace más de 1 h (`STALE_AFTER_S`), y las que no tienen tasas;
  - proyecta 3 h y arma la lista con las mismas funciones del job (`slot_rates`, `project_path`, `horizon_minimums`, `minutes_below` y `plan_rebalancing`) y la misma regla de alarma (mínimo < θ).
- **Lo que escribe:**
  - `gold/live/rebalance_plan_latest.json`: la lista con su resumen, la marca, el corte de las entradas y la versión;
  - `gold/live/plans/date=AAAA-MM-DD/HHMM.json.gz`: el histórico, una por marca.
- **Estados:** `ok`; `expired` si la ventana de 3 h pasa de `horizon_end` (reemplaza la lista y no va al histórico); `out_of_hours`, `stale_snapshot`, `no_snapshot`, `no_inputs` e `invalid_inputs` no escriben nada, y la lista anterior se queda. `invalid_inputs` cubre el caso de leer mientras el job reescribe las entradas.
- **Prueba de equivalencia** (contenedor): con la foto de la marca `is_latest`, la lista en vivo es igual a `rebalance_plan` del job, movimiento por movimiento, y su resumen es igual al del job.
- **Límites:** los umbrales y las tasas son los de la última corrida semanal; con el horario semanal, las tasas alcanzan para 8 días. La lista no se evalúa: la evaluación sigue en el job.
- **Verificado en Azure (2026-11-19 y 20):** `write.json` deja un solo `part-*.json`, más los marcadores de Databricks, y al sobrescribir no queda el anterior. La Function siguió en 0 USD con el tercer temporizador ([despliegue.md](despliegue.md)).

### Risk 0.1.5 en Azure, con el muestreo corregido (2026-11-19)

Corrida `1110891509493495`, tarea `169578252798958`. Calibración hasta el 2026-11-11. En vaciado a 3 h (219,545 orígenes y 83,478 positivos en prueba), `forecast` da 0.708/0.520/0.600/0.661 en precisión/exhaustividad/F1/AP, el ingenuo 0.667/0.410/0.508/0.632 y la foto sola 0.732/0.303/0.428/0.619.

- `forecast` tiene la mejor AP en los seis grupos de prueba.
- Contra el día 18 también cambiaron el corte y el periodo de prueba, así que la diferencia no se atribuye solo al muestreo.
- La lista al 2026-11-19 15:00 CDMX tiene 348 de 648 estaciones en alarma de vaciado y 397 movimientos `paired` con 735 bicis.
- `live_inputs` quedó con 670 estaciones y `horizon_end = 2026-11-27`.

### Risk del día B (2026-11-20)

Corrida `893409356741861`, tarea `1067697257965747`.
- Misma calibración (hasta el 2026-11-11) y los mismos 18 umbrales que el día A.
- Vaciado a 3 h en prueba (250,110 orígenes y 98,318 positivos), en precisión/exhaustividad/F1/AP: `forecast` 0.719/0.519/0.603/0.673, ingenuo 0.679/0.411/0.512/0.645 y `stock` 0.737/0.303/0.429/0.627.
- `forecast` tiene la mejor AP en los seis grupos.
- Lista a las 14:00 CDMX: 247 de 634 estaciones en alarma de vaciado, y 315 movimientos con 619 bicis.
- La lista en vivo de la misma marca da 258 de 642, porque usa la foto de las 14:00. El job, con silver cerrado a las 13:59, usó la de las 13:55.

## Evaluación por hora del día (0.1.7, preparada el 2026-11-24)

Decisión del 2026-11-24.
- **Las dos observaciones:**
  - la lista del 19 a las 15:00 tenía 348 de 648 estaciones en alarma de vaciado (54 %);
  - en la prueba del 23 la alarma tuvo 0.683 de precisión, debajo del 70 % que se pide en calibración.
- **Qué se agrega:** la tabla `gold/risk_evaluation_hour` con la alarma de vaciado a 3 h por hora local del origen, para los tres métodos y las dos particiones. Usa la misma población (`common_station_origin`, con la purga del corte), las mismas cubetas y la misma θ que `evaluate`, así que la suma de las horas da exactamente la fila global de `risk_evaluation`.
- **En la salida del job:**
  - `alarm_empty_3h`: precisión y exhaustividad de cada método, en calibración y en prueba;
  - `empty_3h_by_hour`: para el modelo elegido en prueba, la hora, los orígenes, la tasa de vaciado, la proporción en alarma, la precisión y la exhaustividad.
- **Cómo se lee:** si las horas con más alarmas son también las que más se vacían, con precisión parecida, la alarma alta de las tardes corresponde a vaciados reales y no a sobrealarma. La comparación entre calibración y prueba muestra si el 0.683 es una deriva entre semanas.
- **No reentrena:** Risk no forma parte de las huellas de gold ni de Forecast.
- **Pruebas:** la suma por hora es igual a la evaluación global en orígenes, positivos y tp/fp/fn/tn, con la misma θ; el resumen coincide con `test_all`. La prueba de fotos cada 5 min también compara estas dos claves.

### La alarma por hora del día (corrida del 2026-11-30)

Corrida `987639220708536`, tarea `177873865109508`. Calibración hasta el 2026-11-17; prueba con 395,019 orígenes y 142,603 vaciados a 3 h (36.1 %).
- **Umbrales:** el de la alarma de `forecast` bajó a θ = 1.0 (era 1.5) y el del ingenuo a −2.0.
- **Vaciado a 3 h** (precisión/exhaustividad/F1/AP): `forecast` 0.708/0.403/0.513/0.634, ingenuo 0.710/0.192/0.302/0.624 y `stock` 0.706/0.297/0.419/0.589. `forecast` tiene la mejor AP en los seis grupos.
- **Calibración contra prueba** (`alarm_empty_3h`): `forecast` 0.719/0.386 en calibración y 0.708/0.403 en prueba. **El 0.683 de la corrida del 23 no se repite:** ahora la prueba queda en el 70 %, y la diferencia con la calibración es de 1.1 puntos.

**Por hora local del origen, con el modelo elegido en prueba:**

| Hora | Orígenes | Se vació en 3 h | En alarma | Precisión | Exhaustividad |
| --- | --- | --- | --- | --- | --- |
| 05 | 8,829 | 34.5 % | 23.2 % | 0.633 | 0.426 |
| 06 | 17,610 | 45.4 % | 25.6 % | 0.730 | 0.412 |
| 07 | 22,540 | 44.4 % | 26.0 % | 0.746 | 0.437 |
| 08 | 24,478 | 38.4 % | 23.6 % | 0.750 | 0.461 |
| 09 | 25,391 | 33.9 % | 18.4 % | 0.755 | 0.410 |
| 10 | 25,639 | 33.4 % | 18.5 % | 0.746 | 0.415 |
| 11 | 26,134 | 35.5 % | 19.4 % | 0.749 | 0.410 |
| 12 | 26,049 | 37.2 % | 20.5 % | 0.730 | 0.402 |
| 13 | 26,011 | 38.9 % | 20.1 % | 0.704 | 0.364 |
| 14 | 26,056 | 41.0 % | 20.2 % | 0.677 | 0.333 |
| 15 | 26,220 | 44.5 % | 22.5 % | 0.694 | 0.352 |
| 16 | 26,413 | 44.6 % | 23.8 % | 0.704 | 0.376 |
| 17 | 26,045 | 39.6 % | 23.4 % | 0.702 | 0.414 |
| 18 | 24,502 | 30.9 % | 20.2 % | 0.673 | 0.440 |
| 19 | 24,583 | 24.4 % | 16.6 % | 0.640 | 0.434 |
| 20 | 25,327 | 20.8 % | 14.2 % | 0.621 | 0.423 |
| 21 | 13,192 | 20.0 % | 12.7 % | 0.664 | 0.423 |

**Lectura:**
- **La alarma sigue a los vaciados reales.** Hay dos picos de vaciado: las 06–07 h (44–45 %) y las 15–16 h (45 %). Ahí también es más alta la proporción en alarma (23–26 %), con una precisión de 0.69 a 0.75.
- **La alarma alta de la tarde no es sobrealarma:** en la tarde se vacían más estaciones de verdad. El 54 % de la lista del 19 a las 15:00 fue de una sola foto, con el umbral anterior (θ = 1.5); en prueba, a las 15 h la alarma cubre el 22.5 % de los orígenes.
- **Donde la alarma acierta menos** es en la noche (19–20 h, 0.62–0.64) y a las 05 h (0.63), con pocos vaciados. Es la parte que habría que mejorar.
- **Lista al 2026-11-30 07:00 CDMX:** 562 estaciones, 178 en alarma de vaciado y 51 de llenado. Propone 319 movimientos `paired` con 904 bicis, 5 `unmet_need` con 10 y 29 `unplaced_surplus` con 151. `live_inputs` vale hasta el 2026-12-08.

### Risk con el pronóstico reentrenado (corrida del 2026-12-07)

Corrida `351462535172268`, tarea `226580897600276`, con `forecast_next` reentrenado (del 2026-11-30 al 2027-01-10).
- **Ventana de una semana:** Risk compara los tres métodos solo donde hay pronóstico, y el reentrenamiento movió su inicio al 2026-11-30. Quedaron 276,281 orígenes para `forecast` y el ingenuo (1,750,687 para `stock`), del lunes 30 de noviembre al corte del lunes 7 a las 07:00.
- **Partición:** calibración hasta el 2026-12-03 (lunes a jueves) y prueba desde el viernes 4, así que la prueba es sobre todo viernes, sábado y domingo.
- **Umbrales a 3 h:** vaciado θ = 2.5 en `forecast` (era 1.0), 1.5 en el ingenuo (era −2.0) y 1.5 en `stock`; llenado 4.0, 2.5 y 6.5.
- **Vaciado a 3 h en prueba** (85,845 orígenes y 17,554 vaciados, 20.4 %), precisión/exhaustividad/F1/AP: `forecast` 0.504/0.571/0.535/0.500, ingenuo 0.528/0.468/0.496/0.491 y `stock` 0.607/0.239/0.343/0.455. `forecast` tiene la mejor AP en los seis grupos.
- **Calibración contra prueba** (`alarm_empty_3h`, precisión/exhaustividad): `forecast` 0.700/0.604 contra 0.504/0.571; ingenuo 0.706/0.574 contra 0.528/0.468; `stock` 0.732/0.287 contra 0.607/0.239.

**Por qué bajó la precisión:**
- Baja en los tres métodos, también en `stock`, que no usa el pronóstico. No viene del reentrenamiento, sino de los días de prueba.
- En prueba se vació a 3 h el 20.4 % de los orígenes. En calibración fue cerca del 41 %: es una estimación a partir del reporte, que con las dos particiones daba 216,684 orígenes y 33.0 % de vaciados. Con la mitad de vaciados, el umbral elegido para 0.70 de precisión en calibración da más falsas alarmas.
- El perfil de la prueba es de fin de semana: no tiene el pico de las 06–07 h (20.7–23.0 %) y su máximo es de 13 a 16 h (28.9–30.4 %).
- Los vaciados de una sola foto suben de 30.4 % en calibración a 37.9 % en prueba.

**Por hora local del origen, con el modelo elegido en prueba:**

| Hora | Orígenes | Se vació en 3 h | En alarma | Precisión | Exhaustividad |
| --- | --- | --- | --- | --- | --- |
| 05 | 4,602 | 9.7 % | 19.0 % | 0.281 | 0.550 |
| 06 | 2,908 | 20.7 % | 21.8 % | 0.394 | 0.415 |
| 07 | 3,722 | 23.0 % | 21.8 % | 0.517 | 0.489 |
| 08 | 4,388 | 20.8 % | 19.9 % | 0.528 | 0.506 |
| 09 | 5,902 | 19.7 % | 17.6 % | 0.564 | 0.505 |
| 10 | 5,402 | 22.2 % | 21.2 % | 0.562 | 0.537 |
| 11 | 4,765 | 24.8 % | 24.4 % | 0.598 | 0.588 |
| 12 | 4,735 | 26.2 % | 26.0 % | 0.606 | 0.600 |
| 13 | 3,576 | 30.4 % | 25.2 % | 0.600 | 0.498 |
| 14 | 4,843 | 29.1 % | 24.9 % | 0.590 | 0.506 |
| 15 | 4,745 | 29.5 % | 29.7 % | 0.580 | 0.584 |
| 16 | 4,703 | 28.9 % | 29.5 % | 0.592 | 0.605 |
| 17 | 7,004 | 22.2 % | 27.9 % | 0.507 | 0.638 |
| 18 | 6,992 | 18.2 % | 25.2 % | 0.476 | 0.661 |
| 19 | 6,983 | 13.4 % | 22.5 % | 0.412 | 0.693 |
| 20 | 7,005 | 9.2 % | 19.5 % | 0.305 | 0.650 |
| 21 | 3,570 | 8.4 % | 15.5 % | 0.340 | 0.629 |

- **Lista al 2026-12-07 07:00 CDMX:** 588 estaciones, 169 en alarma de vaciado y 82 de llenado. Propone 250 movimientos `paired` con 642 bicis, 0 `unmet_need` y 59 `unplaced_surplus` con 285 bicis. `live_inputs` tiene 675 estaciones y vale hasta el 2026-12-15.
- **Lo que deja ver:** cada vez que Forecast reentrena con un CSV nuevo, la ventana de Risk vuelve a empezar en el primer día del pronóstico nuevo. Entonces la calibración y la prueba pueden caer en pocos días de un solo tipo. La corrida del 2026-12-14 tendrá dos semanas, pero va a volver a pasar con el CSV de diciembre. Queda pendiente, sin decidir.

## Pronóstico vigente (0.1.9, preparada el 2026-12-07)

Decisión del 2026-12-07, después de la corrida del 7 de diciembre: guardar el pronóstico vigente de cada semana para que Risk evalúe cada día con el pronóstico que estaba en uso, y que la ventana no vuelva a empezar con cada reentrenamiento.
- **Qué se guarda:**
  - al empezar, Risk revisa el historial Delta de `forecast_next`. Si su última escritura (operaciones `WRITE`, `CREATE TABLE AS SELECT` o `REPLACE TABLE AS SELECT`) es más nueva que la última guardada, copia la tabla a `gold/forecast_issues`;
  - la hora de la publicación es la del commit (`timestamp` del historial), y `valid_from` es su día local;
  - se copian el grano hora del modelo elegido y del ingenuo: unos 2.3 millones de filas por publicación.
- **Por qué no se usan versiones viejas de `forecast_next`:** en DBR 18.0 o posterior, "time travel queries are blocked if they request a version older than the `deletedFileRetentionDuration` table property (default 7 days)" (docs.databricks.com, "Work with table history"). Por eso no se puede recuperar el pronóstico del 23 de noviembre: el historial empieza con el del 7 de diciembre.
- **Regla:**
  - cada origen usa el último pronóstico publicado hasta su día local (`ecobici.risk.issue_in_force`);
  - la lista se decide por día, igual para todas las estaciones: si una estación no está en el pronóstico vigente, solo queda `stock`;
  - un origen anterior al primer pronóstico guardado usa ese primero y queda marcado (`issue_fallback`). No hay fuga, porque todo pronóstico empieza después de su último día de entrenamiento, pero no es el que estaba en uso.
- **Ventana de evaluación:** los últimos 28 días de fotos (`--eval-days`), hasta `--as-of` o la última foto.
  - Sin tope, la ventana crecería cada semana con el historial, y con ella el costo de Risk. Hasta 0.1.8, `stock` ya proyectaba todas las fotos de silver (1,750,687 orígenes el 7 de diciembre).
  - Con 4 semanas, la calibración y la prueba quedan de unas 2 semanas cada una, y las dos tienen días entre semana y de fin de semana.
- **Lo que no cambia:**
  - la lista del job usa el pronóstico vigente en el corte, que el lunes es el recién publicado;
  - `live_inputs` sigue leyendo `forecast_next`;
  - Forecast y gold no cambian ni su huella: no reentrena ni reconstruye.
- **Salida:**
  - `window`: inicio y fin de la ventana, en hora local;
  - `forecast_issues`: lo agregado en la corrida, cuántos hay guardados y, por cada uno que se usó, [publicado (UTC), vigente desde, respaldo, orígenes del modelo elegido];
  - `stockout_risk` gana `forecast_issued_at` e `issue_fallback`.
- **Qué esperar:**
  - **2026-12-14:** la primera corrida guarda el pronóstico del 7 de diciembre. Los orígenes del 30 de noviembre al 6 de diciembre lo usan como respaldo, igual que en 0.1.8, y desde el 7 ya es el vigente. La ventana va del 16 de noviembre al 14 de diciembre, pero solo hay pronóstico desde el 30.
  - **Desde el CSV de diciembre:** los días anteriores al reentrenamiento siguen con el pronóstico del 7 de diciembre, y la ventana ya no vuelve a empezar.
- **Pruebas:**
  - pura: la regla por día, con dos publicaciones el mismo día y el respaldo;
  - proyector sin Spark: cada origen usa el vigente aunque haya uno más nuevo;
  - Spark: la copia una sola vez por escritura, con su día local, y la ventana de 2 días sobre el fixture.
  - Host: 350 aprobadas y 11 omitidas. Contenedor: las 20 de Risk aprobadas en 2 min 46 s.

### Primera corrida con el pronóstico vigente (2026-12-14)

Corrida `849166349368685`, tarea `251849246938598`, con la wheel 0.1.10.
- **Pronóstico vigente:**
  - guardó la publicación del 2026-12-07 a las 13:29:25 UTC (`valid_from` 2026-12-07). Es la única guardada hasta ahora;
  - 273,378 orígenes de `forecast` la usan como vigente (del 7 al 13 de diciembre);
  - 272,707 la usan como respaldo (`issue_fallback`, del 30 de noviembre al 6 de diciembre). Es lo esperado.
- **Ventana de 28 días,** del 2026-11-16 al 2026-12-14 a las 07:00:
  - `stock` tiene 1,085,705 orígenes. El 7 eran 1,750,687, con todo silver;
  - `forecast` y el ingenuo tienen 546,085, desde el 30 de noviembre: antes no hay pronóstico guardado.
- **Partición:**
  - calibración del 30 de noviembre al 5 de diciembre, toda con el respaldo;
  - prueba del 6 al 13 de diciembre, con el vigente desde el 7. La prueba ya tiene días entre semana y de fin de semana.
- **Umbrales a 3 h:**
  - vaciado: θ = 1.5 en `forecast` (era 2.5), 0.5 en el ingenuo (era 1.5) y 1.5 en `stock` (sin cambio);
  - llenado: 3.5, 2.5 y 5.5 (eran 4.0, 2.5 y 6.5).
- **Vaciado a 3 h en prueba:** 179,600 orígenes y 37,146 vaciados (20.7 %).

  | Método | Precisión | Exhaustividad | F1 | AP |
  | --- | --- | --- | --- | --- |
  | `forecast` | 0.585 | 0.461 | 0.516 | 0.515 |
  | Ingenuo | 0.569 | 0.342 | 0.427 | 0.511 |
  | `stock` | 0.630 | 0.268 | 0.376 | 0.484 |

  - **AP por grupo:** `forecast` tiene la mejor en 5 de los 6 grupos. En llenado a 3 h gana el ingenuo (0.471 contra 0.453), y en llenado a 2 h empatan a tres decimales (0.437 contra 0.436).
- **Calibración contra prueba** (`alarm_empty_3h`, precisión/exhaustividad):

  | Método | Calibración | Prueba |
  | --- | --- | --- |
  | `forecast` | 0.721/0.452 | 0.585/0.461 |
  | Ingenuo | 0.705/0.378 | 0.569/0.342 |
  | `stock` | 0.704/0.276 | 0.630/0.268 |

- **Vaciados de una sola foto:** 32.0 % en calibración y 33.9 % en prueba.

**Por hora local del origen, con el modelo elegido en prueba:**

| Hora | Orígenes | Se vació en 3 h | En alarma | Precisión | Exhaustividad |
| --- | --- | --- | --- | --- | --- |
| 05 | 11,556 | 15.5 % | 13.9 % | 0.477 | 0.429 |
| 06 | 9,071 | 24.7 % | 17.3 % | 0.582 | 0.408 |
| 07 | 11,796 | 23.9 % | 17.4 % | 0.604 | 0.438 |
| 08 | 13,376 | 21.3 % | 15.7 % | 0.621 | 0.459 |
| 09 | 16,310 | 21.4 % | 14.5 % | 0.668 | 0.451 |
| 10 | 13,873 | 21.9 % | 15.3 % | 0.661 | 0.462 |
| 11 | 11,645 | 23.7 % | 17.3 % | 0.671 | 0.489 |
| 12 | 9,845 | 26.1 % | 18.9 % | 0.674 | 0.488 |
| 13 | 8,653 | 27.9 % | 17.9 % | 0.653 | 0.420 |
| 14 | 8,231 | 25.6 % | 17.5 % | 0.584 | 0.399 |
| 15 | 7,111 | 24.2 % | 20.4 % | 0.523 | 0.441 |
| 16 | 7,132 | 22.3 % | 22.3 % | 0.509 | 0.507 |
| 17 | 9,373 | 18.3 % | 19.7 % | 0.496 | 0.534 |
| 18 | 9,380 | 15.5 % | 16.9 % | 0.489 | 0.532 |
| 19 | 9,880 | 11.7 % | 13.0 % | 0.432 | 0.482 |
| 20 | 13,841 | 14.6 % | 12.7 % | 0.548 | 0.478 |
| 21 | 8,527 | 16.3 % | 12.7 % | 0.633 | 0.493 |

**Lectura:**
- **La precisión en prueba subió de 0.504 a 0.585,** con una prueba de 8 días en lugar de un fin de semana. Pero sigue debajo de 0.70 en los tres métodos, y en los tres cae unos 7 a 14 puntos desde la calibración. Igual que el 7, no viene del pronóstico.
- **Diciembre tiene menos vaciados,** y no solo en fin de semana:
  - la prueba, ya con días entre semana, tiene 20.7 % de vaciados a 3 h, contra 36.1 % en la prueba del 30 de noviembre;
  - el máximo por hora es 27.9 %, a las 13 h, contra 44–45 % a las 06–07 h y a las 15–16 h en noviembre;
  - la causa no se verificó.
- **Dónde acierta la alarma:**
  - más, de 09 a 12 h (0.66–0.67);
  - menos, a las 19 h (0.43), a las 05 h (0.48) y de 17 a 18 h (0.49–0.50);
  - de 16 a 18 h, la proporción en alarma iguala o pasa la de vaciados.
- **Lista al 2026-12-14 07:00 CDMX:**
  - 591 estaciones, 143 en alarma de vaciado y 77 de llenado;
  - 192 movimientos `paired` con 491 bicis, 0 `unmet_need` y 69 `unplaced_surplus` con 441 bicis;
  - `live_inputs` tiene 675 estaciones y vale hasta el 2026-12-22.
- **Lo que sigue:**
  - la ventana deja atrás los días de respaldo con la corrida del 2027-01-04, la primera con la ventana desde el 7 de diciembre;
  - la precisión en prueba debajo de 0.70 queda en observación, sin decidir.
