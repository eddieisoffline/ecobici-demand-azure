# ecobici-demand-azure

[![CI](https://github.com/eddieisoffline/ecobici-demand-azure/actions/workflows/ci.yml/badge.svg)](https://github.com/eddieisoffline/ecobici-demand-azure/actions/workflows/ci.yml)

**¿Qué estaciones de ECOBICI se van a quedar sin bicis, o sin anclajes, en las próximas 3 horas, y de dónde conviene mover bicis?**

ECOBICI, el sistema de bicicletas públicas de la Ciudad de México, tiene 677 estaciones. Una vacía deja a la gente sin bici; una llena no deja devolverla. Este proyecto junta los viajes históricos con el estado en vivo de cada estación, pronostica la demanda por hora, la convierte en riesgo de desabasto y arma una lista de rebalanceo. Corre en Azure, con una meta de costo de 5 USD al mes.

![Mapa de la Ciudad de México con las estaciones en alarma de vaciado y de llenado a 3 horas](docs/img/powerbi-mapa-riesgo.png)

*Estaciones en alarma el 2026-12-07 a las 07:00: en rojo las que se vacían en 3 h y en morado las que se llenan. Las otras cuatro páginas del reporte están en [docs/powerbi.md](docs/powerbi.md#capturas).*

## Resultados

Cifras medidas, con corte al 2026-12-14.

- **Datos:** 72.5 millones de viajes (julio de 2022 a noviembre de 2026) y 7.3 millones de registros de estado de estaciones. La capa gold suma lo mismo que silver en 265 de 265 chequeos mensuales.
- **Pronóstico:** le gana al ingenuo estacional en los dos granos. El error baja 25 % por día y 14 % por hora (tabla de abajo).
- **Alarma de vaciado a 3 h:** detecta más vaciados que las dos líneas base. En noviembre, con la misma precisión que ellas; en diciembre, los tres métodos quedan debajo de la meta de 70 % ([Límites](#límites)).
- **Operación:** un job semanal (18 minutos sin viajes nuevos, 37 cuando carga el mes y reentrena) y una lista de rebalanceo que se recalcula cada 15 minutos.

**Pronóstico de retiros.** MASE mediana entre estaciones, en 8 semanas de backtesting (del 5 de octubre al 29 de noviembre de 2026). El ingenuo estacional repite lo de la semana anterior, y MASE es el error absoluto medio en relación con el de ese método durante el entrenamiento: menor es mejor.

| Grano | Modelo elegido | Ingenuo estacional | Estaciones donde gana el modelo |
| --- | --- | --- | --- |
| Día | **0.929** (ETS) | 1.246 | 99.3 % |
| Hora | **0.887** (SBA) | 1.033 | 96.3 % |

**Alarma de vaciado a 3 h.** Cada método elige su umbral en unos días y se mide en otros posteriores. "Solo la foto" usa las bicis que hay en ese momento, sin pronóstico.

| Método | Nov: precisión | Nov: vaciados detectados | Dic: precisión | Dic: vaciados detectados |
| --- | --- | --- | --- | --- |
| **Modelo elegido** | 70.8 % | **40.3 %** | 58.5 % | **46.1 %** |
| Ingenuo estacional | 71.0 % | 19.2 % | 56.9 % | 34.2 % |
| Solo la foto | 70.6 % | 29.7 % | 63.0 % | 26.8 % |

Nov: del 18 al 30 de noviembre, donde se vació el 36.1 % de los casos. Dic: del 6 al 13 de diciembre, con 20.7 %.

## Arquitectura

```mermaid
flowchart TB
    CSV["Viajes: un CSV por mes"] --> TRIPS
    FEED["Feed GBFS: estado en vivo"] --> SNAP

    subgraph FN["Azure Functions"]
        TRIPS["Descarga de viajes<br/>cada semana"]
        SNAP["Recolector de fotos<br/>cada 15 min"]
        LIVE["Lista de rebalanceo en vivo<br/>cada 15 min"]
    end

    TRIPS --> BRONZE[("Bronze en ADLS Gen2")]
    SNAP --> BRONZE

    subgraph DBX["Job semanal en Databricks serverless"]
        SILVER["Silver y contratos"] --> GOLD["Gold"] --> FORECAST["Pronóstico"] --> RISK["Riesgo y rebalanceo"] --> EXPORT["Exportación"]
    end

    BRONZE --> SILVER
    BRONZE -- "última foto" --> LIVE
    RISK -- "tasas y umbrales" --> LIVE
    EXPORT -- "Parquet" --> PBI["Power BI Desktop"]
```

- **Bronze** guarda cada archivo como llegó: los CSV con un manifiesto (sha256, filas y columnas) y las fotos del feed comprimidas.
- **Silver y gold** son tablas Delta. Cada mes de viajes y cada foto pasan por contratos de datos antes de entrar.
- **La infraestructura** está en Terraform. GitHub Actions corre las pruebas y despliega la Function con OIDC, sin secretos en el repositorio.

## Decisiones

- **El grano decide el modelo.** Por día casi no hay ceros (0.4 % en septiembre de 2026) y funciona un suavizamiento exponencial (ETS). Por hora, el 24 % de las estaciones-hora de servicio no tiene retiros, y hacen falta métodos para demanda intermitente (Croston, SBA y TSB). El modelo se elige por clase de demanda. No se usa MAPE, por los ceros.
- **Siempre contra una línea base.** El pronóstico compite con el ingenuo estacional, y el riesgo también con la foto sola. El backtesting respeta el orden del tiempo, y una prueba revisa que no haya fuga.
- **La alarma se calibra y se mide en días distintos.** El umbral pide 70 % de precisión en calibración, para no avisar de más.
- **Solo se usan datos desde julio de 2022.** ECOBICI cambió de sistema el 2022-06-19. Los IDs viejos y nuevos se repiten en 309 valores, y no está verificado que sean las mismas estaciones.
- **Databricks serverless.** Un workspace clásico con red administrada y sin IP públicas crea un NAT gateway que se cobra por hora, aunque no haya nada corriendo. Con serverless no hay red que mantener.
- **El job se salta lo que no cambió.** Sin viajes nuevos, gold no se reconstruye y el pronóstico reutiliza su entrenamiento.
- **Se quitó ARIMA.** Era casi el 80 % del tiempo de los modelos y su error difería del de ETS en 0.006 de MASE o menos. Sin él, cada entrenamiento pasó de 0.96 a 0.41 USD.

## Hallazgos

**En los datos**
- **Unir por el ID equivocado no da error: da otra estación.** El ID de los viajes es el `short_name` del feed, donde coinciden los 676 de septiembre de 2026. Por `station_id` coinciden 537 por casualidad, y 535 apuntan a otra estación. Un contrato impide esa unión.
- **Las URL no siguen ningún patrón.** La página de datos abiertos se lee como catálogo, y el contenido decide si el mes es el que dice el enlace.
- **Hay meses dañados en la fuente.** Mayo de 2024 solo trae del 1 al 15, y en septiembre de 2022 el 39 % de los viajes viene sin la hora del día. Quedan marcados como parciales o sin dato, nunca como demanda cero.
- **Una estación sin comunicación se publica en ceros.** El feed la manda con cero bicis, cero anclajes y fecha de 1970. Tratarla como vacía inventaba desabasto, y validarla tiraba la foto completa: al corregirlo se recuperaron 451 de 563 fotos rechazadas.

**En la demanda**
- Entre semana hay 55,287 retiros diarios y en fin de semana 35,342, un 36 % menos (8 semanas hasta el 29 de noviembre de 2026). La hora pico es el martes a las 17 h.
- Uno de cada tres vaciados aparece en una sola foto dentro de las 3 horas (33.9 % en la prueba de diciembre).

**En Databricks serverless**
- Una `python_wheel_task` ignora lo que devuelve la función de entrada: con `return 1`, la tarea queda en `SUCCESS`. Para que falle hay que lanzar `SystemExit`.
- Después de un `MERGE`, el último commit del historial puede ser un `OPTIMIZE` de la compactación automática. Las métricas se leen del commit de la propia operación.

## Costo medido

Consumo en USD antes del crédito, según Cost Management.

| Concepto | USD |
| --- | --- |
| Arranque, del 3 de noviembre al 3 de diciembre: carga histórica, pruebas y fotos cada 5 min | 12.31 |
| Día con corrida semanal, sin viajes nuevos (2026-12-14) | 0.86 |
| Día con corrida que carga el mes y reentrena (2026-12-07) | 1.40 |
| Día sin corrida, solo con la Function y el almacenamiento | 0.04 |

El primer mes completo de operación cierra el 3 de enero de 2027. El detalle por día y medidor está en [docs/costos.md](docs/costos.md).

## Estado

Solo lo que ya se ejecutó.

| Componente | Estado |
| --- | --- |
| Recolector del feed | En operación desde el 2026-11-04; cada 15 min desde el 2026-12-05 |
| Viajes históricos | 53 meses cargados, de julio de 2022 a noviembre de 2026 |
| Job semanal | Activo; cuatro corridas programadas, todas en `SUCCESS`. La última, el 2026-12-14, tardó 17 min 57 s |
| Lista de rebalanceo en vivo | Cada 15 min, de 05:15 a 21:15, desde el 2026-11-19 |
| Reporte de Power BI | 5 páginas; se versiona la plantilla, sin datos |
| Lectura incremental de las fotos en silver | Desplegada el 2026-12-16; falta medir el ahorro |
| Costo de un mes completo | En medición |

## Límites

- **La alarma acierta menos en diciembre:** 58.5 % de precisión contra la meta de 70 %. Baja en los tres métodos, y en esos días se vacían menos estaciones; la causa no está verificada.
- **El pronóstico no gana en todo.** Para anticipar un llenado a 3 h, el ingenuo estacional tiene mejor precisión promedio (0.471 contra 0.453).
- **La historia del feed es corta:** empieza el 15 de octubre de 2026, y la recolección continua, el 4 de noviembre.
- **La lista no es un plan de rutas.** Da parejas de estaciones a 3 km o menos; no considera camiones, capacidad ni tiempos de traslado.
- **Los movimientos del operador no se conocen.** El feed ve su efecto, pero los datos no dicen cuándo rebalanceó ECOBICI.

## Cómo correrlo

Todo corre en local, sin cuenta de Azure. Hacen falta Python 3.13 y, para Spark, Docker Desktop ([docs/entorno.md](docs/entorno.md)).

```powershell
py -3.13 -m venv .venv
.venv\Scripts\python -m pip install -e ".[dev,azure,functions,trips,forecast]"
.venv\Scripts\python -m pytest -q          # las pruebas de Spark se saltan fuera del contenedor

docker compose build spark
docker compose run --rm spark              # toda la suite, con Spark y Delta, sin red
```

Con datos reales, en `data/lake/`. La historia completa pesa más de 4 GB; con `--month` se baja un solo mes:

```powershell
.venv\Scripts\python -m ecobici.cli fetch-trips --month 2026-09   # o --new para todos los meses
.venv\Scripts\python -m ecobici.cli gbfs                          # una foto del feed

docker compose run --rm spark python -m spark_jobs.silver
docker compose run --rm spark python -m spark_jobs.gold
docker compose run --rm spark python -m spark_jobs.forecast       # necesita varios meses
docker compose run --rm spark python -m spark_jobs.risk           # necesita varios días de fotos
```

El despliegue en Azure está en [docs/infra.md](docs/infra.md).

## Estructura

| Ruta | Contenido |
| --- | --- |
| `src/ecobici/` | Lógica sin Spark: recolector, catálogo e ingesta de viajes, contratos, modelos, riesgo y lista en vivo |
| `spark_jobs/` | Tareas del job: silver, gold, pronóstico, riesgo y exportación |
| `functions/` | Azure Function con tres temporizadores |
| `infra/terraform/` | Dos stacks: `azure` y `databricks` |
| `powerbi/` | Plantilla del reporte, sin datos |
| `tests/` | Pruebas sin red ni credenciales, con [recortes anonimizados](tests/fixtures/README.md) |
| `tools/`, `scripts/` | Utilidades: medición de costos, empaquetado de la Function y apagado total |

**Documentación:**
- **Datos:** [ingesta de viajes](docs/ingesta_viajes.md), [reglas de los viajes](docs/reglas_viajes.md), [recolector del feed](docs/recolector_gbfs.md), [contratos](docs/contratos.md) y [errores conocidos de las fuentes](docs/errores_conocidos.md).
- **Capas y modelos:** [silver](docs/silver.md), [gold](docs/gold.md), [pronóstico](docs/pronostico.md) y [riesgo](docs/riesgo.md).
- **Operación:** [infraestructura](docs/infra.md), [despliegue](docs/despliegue.md), [costos](docs/costos.md) y [Power BI](docs/powerbi.md).

## Datos, licencia y atribución

**Código:** licencia [MIT](LICENSE). No cubre los datos.

**Datos:** ECOBICI, Secretaría de Movilidad (SEMOVI), Gobierno de la Ciudad de México.
- Viajes: [datos abiertos de ECOBICI](https://ecobici.cdmx.gob.mx/datos-abiertos/).
- Estado de las estaciones: [feed GBFS](https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json).

**Condiciones de uso de los datos:**
- Ni la página ni el feed indican una licencia.
- El [contrato público del servicio](https://www.semovi.cdmx.gob.mx/storage/app/media/DCVLPP/CT-049-2026%20Testado_compressed-1.pdf) (CT-049-2026, firmado en agosto de 2026) define los datos abiertos como los que "pueden ser usados, reutilizados y redistribuidos por cualquier interesado" (pág. 44). También obliga a publicar cada mes los viajes anonimizados (págs. 116 y 117). No menciona el feed por su nombre.
- La atribución sigue la [Licencia de Gobierno Abierto de la Ciudad de México](https://www.cdmx.gob.mx/lgacdmx), que pide citar al Gobierno de la Ciudad de México como origen.

**Qué se publica aquí:** código, agregados, métricas y capturas. No se publican los archivos originales, filas por viaje ni las tablas exportadas. El género, la edad y el ID de bici se eliminan en silver, y en los recortes de prueba son sintéticos.

Este proyecto es independiente: ni ECOBICI ni el Gobierno de la Ciudad de México lo respaldan o lo revisan. Si el titular de los datos pide retirar algo, se retira.
