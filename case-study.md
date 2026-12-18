---
title:
  es: "Demanda por estación en ECOBICI con datos en vivo"
  en: "ECOBICI Station Demand with Live Data"
slug: "ecobici-demand-azure"
summary:
  es: "Con 72.5 millones de viajes de ECOBICI y su feed en vivo, proyecta qué estaciones se quedarán sin bicis en 3 h y arma una lista de rebalanceo cada 15 min. Corre en Azure y se evalúa contra lo que después mostró el feed."
  en: "Uses 72.5 million ECOBICI trips and its live feed to project which stations will run out of bikes within 3 hours, and builds a rebalancing list every 15 min. Runs on Azure, checked against what the feed later showed."
tools: ["Python", "Spark", "Azure Databricks", "Azure Functions", "Power BI", "Terraform", "ADLS Gen2", "Delta Lake", "pandas", "statsmodels", "Docker", "pytest", "GitHub Actions"]
repo_url: "https://github.com/eddieisoffline/ecobici-demand-azure"
cover_image: "https://raw.githubusercontent.com/eddieisoffline/ecobici-demand-azure/main/docs/img/powerbi-mapa-riesgo.png"
featured: true
date: "2026-12-18"
---

:::es
## Problema

ECOBICI, el sistema de bicicletas públicas de la Ciudad de México, tiene 677 estaciones y 18,199 anclajes. Una estación vacía deja a la gente sin bici; una llena no deja devolverla. Para rebalancear a tiempo hay que saber qué estaciones van a llegar a ese punto en las próximas horas, además de cuáles ya llegaron.

El proyecto junta dos fuentes públicas: los viajes históricos, que ECOBICI publica como un CSV por mes, y el estado de cada estación en vivo, que sale de su feed GBFS. Con eso pronostica la demanda por estación y hora, la convierte en riesgo de desabasto a 1, 2 y 3 horas, y arma una lista de qué bicis mover y a dónde. Cada resultado se compara con una línea base simple.

## Estado

Esta página solo describe lo que ya se ejecutó con datos reales. Las cifras tienen corte al 2026-12-14.

| Etapa | Estado |
|-------|--------|
| Recolector del feed en vivo | En Azure desde el 2026-11-04; cada 15 min desde el 2026-12-05 |
| Viajes históricos | 53 meses cargados, de 2022-07 a 2026-11 |
| Capas silver y gold con contratos de datos | Hecho |
| Pronóstico con backtesting contra línea base | Hecho |
| Riesgo de desabasto y lista de rebalanceo | Hecho; lista en vivo cada 15 min desde el 2026-11-19 |
| Job semanal en Databricks | Activo; cuatro corridas programadas, todas terminadas sin error |
| Infraestructura en Terraform y despliegue con OIDC | Hecho |
| Reporte en Power BI | Hecho; cinco páginas en Power BI Desktop |
| Costo de un mes completo de operación | En medición; cierra el 2027-01-03 |

## Arquitectura

```text
Azure Functions
  Página de datos abiertos ─► descarga semanal de viajes ─┐
  Feed GBFS ─► una foto cada 15 min ──────────────────────┴─► bronze (ADLS Gen2)

Databricks serverless, lunes 07:00
  bronze ─► silver + contratos ─► gold ─► pronóstico ─► riesgo ─► exportación ─► Power BI

Azure Functions, cada 15 min
  última foto + tasas y umbrales del job ─► lista de rebalanceo en vivo
```

Bronze guarda lo que llegó sin tocarlo: cada CSV con un manifiesto (sha256, filas y columnas) y cada foto del feed comprimida. Silver y gold son tablas Delta. El job semanal pronostica y calibra; la lista en vivo la calcula la Function con la última foto, sin encender Databricks.

## Dashboard

Cinco páginas en Power BI Desktop: demanda, mapa de riesgo, lista de rebalanceo, desempeño y calidad del feed. El reporte con datos no se publica; el repositorio trae la plantilla y las [capturas de todas las páginas](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/powerbi.md#capturas). Estas son de la exportación del 2026-12-07.

![Página "Mapa de riesgo": estaciones que se vacían en 3 h en rojo y que se llenan en morado](https://raw.githubusercontent.com/eddieisoffline/ecobici-demand-azure/main/docs/img/powerbi-mapa-riesgo.png)

![Página "Lista de rebalanceo": 642 bicis por mover en 250 movimientos](https://raw.githubusercontent.com/eddieisoffline/ecobici-demand-azure/main/docs/img/powerbi-rebalanceo.png)

![Página "Demanda": retiros por día, por año y por hora de la semana](https://raw.githubusercontent.com/eddieisoffline/ecobici-demand-azure/main/docs/img/powerbi-demanda.png)

## Lo que ya funciona

- **Recolector del feed:** cada corrida baja el estado de las 677 estaciones y lo guarda sin cambiar un byte. Antes revisa que las bicis y los anclajes de cada estación, disponibles y deshabilitados, sumen su capacidad. Si no cuadra, la foto se guarda aparte como rechazada y se puede recuperar después.
- **Catálogo de viajes:** las URL de los archivos no siguen ningún patrón, así que la página de datos abiertos se lee como catálogo. El texto del enlace dice el mes, el nombre del archivo lo confirma y al final decide el contenido: si menos de 99 % de las llegadas son del mes declarado, el archivo se rechaza. Se consultan las versiones en español y en inglés de la página, porque no siempre coinciden.
- **Silver:** 72,543,553 viajes y 7,296,930 registros de estado de estaciones. La hora UTC se calcula con `America/Mexico_City`, porque la Ciudad de México dejó el horario de verano el 2022-10-30 y un desfase fijo estaría mal en los meses anteriores. El género, la edad y el ID de bici no pasan de bronze.
- **Contratos de datos:** cada mes de viajes y cada foto pasan por reglas antes de entrar a silver. Un error detiene ese lote y un aviso solo se registra. Los problemas conocidos de la fuente bajan a aviso únicamente en su alcance: el mismo problema en otro mes sí detiene la carga.
- **Gold:** la demanda por estación y hora local, con ceros en las horas sin viajes: 23.5 millones de filas. Cada día dice si sus datos están completos: 1,596 lo están, 3 son parciales y 15 no tienen dato. Gold suma lo mismo que silver en los 265 chequeos mensuales; si uno falla, las tablas vuelven a su versión anterior.
- **Pronóstico con backtesting:** retiros y llegadas por estación, por día y por hora, en 8 semanas de prueba. Cada semana se pronostica con las 26 anteriores, sin ver nada de lo que sigue, y una prueba lo revisa.
- **Riesgo de desabasto:** a las bicis de cada foto se les restan los retiros pronosticados y se les suman las llegadas, de 15 en 15 minutos hasta 3 horas. El resultado se compara con lo que mostraron las fotos siguientes.
- **Lista de rebalanceo:** de qué estación sacar bicis, a cuál llevarlas y cuántas, de la donadora más cercana a la más lejana y a 3 km como máximo. La del 2026-12-14 a las 07:00 propone 192 movimientos con 491 bicis. Son parejas de estaciones: no considera rutas ni camiones.
- **Operación semanal:** la corrida del 2026-12-14, sin viajes nuevos, tardó 17 min 57 s. La del 2026-12-07, que cargó noviembre y volvió a entrenar, tardó 37 min 20 s.
- **Pruebas sin red:** en cada push, GitHub Actions corre las pruebas de Python y las de Spark con Delta, estas últimas en el mismo contenedor que se usa en local. La suite completa da 443 pruebas aprobadas y 4 omitidas (2026-12-15).

## Hallazgos sobre la fuente

Medidos con los archivos completos y con el feed real.

- **Unir por el ID equivocado no da error: da otra estación.** El ID de los viajes corresponde al `short_name` del feed, y coinciden los 676 de septiembre de 2026. Por `station_id` coinciden 537 por casualidad numérica, y 535 de esos apuntan a otra estación. Un contrato impide esa unión.
- **La página en inglés enlaza un mes equivocado.** Su enlace de febrero de 2025 apunta al archivo de enero (comprobado otra vez el 2026-12-18). La página en español sí tiene el correcto, con 1,745,620 viajes.
- **Mayo de 2024 está cortado.** Solo trae llegadas del 1 al 15. El resto queda como "sin dato" y no como demanda cero.
- **En septiembre de 2022, 39 % de los viajes vienen sin hora del día.** Traen valores como `47:14.4`, minutos y segundos. Sirven para la demanda diaria, no para la horaria.
- **Las estaciones dobles aparecían partidas.** Hay 12 estaciones con ID compuesto, como `271-272`. De julio a septiembre de 2022 los viajes usan cada mitad por separado; silver las une (116,066 viajes).
- **Una estación sin comunicación se publica en ceros.** El feed la manda con cero bicis, cero anclajes y fecha de 1970, y marcada como activa. Tratada como vacía, inventaba desabasto; validada como las demás, tiraba la foto completa. Al corregirlo se recuperaron 451 de 563 fotos rechazadas.
- **El servicio cierra de 00:30 a 05:00.** Una estación vacía de madrugada no cuenta como desabasto.
- **ECOBICI cambió de sistema el 2022-06-19.** Los IDs del sistema anterior y del nuevo se repiten en 309 valores, y no está verificado que sean las mismas estaciones. El modelo solo usa datos desde 2022-07.

## Lo que dicen los datos

Demanda, con las 8 semanas del 2026-10-05 al 2026-11-29 salvo donde se indica:

- **El uso casi se duplicó en 2024 y luego se estabilizó.** Hubo 12.2 millones de retiros en 2023, 21.2 millones en 2024 (aunque faltan 16 días de mayo) y 20.1 millones en 2025.
- **Es un sistema de entre semana:** 55,287 retiros diarios de lunes a viernes y 35,342 en fin de semana, 36 % menos. La hora pico es el martes a las 17 h.
- **Por hora, la demanda es intermitente:** 24 % de las estaciones-hora de servicio no tiene ningún retiro. Por día casi no hay ceros (0.4 % en septiembre de 2026).
- **Hay más estaciones vacías a las 18 y 19 h.** A esa hora, 21 % de las que están en servicio no tiene bicis; a las 7 h es 12 % (fotos del 2026-10-15 al 2026-12-14).

Pronóstico de retiros (MASE mediana entre estaciones; menor es mejor):

| Grano | Modelo elegido | Ingenuo estacional | Estaciones donde gana el modelo |
|-------|----------------|--------------------|---------------------------------|
| Día | 0.929 (ETS) | 1.246 | 99.3 % |
| Hora | 0.887 (SBA) | 1.033 | 96.3 % |

Alarma de vaciado a 3 horas. Cada método elige su umbral en unos días y se mide en otros posteriores:

| Método | Precisión, noviembre | Vaciados detectados, noviembre | Precisión, diciembre | Vaciados detectados, diciembre |
|--------|----------------------|--------------------------------|----------------------|--------------------------------|
| Modelo elegido | 70.8 % | 40.3 % | 58.5 % | 46.1 % |
| Ingenuo estacional | 71.0 % | 19.2 % | 56.9 % | 34.2 % |
| Solo las bicis de la foto | 70.6 % | 29.7 % | 63.0 % | 26.8 % |

- **El pronóstico aporta sobre la foto sola.** En noviembre (del 18 al 30), con la misma precisión, el modelo elegido detecta el 40 % de los vaciados, la foto sola el 30 % y el ingenuo el 19 %.
- **En diciembre (del 6 al 13) la alarma acierta menos.** Los tres métodos quedan debajo de la meta de 70 % de precisión. En esos días se vació el 20.7 % de los casos, contra 36.1 % en noviembre; la causa no está verificada.
- **El modelo no gana en todo.** Para anticipar un llenado a 3 horas, el ingenuo tiene mejor precisión promedio (0.471 contra 0.453).

## Costo medido

Consumo antes del crédito, según Azure Cost Management:

| Concepto | USD |
|----------|-----|
| Arranque, del 2026-11-03 al 2026-12-03: carga histórica, pruebas y fotos cada 5 min | 12.31 |
| Día con corrida semanal, sin viajes nuevos (2026-12-14) | 0.86 |
| Día con corrida que carga el mes y reentrena (2026-12-07) | 1.40 |
| Día sin corrida | 0.04 |

La meta es no pasar de 5 USD al mes. El primer mes completo todavía se está midiendo.

## Decisiones de diseño

- **El grano decide el modelo.** Por día compite ETS; por hora, métodos para demanda intermitente (Croston, SBA y TSB). Se elige por clase de demanda, con MASE. MAPE no sirve con tantos ceros.
- **La alarma se calibra en unos días y se mide en otros.** El umbral tiene que acertar al menos 7 de cada 10 veces en calibración, para no avisar de más. Las dos líneas base siguen la misma regla.
- **Cada día se evalúa con el pronóstico que estaba en uso.** El job guarda cada pronóstico publicado, para no medir el pasado con un modelo entrenado después.
- **Se quitó ARIMA.** Era casi el 80 % del tiempo de los modelos y su error difería del de ETS en 0.006 de MASE o menos. Sin él, el costo de cada entrenamiento bajó de 0.96 a 0.41 USD.
- **El job se salta lo que no cambió.** Sin viajes nuevos, gold no se reconstruye y el pronóstico reutiliza su entrenamiento.
- **Databricks serverless.** Un workspace clásico con red administrada y sin IP públicas crea un NAT gateway que se cobra por hora, aunque no haya nada corriendo. El job usa el modo `STANDARD`, con un tope de 2 horas y una corrida a la vez.
- **Sin SQL warehouse:** Power BI lee archivos Parquet de ADLS, para no pagar un motor de consultas.
- **Sin credenciales en el repositorio:** el feed no pide llave, y Azure usa identidad administrada y OIDC desde GitHub Actions.

## Stack

Python (pandas, statsmodels), Spark y Delta Lake, Azure Functions, ADLS Gen2, Azure Databricks serverless con Unity Catalog, Power BI Desktop, Terraform, Docker, pytest, ruff, GitHub Actions.

## Datos

Fuente: ECOBICI, Secretaría de Movilidad, Gobierno de la Ciudad de México. Viajes históricos en su [página de datos abiertos](https://ecobici.cdmx.gob.mx/datos-abiertos/) y estado de las estaciones en su [feed GBFS](https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json). Este proyecto es independiente: ni ECOBICI ni el Gobierno de la Ciudad de México lo respaldan o lo revisan.

Ni la página ni el feed indican una licencia. El [contrato público del servicio](https://www.semovi.cdmx.gob.mx/storage/app/media/DCVLPP/CT-049-2026%20Testado_compressed-1.pdf) (CT-049-2026) define los datos abiertos como los que "pueden ser usados, reutilizados y redistribuidos por cualquier interesado" (pág. 44); no menciona el feed por su nombre. La atribución sigue la [Licencia de Gobierno Abierto de la Ciudad de México](https://www.cdmx.gob.mx/lgacdmx). Solo se publican código, agregados, métricas y capturas: ni archivos originales ni filas por viaje.

Documentación técnica: [README del repositorio](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/README.md), [ingesta de viajes](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/ingesta_viajes.md), [recolector del feed](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/recolector_gbfs.md), [contratos de datos](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/contratos.md), [errores conocidos de las fuentes](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/errores_conocidos.md), [capa silver](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/silver.md), [capa gold](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/gold.md), [pronóstico](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/pronostico.md), [riesgo de desabasto](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/riesgo.md), [infraestructura](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/infra.md) y [costos](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/costos.md).
:::

:::en
## Problem

ECOBICI, Mexico City's public bike system, has 677 stations and 18,199 docks. An empty station leaves people without a bike; a full one leaves them nowhere to return it. Rebalancing in time means knowing which stations will reach that point in the next few hours, as well as which ones already have.

The project combines two public sources: historical trips, which ECOBICI publishes as one CSV per month, and the live status of every station, which comes from its GBFS feed. It uses them to forecast demand by station and hour, turn that into shortage risk 1, 2, and 3 hours ahead, and build a list of which bikes to move and where. Every result is compared with a simple baseline.

## Status

This page only describes what has actually run on real data. Figures are as of 2026-12-14.

| Stage | Status |
|-------|--------|
| Live feed collector | On Azure since 2026-11-04; every 15 min since 2026-12-05 |
| Historical trips | 53 months loaded, from 2022-07 to 2026-11 |
| Silver and gold layers with data contracts | Done |
| Forecast backtested against a baseline | Done |
| Shortage risk and rebalancing list | Done; live list every 15 min since 2026-11-19 |
| Weekly Databricks job | Active; four scheduled runs, all finished without errors |
| Terraform infrastructure and OIDC deployment | Done |
| Power BI report | Done; five pages in Power BI Desktop |
| Cost of a full month of operation | Being measured; closes on 2027-01-03 |

## Architecture

```text
Azure Functions
  Open data page ─► weekly trip download ─┐
  GBFS feed ─► a snapshot every 15 min ───┴─► bronze (ADLS Gen2)

Serverless Databricks, Mondays 07:00
  bronze ─► silver + contracts ─► gold ─► forecast ─► risk ─► export ─► Power BI

Azure Functions, every 15 min
  latest snapshot + rates and thresholds from the job ─► live rebalancing list
```

Bronze stores what arrived, untouched: each CSV with a manifest (sha256, rows, and columns) and each feed snapshot compressed. Silver and gold are Delta tables. The weekly job forecasts and calibrates; the Function computes the live list from the latest snapshot, without starting Databricks.

## Dashboard

Five pages in Power BI Desktop: demand, risk map, rebalancing list, performance, and feed quality. The report with data is not published; the repository includes the template and [screenshots of every page (in Spanish)](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/powerbi.md#capturas). These come from the 2026-12-07 export.

!["Risk map" page: stations that will run empty within 3 hours in red and those that will fill up in purple](https://raw.githubusercontent.com/eddieisoffline/ecobici-demand-azure/main/docs/img/powerbi-mapa-riesgo.png)

!["Rebalancing list" page: 642 bikes to move in 250 moves](https://raw.githubusercontent.com/eddieisoffline/ecobici-demand-azure/main/docs/img/powerbi-rebalanceo.png)

!["Demand" page: pickups by day, by year, and by hour of the week](https://raw.githubusercontent.com/eddieisoffline/ecobici-demand-azure/main/docs/img/powerbi-demanda.png)

## What works today

- **Feed collector:** each run downloads the status of all 677 stations and stores it without changing a byte. First it checks that each station's bikes and docks, available and disabled, add up to its capacity. If they don't, the snapshot is stored separately as rejected and can be recovered later.
- **Trip catalog:** the file URLs follow no pattern, so the open data page is read as a catalog. The link text says the month, the file name confirms it, and the content has the final say: if fewer than 99% of arrivals fall in the declared month, the file is rejected. Both the Spanish and English versions of the page are checked, because they don't always match.
- **Silver:** 72,543,553 trips and 7,296,930 station status records. UTC times are computed with `America/Mexico_City`, because Mexico City dropped daylight saving time on 2022-10-30 and a fixed offset would be wrong for earlier months. Gender, age, and bike ID never leave bronze.
- **Data contracts:** every month of trips and every snapshot goes through rules before entering silver. An error stops that batch; a warning is only recorded. Known source issues are downgraded to warnings only within their scope: the same problem in another month still stops the load.
- **Gold:** demand by station and local hour, with zeros for hours without trips: 23.5 million rows. Each day records whether its data is complete: 1,596 are, 3 are partial, and 15 have no data. Gold adds up to the same totals as silver in all 265 monthly checks; if one fails, the tables roll back to their previous version.
- **Forecast with backtesting:** pickups and arrivals by station, by day and by hour, over 8 test weeks. Each week is forecast from the 26 before it, without seeing anything that comes after, and a test checks that.
- **Shortage risk:** starting from the bikes in each snapshot, forecast pickups are subtracted and forecast arrivals added, in 15-minute steps up to 3 hours. The result is compared with what the following snapshots showed.
- **Rebalancing list:** which station to take bikes from, where to bring them, and how many, from the nearest donor outward and within 3 km. The 2026-12-14 list at 07:00 proposes 192 moves with 491 bikes. These are station pairs: routes and trucks are not considered.
- **Weekly operation:** the 2026-12-14 run, with no new trips, took 17 min 57 s. The 2026-12-07 run, which loaded November and retrained, took 37 min 20 s.
- **Offline tests:** on every push, GitHub Actions runs the Python tests and the Spark and Delta tests, the latter in the same container used locally. The full suite gives 443 passed and 4 skipped (2026-12-15).

## Findings about the source

Measured on the complete files and the real feed.

- **Joining on the wrong ID doesn't raise an error: it returns another station.** The station ID in the trips matches the feed's `short_name`, and all 676 from September 2026 match. On `station_id`, 537 match by numeric coincidence, and 535 of those point to a different station. A contract blocks that join.
- **The English page links the wrong month.** Its February 2025 link points to the January file (checked again on 2026-12-18). The Spanish page has the right one, with 1,745,620 trips.
- **May 2024 is cut short.** It only has arrivals from the 1st to the 15th. The rest is treated as "no data," not as zero demand.
- **In September 2022, 39% of trips have no time of day.** They carry values like `47:14.4`, minutes and seconds. They work for daily demand, not hourly.
- **Double stations showed up split in two.** There are 12 stations with a compound ID, such as `271-272`. From July to September 2022, trips use each half separately; silver merges them (116,066 trips).
- **A station that loses communication is published as zeros.** The feed sends it with zero bikes, zero docks, and a 1970 date, still marked as active. Treated as empty, it invented shortages; validated like the rest, it threw away the whole snapshot. Fixing it recovered 451 of 563 rejected snapshots.
- **The service closes from 00:30 to 05:00.** An empty station overnight does not count as a shortage.
- **ECOBICI switched systems on 2022-06-19.** IDs from the old and new systems overlap in 309 values, and it has not been verified that they are the same stations. The model only uses data from 2022-07 onward.

## What the data says

Demand, over the 8 weeks from 2026-10-05 to 2026-11-29 unless noted:

- **Usage nearly doubled in 2024 and then leveled off.** There were 12.2 million pickups in 2023, 21.2 million in 2024 (even with 16 days of May missing), and 20.1 million in 2025.
- **It is a weekday system:** 55,287 pickups a day from Monday to Friday and 35,342 on weekends, 36% fewer. The peak hour is Tuesday at 17:00.
- **By hour, demand is intermittent:** 24% of service station-hours have no pickups at all. By day there are almost no zeros (0.4% in September 2026).
- **More stations are empty at 18:00 and 19:00.** At that time, 21% of those in service have no bikes; at 07:00 it is 12% (snapshots from 2026-10-15 to 2026-12-14).

Pickup forecast (median MASE across stations; lower is better):

| Grain | Selected model | Seasonal naive | Stations where the model wins |
|-------|----------------|----------------|-------------------------------|
| Day | 0.929 (ETS) | 1.246 | 99.3% |
| Hour | 0.887 (SBA) | 1.033 | 96.3% |

Stockout alarm 3 hours ahead. Each method picks its threshold on some days and is measured on later ones:

| Method | Precision, November | Stockouts caught, November | Precision, December | Stockouts caught, December |
|--------|---------------------|----------------------------|---------------------|----------------------------|
| Selected model | 70.8% | 40.3% | 58.5% | 46.1% |
| Seasonal naive | 71.0% | 19.2% | 56.9% | 34.2% |
| Bikes in the snapshot only | 70.6% | 29.7% | 63.0% | 26.8% |

- **The forecast adds to the snapshot alone.** In November (18 to 30), at the same precision, the selected model catches 40% of stockouts, the snapshot alone 30%, and the naive baseline 19%.
- **In December (6 to 13) the alarm is right less often.** All three methods fall below the 70% precision target. On those days 20.7% of cases ended in a stockout, versus 36.1% in November; the cause has not been verified.
- **The model doesn't win everywhere.** To anticipate a full station 3 hours ahead, the naive baseline has better average precision (0.471 versus 0.453).

## Measured cost

Consumption before credits, from Azure Cost Management:

| Item | USD |
|------|-----|
| Startup, 2026-11-03 to 2026-12-03: historical load, tests, and snapshots every 5 min | 12.31 |
| Day with a weekly run, no new trips (2026-12-14) | 0.86 |
| Day with a run that loads the month and retrains (2026-12-07) | 1.40 |
| Day without a run | 0.04 |

The goal is to stay within 5 USD a month. The first full month is still being measured.

## Design decisions

- **The grain decides the model.** By day, ETS competes; by hour, methods for intermittent demand (Croston, SBA, and TSB). The choice is made per demand class, using MASE. MAPE doesn't work with this many zeros.
- **The alarm is calibrated on some days and measured on others.** The threshold has to be right at least 7 times out of 10 in calibration, to avoid too many alerts. Both baselines follow the same rule.
- **Each day is evaluated with the forecast that was in use.** The job stores every published forecast, so the past is not measured with a model trained later.
- **ARIMA was removed.** It took almost 80% of model time, and its error differed from that of ETS by 0.006 MASE or less. Without it, the cost of each training run fell from 0.96 to 0.41 USD.
- **The job skips what did not change.** Without new trips, gold is not rebuilt and the forecast reuses its training.
- **Serverless Databricks.** A classic workspace with a managed network and no public IPs creates a NAT gateway billed by the hour, even with nothing running. The job uses `STANDARD` mode, with a 2-hour cap and one run at a time.
- **No SQL warehouse:** Power BI reads Parquet files from ADLS, to avoid paying for a query engine.
- **No credentials in the repository:** the feed needs no key, and Azure uses managed identity and OIDC from GitHub Actions.

## Stack

Python (pandas, statsmodels), Spark and Delta Lake, Azure Functions, ADLS Gen2, serverless Azure Databricks with Unity Catalog, Power BI Desktop, Terraform, Docker, pytest, ruff, GitHub Actions.

## Data

Source: ECOBICI, Secretaría de Movilidad (Mexico City's Ministry of Mobility), Government of Mexico City. Historical trips on its [open data page](https://ecobici.cdmx.gob.mx/en/open-data/) and station status in its [GBFS feed](https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json). This is an independent project: neither ECOBICI nor the Government of Mexico City endorses or reviews it.

Neither the page nor the feed states a license. The [public service contract (in Spanish)](https://www.semovi.cdmx.gob.mx/storage/app/media/DCVLPP/CT-049-2026%20Testado_compressed-1.pdf) (CT-049-2026) defines open data as data that can be used, reused, and redistributed by anyone interested (p. 44); it does not mention the feed by name. Attribution follows the [Mexico City Open Government License (in Spanish)](https://www.cdmx.gob.mx/lgacdmx). Only code, aggregates, metrics, and screenshots are published: no original files and no trip-level rows.

Technical documentation (in Spanish): [repository README](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/README.md), [trip ingestion](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/ingesta_viajes.md), [feed collector](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/recolector_gbfs.md), [data contracts](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/contratos.md), [known source issues](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/errores_conocidos.md), [silver layer](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/silver.md), [gold layer](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/gold.md), [forecast](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/pronostico.md), [shortage risk](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/riesgo.md), [infrastructure](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/infra.md), and [costs](https://github.com/eddieisoffline/ecobici-demand-azure/blob/main/docs/costos.md).
:::
