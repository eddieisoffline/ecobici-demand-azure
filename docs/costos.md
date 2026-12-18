# Costos

Esta página reúne **mediciones de consumo y estimaciones de operación**, identificadas por separado. La infraestructura está desplegada en Canada Central. Cost Management funciona en esta suscripción. El consumo se consulta con la API de consultas de Cost Management desde el 2026-12-02, y antes con la API de uso. El README y el caso de estudio publican solo cifras medidas.

**Precios:** los de la API pública de precios de Azure (`https://prices.azure.com/api/retail/prices`), en **USD** y en **Canada Central**, la región elegida ([infra.md](infra.md)), consultados el 2026-11-03. Pueden cambiar.

## Primera corrida ligera con fotos a 15 min (consulta del 2026-12-15)

Consulta del 3 de noviembre al 15 de diciembre (el 15, parcial). Son 789 filas por día UTC y medidor, guardadas en `dist/usage_2026-12-15.json`. Los días hasta el 7 de diciembre no cambian contra la consulta del 8.

| Día UTC | Corrida | Cómputo (DBU-hora) | Cómputo (USD) | Resto de los productos (USD) | Total del día (USD) |
| --- | --- | --- | --- | --- | --- |
| 2026-12-08 | — (recuperación de fotos rechazadas y despliegue de 0.1.10) | — | — | 0.076997 | 0.076997 |
| 2026-12-09 al 13 | — (fotos a 15 min) | — | — | 0.036064–0.040319 | 0.037956 en promedio |
| 2026-12-14 | `849166349368685` (programada; gold `skipped`, Forecast reutilizado) | **1.413218** | **0.664213** | 0.192107 | **0.856320** |

- **La corrida del 14 no cumple el umbral promedio:** 0.856320 USD, contra 0.783117 (+9.3 %). Cumple el de un mes de 4 lunes (0.864994) y no el de 5 (0.648745).
- **Contra la del 30** (la ligera anterior, con fotos a 5 min): −0.131023 USD de cómputo (−16.5 %) y −0.111665 el día completo (−11.5 %).
- **Contra el día B** (20 de noviembre, sin `export`): +0.200570 USD de cómputo (+43.3 %). Las dos se saltan gold, reutilizan Forecast y tienen el mismo Risk (237 s). La del 14 tiene `export` (44 s) y un silver más largo (549 contra 397 s).
- **Incluye algo que no se repite:** las 451 fotos recuperadas, de 1,062 que entraron. Su costo no se separa.
- **Sin corrida, el día cuesta 0.038095 USD** (promedio del 6 y del 9 al 13, seis días completos a 15 min). Confirma el 0.038786 que se había supuesto con un solo día.

### El costo de la corrida crece con el histórico

Hasta 0.1.12, silver lee en cada corrida todas las fotos de bronze, no solo las nuevas. El medidor `Hot Iterative Read Operations` de ADLS (listado de archivos) sube en cada día con corrida:

| Día UTC | Filas en `station_status` | Listado de ADLS (USD) |
| --- | --- | --- |
| 2026-11-18 | 3,284,127 | 0.077384 |
| 2026-11-20 | 3,673,402 | 0.084592 |
| 2026-11-30 | 5,545,307 | 0.115136 |
| 2026-12-07 | 6,579,089 | 0.131746 |
| 2026-12-14 | 7,296,930 | 0.142836 |

- **La relación es lineal** (R² de 0.9998 con las siete corridas del 18 de noviembre al 14 de diciembre). No depende de cuántas fotos entraron esa semana: el 14 entraron 718,221 filas y el 30, 1,347,230, y el listado del 14 costó más.
- **Por cada semana de fotos a 15 min** (672), cada corrida siguiente cuesta 0.0074 USD más solo en listado (estimación). En un año serían 0.38 USD más por corrida.
- **El cómputo de silver también relee todo:** el `MERGE` del 14 recibió 7,296,930 filas para insertar 718,221. Cuánto del cómputo viene de ahí no está medido, porque la API no separa tareas.
- **Consecuencia:** que el 14 cumpla el umbral de 4 lunes no es estable. El margen es de 0.0087 USD, poco más de una semana de listado.
- **Decidido el 2026-12-15:** desde 0.1.13, silver lee solo las fotos nuevas de bronze y deja la lectura completa para `--full` ([silver.md](silver.md)). Ahorro esperado: unos 0.11 USD por corrida en listado (estimación), más el cómputo, que no está medido. La corrida del 21 todavía lee todo, porque crea el estado; se mide con la del 28.

### Mes normal y saldo

- **Del 4 al 14 de diciembre:** 2.658968 USD, con la corrida de reentrenamiento (1.396583) y la ligera del 14.
- **Proyección del primer mes normal** (del 4 de diciembre al 3 de enero; estimación): **5.06 USD** si las corridas del 21 y del 28 cuestan como la del 14. Para quedar en 5 USD, cada una tendría que costar 0.827664 o menos. El exceso sale del margen del año.
- **Umbrales con el día sin corrida actualizado** (0.038095):

| Mes | Umbral del día con corrida ligera (USD) | Total si cuesta como la del 14 (0.856320) |
| --- | --- | --- |
| Promedio (4.33 corridas), 30 días | **0.788447** | 5.226019 |
| 4 lunes, 30 días | **0.870985** | 4.956004 |
| 5 lunes, 31 días | **0.653239** | 5.812324 |

- **Consumo total:** 14.988151 USD. Saldo estimado de **85.02 USD**; la resta da 85.011849, una diferencia menor de un centavo.
- **El saldo contable bajó de 100.00 a 87.85 USD.** La baja de 12.15 es el consumo de noviembre (12.149549): confirma que los cargos se descuentan del crédito al cerrar el periodo. El vencimiento sigue siendo el 2027-11-03.

## Corrida con el CSV de noviembre y arranque cerrado (consulta del 2026-12-08)

Consulta del 3 de noviembre al 8 de diciembre (el 8, parcial) con la API de consultas de Cost Management. Son 672 filas por día UTC y medidor, guardadas en `dist/usage_2026-12-08.json`. Noviembre da lo mismo que en la consulta del 2 (12.149549 USD). El 1 y el 2 de diciembre cambian (0.045519 y 0.056014, contra 0.045227 y 0.034585 de la API de uso, con el 2 parcial).

| Día UTC | Corrida | Cómputo (DBU-hora) | Cómputo (USD) | Resto de los productos (USD) | Total del día (USD) |
| --- | --- | --- | --- | --- | --- |
| 2026-12-01 al 04 | — (fotos a 5 min) | — | — | 0.045519–0.058756 | 0.054561 en promedio |
| 2026-12-05 | — (a 15 min desde las 04 UTC) | — | — | 0.042544 | 0.042544 |
| 2026-12-06 | — (primer día completo a 15 min) | — | — | 0.038786 | 0.038786 |
| 2026-12-07 | `351462535172268` (programada; CSV de noviembre, gold `built`, Forecast `trained`) | **2.564399** | **1.205268** | 0.191315 | **1.396583** |

- **La corrida del 7 es la más cara de las programadas:** 0.410032 USD más de cómputo que la del 30 (+51.6 %) y 0.336617 más que la del 23 (+38.8 %).
  - Es la semana que llega el CSV del mes: silver lo carga, gold se reconstruye (263 s de ejecución, contra 24 s cuando se salta) y Forecast reentrena (766 s, contra 188 s cuando reutiliza).
  - Duró 2,240.4 s, contra 1,604.7 s el 30.
  - Silver procesó 1,033,782 fotos, casi todas a 5 min (del 30 de noviembre al 5 de diciembre). A 15 min, esta semana costaría menos.
  - Pasa una vez al mes, cuando se publica el CSV.
- **Sin corrida, el día bajó con las fotos a 15 min:** 0.038786 USD el 6, contra 0.054561 en promedio del 1 al 4 (−28.9 %). La baja viene de ADLS: `Hot Iterative Read Operations` pasó de 0.016 a 0.006 USD y `Hot Write Operations` de 0.012 a 0.006. Por ahora es un solo día.
- **Precio:** 0.47 USD por DBU-hora, como en todas las consultas.

**Arranque cerrado y saldo:**
- **El arranque (del 3 de noviembre al 3 de diciembre) costó 12.309838 USD** de los 25 previstos. Quedan **12.690162 USD** sin usar, que pasan al margen del año.
- **El primer mes normal** (del 4 de diciembre al 3 de enero) lleva **1.555337 USD** al 8 de diciembre (con el 8 parcial), y ya incluye la corrida con reentrenamiento del mes.
- **Consumo total:** 13.865175 USD. **Saldo estimado de 86.13 USD,** igual a la resta (86.134825). El contable y el lote siguen en 100.00, con vencimiento el 2027-11-03.

### Umbral de la corrida ligera (estimación)

Supuestos: una corrida como la del 7 al mes (1.396583 USD el día) y los días sin corrida como el 6 (0.038786). Así queda el costo que puede tener el día de cada corrida ligera para no pasar de 5 USD al mes:

| Mes | Corridas ligeras | Umbral del día con corrida ligera (USD) | Total si cuesta como la del 30 (0.967985) |
| --- | --- | --- | --- |
| Promedio (4.33 corridas), 30 días | 3.33 | **0.783117** | 5.615610 |
| 4 lunes, 30 días | 3 | **0.864994** | 5.308974 |
| 5 lunes, 31 días | 4 | **0.648745** | 6.276959 |

- **Con la corrida del 30, ningún mes queda en 5 USD.** Esa corrida procesó una semana de fotos a 5 min.
- **La corrida del 2026-12-14 es la primera ligera con una semana completa a 15 min,** y ahí se midió: 0.856320 USD (sección anterior). También es la primera con la ventana de evaluación de Risk de 28 días (0.1.9).
- **Este umbral reemplaza al de la consulta del 2** (0.744575 USD). Aquel sumaba +0.405008 USD de reentrenamiento a una semana ligera. Ahora la semana con reentrenamiento está medida, y los días sin corrida, a 15 min.

## Corrida con `export` y cierre del arranque (consulta del 2026-12-02)

**Cambio de fuente.** La API de uso (`usageDetails`) no sirve para periodos pasados. Su `$filter` no admite `properties/usageStart` ni `usageEnd` (learn.microsoft.com), y el 2026-12-02, con un periodo de noviembre, devolvió solo el 1 y el 2 de diciembre. Mientras todo el consumo estuvo en noviembre no se notó.
- **Ahora:** `tools/azure_usage.py` usa la API de consultas de Cost Management (`Microsoft.CostManagement/query`, `2023-11-01`). Trae el costo real (`ActualCost`) y la cantidad por día UTC y medidor, en el periodo que se pida (`--from` y `--to`, los dos incluidos). Microsoft además recomienda no depender de la API de uso.
- **Coincide con lo anterior:** los días 4, 5, 9, 11, 17, 19 y 20 son iguales a seis decimales. La mayor diferencia es de 0.000254 USD (día 23: 1.014679 contra 1.014425).
- **Respuestas guardadas:** `dist/cm_2026-11.json`, con 522 filas de noviembre por día y medidor. El 1 y 2 de diciembre salieron de la API de uso, en `dist/usage_2026-12-02.json`.

| Día UTC | Corrida | Cómputo (DBU-hora) | Cómputo (USD) | Resto de los productos (USD) | Total del día (USD) |
| --- | --- | --- | --- | --- | --- |
| 2026-11-24 al 29 | — | — | — | 0.051504–0.054849 | 0.053408 en promedio |
| 2026-11-30 | `987639220708536` (programada; gold `skipped`, Forecast reutilizado, primera con `export`) | **1.691991** | **0.795236** | 0.172748 | **0.967984** |
| 2026-12-01 | — | — | — | 0.045227 | 0.045227 |

- **La corrida del 30 costó 0.331593 USD más de cómputo que la del día B (+71.5 %),** y duró 722.8 s más (1,604.7 contra 882.0 s, +82 %). Las dos se saltan gold y reutilizan Forecast. La del 30 además:
  - procesó en silver una semana de fotos a 5 min: 1,347,230 filas nuevas contra 183,467 (466 contra 397 s);
  - tuvo un Risk más largo (486 contra 237 s);
  - tuvo unos 170 s de Forecast fuera de su código (188 s de ejecución y 20 internos, contra 22 s el día B);
  - corrió la tarea `export` (231 s de ejecución y 49 internos).
- **El costo de `export` no se separa:** la API no trae la corrida ni la tarea. Repartido por tiempo de ejecución serían unos 0.13 USD (estimación, no medición).
- **Contra el reentrenamiento del 23:** 0.073415 USD menos de cómputo (−8.5 %).
- **El día con corrida sube el resto a 0.17 USD,** casi todo por lecturas de ADLS (`Hot Iterative Read Operations`: 0.115 USD el 30, contra 0.012 el 29).
- **Días sin corrida (24 al 29):** 0.053408 USD en promedio, contra 0.052552 el 21 y 22.

**Arranque y saldo:**
- **Consumo:** noviembre suma **12.149550 USD**, y el 1 y 2 de diciembre, 0.079812 (el 2 parcial). En total, **12.229362 USD** desde el 3 de noviembre.
- **Saldo:** el estimado es **87.77 USD**, igual a la resta (87.770638). El contable y el lote siguen en 100.00.
- **Bolsa de arranque:** de los 25 USD quedan **12.770638 USD**, con solo el 3 de diciembre por delante. El arranque cierra en unos 12.3 USD, la mitad de lo previsto.

### Escenario mensual con la corrida del 30 (estimación)

Si cada semana ligera costara como la del 30 (0.967984 el día completo) y cada día sin corrida 0.053408:

| Mes | Sin reentrenar | Con un reentrenamiento (+0.405008) |
| --- | --- | --- |
| Promedio (4.33 corridas), 30 días | 5.562354 | 5.967362 |
| 4 lunes, 30 días | 5.260544 | 5.665552 |
| 5 lunes, 31 días | 6.228528 | 6.633536 |

- **Pasa de 5 USD.** El día B subestimaba la semana: procesó un día de fotos, no siete.
- **Lo que lo debería bajar, sin medir todavía:**
  - las fotos cada 15 min desde el 2026-12-04: un tercio de las filas para silver y Risk, y menos escrituras de la Function;
  - los ~170 s fuera del código.
- **El umbral:** con un reentrenamiento al mes, el día con corrida tiene que costar **0.744575 USD o menos** con la base diaria de hoy. Si la base baja a 0.04 USD, el umbral sube a 0.824063.
- **La medición limpia es la corrida del 2026-12-14,** la primera con una semana completa a 15 min. La del 7 todavía trae del 1 al 3 a 5 min.

## Primera corrida programada y escenario sin ARIMA (consulta del 2026-11-24)

Consulta **completa** en `dist/usage_2026-11-24.json`: **227 filas agrupadas**, del 2026-11-04 al 2026-11-24 UTC, con el día 24 parcial. Total de **10.897716 USD antes del crédito**, de los cuales **9.378705 USD** son de cómputo serverless. Los días 4 al 20 son iguales al corte anterior.

| Día UTC | Corrida | Cómputo (DBU-hora) | Cómputo (USD) | Resto de los productos (USD) | Total del día (USD) |
| --- | --- | --- | --- | --- | --- |
| 2026-11-21 | — | — | — | 0.052899 | 0.052899 |
| 2026-11-22 | — | — | — | 0.052205 | 0.052205 |
| 2026-11-23 | `905101712159588` (programada; Forecast reentrena sin ARIMA) | **1.848194** | **0.868651** | 0.145774 | **1.014425** |

- **El entrenamiento sin ARIMA cuesta unos 0.37–0.41 USD:**
  - El día 23 es una corrida ligera más un entrenamiento: 0.868651 − 0.463643 (día B) = **0.405008 USD**. Una parte es silver con más fotos (524,675 contra 183,467); con la cota de 0.086776 USD por 848,281 filas son a lo sumo 0.034904 USD.
  - Con ARIMA, el incremento medido era de **0.960885 USD**: ahorra unos **0.56 USD por entrenamiento**.
- **Los días sin corrida, ya con `risk_live` activo, cuestan 0.052552 USD en promedio** (21 y 22), contra 0.042642 antes. Son ~0.01 USD más al día; ADLS pasa de 0.020–0.023 a 0.025–0.026 USD. La Function y Log Analytics siguen en 0 USD.
- **Saldo:** estimado de **89.10 USD**, igual a la resta (100 − 10.897716 = 89.102284). El contable y el lote siguen en 100.00 USD, con vencimiento el 2027-11-03. A la bolsa de arranque le quedan **14.102284 USD**.

### Escenario mensual con 0.1.6 (estimación)

Separado de lo medido:
- **Semana ligera:** el día 20 completo (0.600312).
- **Semana con CSV:** el día 19 completo (gold reconstruido) más el entrenamiento sin ARIMA (0.405008), 1.277886 en total.
- **Días sin corrida:** 0.052552 cada uno.
- **Ajuste de una semana de fotos a 15 min:** +0.027771 por corrida, como cota superior.

| Mes | Como lo medido | Con semanas a 15 min |
| --- | --- | --- |
| 4 lunes (4 corridas, una con CSV), 30 días | 4.445174 | 4.556258 |
| Promedio (4.33 corridas), 30 días | 4.625935 | 4.746184 |
| 5 lunes (5 corridas, una con CSV), 31 días | 5.045486 | 5.184341 |

**Conclusión:**
- **Meses de 4 lunes y el promedio:** quedan debajo de 5 USD, en 4.45–4.75.
- **Meses de 5 lunes:** pasan por 0.05–0.18 USD. Entre diciembre de 2026 y octubre de 2027 son 3: marzo, mayo y agosto de 2027.
- **La medición real** viene en diciembre, el primer mes completo con el recolector a 15 min.

**Decisión del 2026-11-24:** aceptar y vigilar. Lo que pasen los meses de 5 lunes (~0.5 USD al año) sale de los 15 USD de margen anual. Se revisa con el costo real de diciembre y las alertas del presupuesto de Cost Management.

## Día B y escenario mensual con 0.1.5 (consulta del 2026-11-21)

Consulta **completa** en `dist/usage_2026-11-21.json`: **196 filas agrupadas**, del 2026-11-04 al 2026-11-21 UTC, con el día 21 parcial. Total de **9.768603 USD antes del crédito**, de los cuales **8.510054 USD** son de cómputo serverless. Los días 4 al 19 son iguales al corte anterior.

| Día UTC | Corrida | Gold / Forecast | Cómputo (DBU-hora) | Cómputo (USD) | Resto de los productos (USD) | Total del día (USD) |
| --- | --- | --- | --- | --- | --- | --- |
| 2026-11-18 | `808790569354204` (0.1.4) | reconstruido / reutilizado por contenido | 1.260751 | 0.592553 | 0.122461 | 0.715014 |
| 2026-11-19 | `1110891509493495` (día A) | reconstruido / `legacy_signature` | 1.583832 | 0.744401 | 0.128477 | 0.872878 |
| 2026-11-20 | `893409356741861` (día B) | `skipped` / `source_versions` | **0.986475** | **0.463643** | 0.136669 | **0.600312** |

- **La corrida ligera (día B) costó 0.463643 USD de cómputo:** 0.128910 menos que el día 18 (−21.8 %) y 0.280758 menos que el día A (−37.7 %). El arranque del entorno (195 s de preparación) y silver siguen siendo la mayor parte.
- **Los días con corrida cuestan más fuera del cómputo:**
  - ADLS sube a 0.098–0.107 USD los días 17 a 20, contra 0.020–0.030 los días sin corrida, por las operaciones de lectura y escritura del job.
  - Los días sin cómputo (6, 7, 8, 10, 14 y 16) promedian 0.042642 USD.
  - Todavía no hay un día completo sin corrida con `risk_live` activo, así que su efecto en ese promedio no está medido.
- **La Function, con tres temporizadores, sigue en 0 USD:** 3,767.4 unidades de Flex Consumption el día 20. Log Analytics también: 0.046098 el día 20.
- **Saldo por la resta:** 100 − 9.768603 = 90.231397 USD; a la bolsa de arranque le quedan 15.231397 USD. No se consultó `--credit` en este corte.

### Escenario mensual con la corrida ligera (estimación)

Separado de lo medido. Cada término sale de un día medido:
- **Semana ligera:** el día 20 completo, 0.600312 USD.
- **Semana con CSV:** el cómputo del día 19 más el incremento de un entrenamiento (0.960885 = 1.018566 − 0.057681, días 13 y 15) más el resto del día 19: 1.833763 USD.
- **Días sin corrida:** 0.042642 USD cada uno.
- **Efecto de las fotos de GBFS:** el día B traía 183,467 filas nuevas de GBFS; una semana tiene unas 454,944 a 15 min o 1,364,832 a 5 min. El ajuste usa como cota superior la diferencia del 17 contra el 18 (0.086776 USD por 848,281 filas). Esa diferencia también incluía el CSV de febrero, así que exagera el efecto.

| Escenario | Como el día B | Semanas a 15 min (desde el 2026-12-04) | Semanas a 5 min |
| --- | --- | --- | --- |
| 30 días, 4.33 corridas (una con CSV) | 4.927426 | 5.047675 | 5.450704 |
| 31 días, 5 corridas (una con CSV) | 5.343707 | 5.482563 | 5.947954 |

**Conclusión:** con 0.1.5, un mes de 30 días queda en el límite (4.93–5.05 USD), y uno con 5 corridas lo pasa (5.34–5.48 USD). La bajada viene de saltarse gold y la lectura de series. Lo que queda es casi todo fijo: el arranque, silver, Risk, las operaciones de ADLS de los días con corrida y el entrenamiento mensual (0.96 USD).

**Decisión del 2026-11-21:**
- **Quitar la pausa del job ya:** hasta el 2026-12-03 paga la bolsa de arranque.
- **Palanca:** quitar ARIMA del pronóstico diario (0.1.6). ARIMA fue el 79.7 % del tiempo de modelos del último entrenamiento.
  - Si el ahorro fuera proporcional al tiempo de modelos, el entrenamiento bajaría hasta unos 0.76 USD. Es una cota sin medir: el entrenamiento también arranca, lee y escribe.
  - Se mide con la primera corrida programada (2026-11-23), que reentrena.

## Día A con 0.1.5 (consulta del 2026-11-20)

Consulta **completa**, guardada con `--json` en `dist/usage_2026-11-20.json`: **183 filas agrupadas**, del 2026-11-04 al 2026-11-20 UTC, con el día 20 parcial y todavía sin cómputo. Total de **9.175782 USD antes del crédito**: **8.046411 USD** de cómputo serverless y **1.129371 USD** del resto de los productos. Los días 4 al 17 son iguales al corte anterior. El 18 subió 0.000158 USD, porque el almacenamiento de Databricks de ese día pasó de 0.002937 a 0.003095 USD; ahora suma **0.715014 USD**.

| Día UTC | Corrida | Cómputo serverless (DBU-hora) | Cómputo serverless (USD) | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- | --- | --- |
| 2026-11-18 | `808790569354204` (0.1.4) | 1.260751 | 0.592553 | 0.003095 | 0.715014 |
| 2026-11-19 | `1110891509493495` (0.1.5, día A) | 1.583832 | 0.744401 | 0.003462 | 0.872878 |
| 2026-11-20 (parcial) | `893409356741861` (día B), sin registrar aún | — | — | 0.000006 | 0.034761 |

- **El día A costó 0.151848 USD más que el día 18 (+25.6 %), 0.323081 DBU-hora más.**
  - Gold se reconstruyó por última vez sin estado: 309 s contra 109.
  - Risk tardó 443 s contra 235.
  - Forecast bajó de 197 a 33 s, pero no alcanzó a compensar.
  - Es el costo de una semana en que gold corre, pero sin reentrenar.
- **Fuera del cómputo, el día 19 sumó 0.128477 USD,** casi todo de almacenamiento (ADLS: 0.106337 USD).
- **Function (Flex Consumption):** 3,115 unidades el día 19 y 39,699 en noviembre hasta el corte, todas a 0 USD.
- **Log Analytics:** 0.035254 el día 19, a 0 USD.
- **Medidor `NAT Gateway`:** aparece desde el 2026-11-12, con cantidades de 0.000002 a 0.000022 y a lo sumo 0.000001 USD al día. El stack no crea ningún NAT gateway, y `az resource list --resource-type Microsoft.Network/natGateways` salió vacío el 2026-11-20: no hay ninguno en la suscripción. Su origen no está verificado.
- **Saldo:** estimado de **90.82 USD**, igual a la resta 100 − 9.175782 = 90.824218. El contable y el lote siguen en **100.00 USD**, con vencimiento el 2027-11-03. A la bolsa de arranque le quedan **15.824218 USD**.
- **Escenario mensual:** espera el costo del día 20 (la corrida ligera), que se registra el 21.

## Consumo y escenario mensual (consulta del 2026-11-19)

Consulta **completa**, guardada con `--json`: **169 filas agrupadas**, del 2026-11-04 al 2026-11-19 UTC, con el día 19 parcial. Total de **8.293477 USD antes del crédito**: **7.302010 USD** de cómputo serverless y **0.991467 USD** del resto de los productos. Los días 4 al 17 coinciden con la tabla del corte anterior; el día 4 vino completo (1.207417 USD), así que ya no hace falta la reconstrucción.

| Día UTC | Cómputo serverless (DBU-hora) | Cómputo serverless (USD) | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- | --- |
| 2026-11-17 | 1.445381 | 0.679329 | 0.003362 | 0.798223 |
| 2026-11-18 | 1.260751 | 0.592553 | 0.002937 | 0.714856 |
| 2026-11-19 (parcial) | — | — | 0.000006 | 0.025492 |

### Saldo

Saldo estimado de **91.71 USD**; contable y lote de **100.00 USD**, con vencimiento el **2027-11-03**. La resta 100 − 8.293477 da **91.706523 USD**, que redondea al estimado. **La diferencia de 0.015239 USD del corte del 18 venía de la reconstrucción parcial y queda resuelta.** La bolsa de arranque conserva **16.706523 USD**, unos 16.71 de los 25.

### Ciclo del día 18 contra la corrida del día 17

| | 2026-11-17 (`911577116136332`) | 2026-11-18 (`808790569354204`) |
| --- | --- | --- |
| Carga de viajes | febrero de 2025 (1,745,620 viajes) | ninguna: los 52 meses omitidos |
| Filas nuevas de `station_status` | 1,053,412 | 205,131 |
| Forecast | reutilizado | reutilizado |
| Duración total | 1,291.180 s | 1,250.324 s |
| Cómputo | 1.445381 DBU-hora, 0.679329 USD | 1.260751 DBU-hora, 0.592553 USD |
| Total de todos los productos del día | 0.798223 USD | 0.714856 USD |

Sin el CSV de febrero y con 848,281 filas de GBFS menos, el cómputo bajó **0.184630 DBU-hora y 0.086776 USD (12.8 %)**. **La mayor parte del costo de una corrida es fijo**: arranque del entorno, gold sobre toda la historia y risk.

**Una semana típica queda entre los dos días.** A 5 min, una semana trae unas 1.36 millones de filas de GBFS (677 estaciones × 2,016 fotos, estimación). Es más que el día 18 y un poco más que el 17, pero sin CSV histórico.

### Escenario mensual actualizado

Mismo método que el corte del 18: 4.33 corridas en 30 días, o 5 en 31 días; los demás días con el promedio de los seis días sin cómputo (0.042642167 USD); y, si hay entrenamiento, el incremento medido de Forecast de 0.960885 USD. Es una estimación, no una medición.

| Escenario | Con el día 18 | Con el día 17 |
| --- | --- | --- |
| 30 días, sin entrenamiento | 4.189951 | 4.550930 |
| 30 días, con un entrenamiento | 5.150836 | 5.511815 |
| 31 días y 5 corridas, sin entrenamiento | 4.682976 | 5.099811 |
| 31 días y 5 corridas, con un entrenamiento | 5.643861 | 6.060696 |

**Conclusión:** la operación semanal cabe en 5 USD solo en un mes sin reentrenar. Cada archivo mensual de viajes cambia la demanda y obliga a reentrenar Forecast una vez al mes, así que **un mes normal queda de 0.15 a 1.06 USD por encima del tope**. El horario sigue PAUSED.

**Palancas medidas o documentadas:**
- **El entrenamiento:** ARIMA fue el 79.2 % del tiempo de modelos en Azure, y ETS queda casi igual en MASE diaria de retiros (0.731 contra 0.727). Sin decidir.
- **La frecuencia del job.** Sin decidir.
- **El recolector a 15 min desde el 2026-12-04,** que reduce lo que no es cómputo. Pendiente.
- **Saltarse lo que no cambió** (decisión del 2026-11-19; preparado en 0.1.5, **sin medir**): gold solo corre si cambian los viajes o las estaciones ([gold.md](gold.md#cuándo-se-salta-015-preparado-el-2026-11-19)), Forecast reutiliza sin leer las series ([pronostico.md](pronostico.md#reutilización-sin-leer-las-series-015-preparada-el-2026-11-19)), y la lista de rebalanceo se calcula en la Function cada 15 min ([riesgo.md](riesgo.md#lista-en-vivo-015-preparada-el-2026-11-19)). En el día 18, gold tomó 109 s de ejecución y Forecast 197 s, de 1,250 s en total; el arranque (325 s) y silver siguen. Cuánto baja el costo se sabe al medir una corrida ligera en Azure.
- **Primera corrida con 0.1.5:** gold se reconstruye una vez (no tiene estado). Forecast acepta el estado de 0.1.4 sin reentrenar, porque el ajuste de modelos no cambió; sin eso, el cambio de wheel costaría un entrenamiento (1.018566 USD medido el 13 UTC).

## Consumo y escenario mensual (consulta del 2026-11-18)

El adjunto empieza a mitad del día 4 y contiene **147 registros**. Se recuperaron diez entradas del 4 de noviembre del corte completo anterior, por **1.207405 USD**, tras comprobar que los tres registros de ese día presentes en ambos cortes coinciden. El acumulado **reconstruido con ambos cortes** suma **7.575239 USD** en **157 registros**, del 2026-11-04 al 2026-11-18, con el día 18 parcial. El fragmento recibido por sí solo suma **6.367834 USD**. Cómputo serverless acumulado reconstruido de **6.709457 USD** y demás productos de **0.865782 USD**.

| Día UTC | Cómputo serverless (DBU-hora) | Cómputo serverless (USD) | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- | --- |
| 2026-11-04 (recuperado) | 2.385404 | 1.121140 | 0.003554 | 1.207417 |
| 2026-11-05 | 1.818198 | 0.854553 | 0.013192 | 0.954850 |
| 2026-11-06 | — | — | 0.000059 | 0.051124 |
| 2026-11-07 | — | — | 0.000106 | 0.042387 |
| 2026-11-08 | — | — | 0.000060 | 0.041388 |
| 2026-11-09 | 2.929047 | 1.376652 | 0.003244 | 1.429566 |
| 2026-11-10 | — | — | 0.000076 | 0.040131 |
| 2026-11-11 | 2.998416 | 1.409256 | 0.003772 | 1.509832 |
| 2026-11-12 | 0.409106 | 0.192280 | 0.001019 | 0.234512 |
| 2026-11-13 | 2.167162 | 1.018566 | 0.001389 | 1.061156 |
| 2026-11-14 | — | — | 0.000119 | 0.040782 |
| 2026-11-15 | 0.122725 | 0.057681 | 0.000563 | 0.101720 |
| 2026-11-16 | — | — | 0.000127 | 0.040041 |
| 2026-11-17 | 1.445381 | 0.679329 | 0.003362 | 0.798223 |
| 2026-11-18 (parcial) | — | — | 0.000006 | 0.022110 |

El guion identifica días sin registros de cómputo serverless. El día 4 usa importes históricos y podrá contrastarse con una próxima salida completa. Los importes de los días 17 y 18 están completos dentro del fragmento recibido.

### Corrida completa del día 17

El día 17 registra **1.445381 DBU-hora y 0.679329 USD** de cómputo, atribuidos a **911577116136332**, única corrida documentada del día UTC. Todos los productos del día suman **0.798223 USD**, con **0.003362 USD** de almacenamiento Databricks. La corrida incorporó 1,745,620 viajes de febrero de 2025 y 1,053,412 filas nuevas de estado y terminó en 21 min 31.180 s. Las cuatro salidas están revisadas.

El incremento reconstruido frente al último corte del 17 es **0.712719 USD**, compuesto por **0.690609 USD** del día 17 y **0.022110 USD** del día 18 parcial.

### Escenario mensual de referencia

Se toma un mes de 30 días con 4.33 ejecuciones. Cada día con job usa los **0.798223 USD** de todos los productos del día 17. Los días restantes usan el promedio de seis días completos sin cómputo, 6, 7, 8, 10, 14 y 16 de noviembre, que suman **0.255853 USD** y promedian **0.042642167 USD diarios**. El consumo diario queda incluido tanto en los días con job como en los restantes.

Para un entrenamiento nuevo de Forecast se agrega el incremento de **0.960885 USD**, diferencia entre 1.018566 USD del entrenamiento aislado del día 13 y 0.057681 USD de reutilización aislada del día 15. La proyección supone que ese incremento es aplicable a una ejecución completa y aproxima cargas futuras con las mediciones disponibles.

| Componente del mes de 30 días | USD |
| --- | --- |
| 4.33 días con job completo | 3.456306 |
| 25.67 días restantes | 1.094624 |
| Incremento de un entrenamiento de Forecast | 0.960885 |
| Total proyectado | 5.511815 |

El escenario sin entrenamiento nuevo suma **4.550930 USD** y con un entrenamiento nuevo, unos **5.51 USD**. Un mes de 31 días con cinco ejecuciones y el mismo incremento de entrenamiento proyecta **6.060696 USD**, unos **6.06 USD**.

La corrida de referencia incluyó el backfill de febrero de 2025. Para conservar el objetivo semanal se propone medir un ciclo con los meses ya cargados, comprobar CSV omitidos en Silver y revisar GBFS y las otras tareas. Esa medición permitirá precisar el costo recurrente y ajustar la proyección antes de activar el horario. Horario PAUSED.

### Saldo y arranque

Saldo estimado entregado de **92.44 USD**, contable y lote de **100.00 USD**, con vencimiento el **2027-11-03**. Restar el acumulado reconstruido da **92.424761 USD**, que redondea a **92.42 USD**. La diferencia frente al estimado es **0.015239 USD**, con causa pendiente de confirmar. La bolsa de arranque conserva **17.424761 USD**, unos **17.42 USD**, según esta reconstrucción del corte parcial.

## Actualización del corte del 2026-11-17

La nueva salida contiene 145 registros del 2026-11-04 al 2026-11-17, con el día 17 parcial. El total antes del crédito es **6.862520 USD**. El cómputo serverless registrado suma **6.030128 USD** y los demás productos **0.832392 USD**.

| Día UTC actualizado | Cómputo serverless | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- |
| 2026-11-16 | Sin registro en el corte | 0.000127 | 0.040041 |
| 2026-11-17 (parcial) | Pendiente de aparecer | 0.000014 | 0.107614 |

El incremento frente al primer corte del día 17 es **0.086762 USD**, compuesto por **0.000004 USD** del día 16 y **0.086758 USD** del día 17. Los días 4 al 15 mantienen sus importes. El día 17 registra 0.093428 USD de ADLS Gen2, 0.010925 USD de Blob, 0.003239 USD de operaciones jerárquicas, 0.000014 USD de almacenamiento Databricks y 0.000008 USD de colas. El cargo Automated Serverless Compute de la corrida completa **911577116136332** sigue pendiente de aparecer.

El saldo estimado es **93.22 USD**, con saldo contable y del lote de **100.00 USD**, y vencimiento el **2027-11-03**. La resta del consumo da **93.137480 USD**, que redondea a **93.14 USD**. La diferencia frente al estimado es **0.082520 USD**, con causa pendiente de confirmar. La bolsa de arranque de 25 USD conserva **18.137480 USD**, unos **18.14 USD**, según este corte parcial.

La documentación de Cost Management indica una disponibilidad habitual de 8–24 horas para cuentas MCA y que cada servicio reporta a intervalos distintos. [Actualización de datos de Cost Management](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/understand-cost-mgt-data#cost-and-usage-data-updates-and-retention).

Quedan obtener el cómputo del día 17 y completar la proyección mensual. CI del commit 3af1cc8 confirmado en success, ejecución 44148326330. La publicación de la Function 0.1.4 está confirmada por el trabajo function 134283925198 de la ejecución 44151235026, con empaquetado, autenticación y publicación en success. La activación del horario semanal se retomará con la evaluación del presupuesto. Horario PAUSED.

## Consumo medido (consulta del 2026-11-17)

Se recibieron 144 registros del 2026-11-04 al 2026-11-17, agrupados por día UTC y producto. El día 17 es parcial. El total antes del crédito es **6.775758 USD**. El cómputo serverless suma **6.030128 USD** y los demás productos **0.745630 USD**.

| Día UTC | Cómputo serverless (DBU-hora) | Cómputo serverless (USD) | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- | --- |
| 2026-11-04 | 2.385404 | 1.121140 | 0.003554 | 1.207417 |
| 2026-11-05 | 1.818198 | 0.854553 | 0.013192 | 0.954850 |
| 2026-11-06 | — | — | 0.000059 | 0.051124 |
| 2026-11-07 | — | — | 0.000106 | 0.042387 |
| 2026-11-08 | — | — | 0.000060 | 0.041388 |
| 2026-11-09 | 2.929047 | 1.376652 | 0.003244 | 1.429566 |
| 2026-11-10 | — | — | 0.000076 | 0.040131 |
| 2026-11-11 | 2.998416 | 1.409256 | 0.003772 | 1.509832 |
| 2026-11-12 | 0.409106 | 0.192280 | 0.001019 | 0.234512 |
| 2026-11-13 | 2.167162 | 1.018566 | 0.001389 | 1.061156 |
| 2026-11-14 | — | — | 0.000119 | 0.040782 |
| 2026-11-15 | 0.122725 | 0.057681 | 0.000563 | 0.101720 |
| 2026-11-16 | — | — | 0.000123 | 0.040037 |
| 2026-11-17 (parcial) | — | — | 0.000003 | 0.020856 |

El guion identifica días sin registros de cómputo serverless en la salida recibida.

### Ahorro de cómputo de Forecast registrado

El entrenamiento inicial **228027370044442** del 13 UTC registra **2.167162 DBU-hora y 1.018566 USD** de cómputo. La reutilización **885968942663404** del 15 UTC registra **0.122725 DBU-hora y 0.057681 USD**. La diferencia es **0.960885 USD**, una reducción de **94.3 %** del costo de cómputo entre estas dos ejecuciones con entradas idénticas. La atribución usa el día UTC y la única corrida documentada en cada fecha.

Los resultados de reutilización conservan las 20 selecciones, los 28 valores publicados de métricas y el horizonte del entrenamiento inicial. El tiempo interno pasó de 2,295 a 25 s y el total del job de 2,689.569 a 357.931 s, una reducción total de tiempo de 86.7 %.

El total de todos los productos del día 15 es **0.101720 USD**, con **0.000563 USD** de almacenamiento Databricks. Risk del día 12 conserva **0.409106 DBU-hora y 0.192280 USD** de cómputo. El siguiente paso propuesto es medir una corrida completa Silver → Gold → Forecast → Risk con 0.1.4 y los datos acumulados, revisar sus salidas y registrar su consumo por día UTC. Esa medición permitirá evaluar el presupuesto de operación de 5 USD mensuales. Horario PAUSED.

### Crédito y evolución del corte del día 17

Azure devuelve **93.23 USD** de saldo estimado, con saldo contable y del lote de **100.00 USD** y vencimiento el **2027-11-03**. Restar el consumo de 100 da **93.224242 USD**, que redondea a **93.22 USD**. La diferencia frente al estimado devuelto es **0.005758 USD**, con causa pendiente de confirmar. La bolsa de arranque de 25 USD conserva **18.224242 USD**, unos **18.22 USD**, según este corte parcial.

El incremento frente al corte del día 15 es **0.131145 USD**. Se compone de la actualización del día 14 en **0.000004 USD**, la del día 15 en **0.070248 USD**, el día 16 con **0.040037 USD** y el día 17 parcial con **0.020856 USD**. Los días 4 al 13 conservan sus importes anteriores.

## Consumo medido (consulta del 2026-11-15)

Se recibieron 123 registros del 2026-11-04 al 2026-11-15, agrupados por día UTC y producto. El día 15 es parcial. El total antes del crédito es **6.644613 USD**. El cómputo serverless suma **5.972447 USD** y los demás productos **0.672166 USD**.

| Día UTC | Cómputo serverless (DBU-hora) | Cómputo serverless (USD) | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- | --- |
| 2026-11-04 | 2.385404 | 1.121140 | 0.003554 | 1.207417 |
| 2026-11-05 | 1.818198 | 0.854553 | 0.013192 | 0.954850 |
| 2026-11-06 | — | — | 0.000059 | 0.051124 |
| 2026-11-07 | — | — | 0.000106 | 0.042387 |
| 2026-11-08 | — | — | 0.000060 | 0.041388 |
| 2026-11-09 | 2.929047 | 1.376652 | 0.003244 | 1.429566 |
| 2026-11-10 | — | — | 0.000076 | 0.040131 |
| 2026-11-11 | 2.998416 | 1.409256 | 0.003772 | 1.509832 |
| 2026-11-12 | 0.409106 | 0.192280 | 0.001019 | 0.234512 |
| 2026-11-13 | 2.167162 | 1.018566 | 0.001389 | 1.061156 |
| 2026-11-14 | — | — | 0.000115 | 0.040778 |
| 2026-11-15 (parcial) | Pendiente de aparecer | Pendiente de aparecer | 0.000011 | 0.031472 |

El guion identifica días sin registros de cómputo serverless en la salida recibida. La reutilización del día 15 terminó en SUCCESS y reused, con 25 s internos y 357.931 s totales, y su cargo de cómputo sigue pendiente de aparecer.

### Costos de Risk y entrenamiento de Forecast

El día 12 registra **0.409106 DBU-hora y 0.192280 USD** de cómputo, atribuidos a la validación de Risk **87331392289278**, única corrida documentada de ese día UTC. El total de todos los productos del día es **0.234512 USD**, con **0.001019 USD** de almacenamiento Databricks.

El día 13 registra **2.167162 DBU-hora y 1.018566 USD** de cómputo, atribuidos al entrenamiento inicial de Forecast 0.1.4 **228027370044442**, única corrida documentada de ese día UTC. El total del día es **1.061156 USD**, con **0.001389 USD** de almacenamiento Databricks. Ese total incluye una línea del producto NAT Gateway de **0.000001 USD**. La atribución de ejecuciones se basa en el día UTC y en el registro de corridas.

El día 15 parcial suma **0.031472 USD** de todos los productos, con **0.000011 USD** de almacenamiento Databricks. Quedan medir el cómputo de la reutilización **885968942663404** y el ahorro monetario frente al entrenamiento. El escenario de operación mensual requiere esa medición para completar la evaluación del tope de 5 USD. Horario PAUSED.

### Crédito y evolución del corte del día 15

Azure devuelve **93.37 USD** de saldo estimado, con saldo contable y del lote de **100.00 USD**, y vencimiento el **2027-11-03**. Restar el consumo reportado de 100 da **93.355387 USD**, que redondea a **93.36 USD**. La diferencia entre el saldo estimado devuelto y la resta es **0.014613 USD**, con causa pendiente de confirmar. La bolsa de arranque de 25 USD conserva **18.355387 USD**, unos **18.36 USD**, según este corte parcial.

El incremento frente al corte del día 12 es **1.345859 USD**. Se compone de la actualización del día 12 en **0.212453 USD**, el día 13 con **1.061156 USD**, el día 14 con **0.040778 USD** y el día 15 parcial con **0.031472 USD**. Los días 4 al 11 conservan sus importes anteriores. El siguiente corte debe comprobar la aparición del cómputo del día 15 y volver a conciliar consumo y saldo.

## Consumo medido (consulta del 2026-11-12)

Se recibieron 90 registros del 2026-11-04 al 2026-11-12, agrupados por día UTC y producto. El día 12 está parcial. El total antes del crédito es **5.298754 USD**.

| Día UTC | Cómputo serverless (DBU-hora) | Cómputo serverless (USD) | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- | --- |
| 2026-11-04 | 2.385404 | 1.121140 | 0.003554 | 1.207417 |
| 2026-11-05 | 1.818198 | 0.854553 | 0.013192 | 0.954850 |
| 2026-11-06 | — | — | 0.000059 | 0.051124 |
| 2026-11-07 | — | — | 0.000106 | 0.042387 |
| 2026-11-08 | — | — | 0.000060 | 0.041388 |
| 2026-11-09 | 2.929047 | 1.376652 | 0.003244 | 1.429566 |
| 2026-11-10 | — | — | 0.000076 | 0.040131 |
| 2026-11-11 | 2.998416 | 1.409256 | 0.003772 | 1.509832 |
| 2026-11-12 (parcial) | Pendiente de aparecer | Pendiente de aparecer | 0.000007 | 0.022059 |

El guion indica días sin registros de cómputo serverless en la salida recibida. El día 12 tiene una ejecución Risk conocida y su cargo de cómputo sigue pendiente de aparecer.

### Corrida completa y validación de Risk

El día 11 registra **2.998416 DBU-hora y 1.409256 USD** de cómputo serverless. Se atribuyen a la corrida completa **352711749063278**, la única ejecución documentada de ese día UTC. El total de todos los productos del día es **1.509832 USD**, con **0.003772 USD** de almacenamiento Databricks. La atribución se basa en el registro de ejecuciones por día UTC. La API recibida agrupa por día y producto.

Risk 0.1.3 se validó el día 12 en la corrida **87331392289278**. El reporte parcial de ese día suma **0.022059 USD**, y falta incorporar su cómputo serverless. La cuenta MCA puede recibir datos de consumo en 8–24 horas y cada servicio emite registros a intervalos distintos. [Actualización de datos de Cost Management](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/understand-cost-mgt-data#cost-and-usage-data-updates-and-retention).

### Crédito y evolución del reporte

El saldo estimado devuelto es **94.70 USD**. El saldo contable y el del lote siguen en **100.00 USD**, con vencimiento el **2027-11-03**. La resta 100 − 5.298754 da **94.701246 USD**, que redondea a 94.70. La bolsa de arranque de 25 USD conserva **19.701246 USD**, unos **19.70 USD**, según este corte parcial.

El incremento frente al corte del día 10 es **1.550247 USD**. Lo componen la actualización del día 10 en **0.018356 USD**, el día 11 con **1.509832 USD** y el día 12 parcial con **0.022059 USD**. Los días 4 al 9 conservan sus importes anteriores. El cómputo serverless registrado en todos los días suma **4.761601 USD**.

### Escenario presupuestal actualizado

Si la carga del día 11 se repitiera 4.33 veces al mes, el cómputo sumaría **6.10207848 USD al mes**, unos **6.10 USD**, antes de almacenamiento y otros servicios. Ese escenario supera el tope de operación de 5 USD al mes. La corrida incorporó octubre y fotos pendientes y la corrección de Risk se validó después. El costo de una semana con otra carga de datos requiere su propia medición.

La bolsa de arranque de 25 USD cubre las ejecuciones de despliegue y validación. El horario sigue PAUSED mientras se completa el costo de Risk y se revisa una operación compatible con el presupuesto mensual.


## Consumo medido (consulta del 2026-11-10)

La salida entregada contiene **69 registros** del 2026-11-04 al 2026-11-10, agrupados por día UTC y producto. El día 10 es parcial. Importes antes del crédito, en USD:

| Día UTC | Cómputo serverless (DBU-hora) | Cómputo serverless (USD) | Almacenamiento Databricks (USD) | Total de todos los productos (USD) |
| --- | --- | --- | --- | --- |
| 2026-11-04 | 2.385404 | 1.121140 | 0.003554 | 1.207417 |
| 2026-11-05 | 1.818198 | 0.854553 | 0.013192 | 0.954850 |
| 2026-11-06 | — | — | 0.000059 | 0.051124 |
| 2026-11-07 | — | — | 0.000106 | 0.042387 |
| 2026-11-08 | — | — | 0.000060 | 0.041388 |
| 2026-11-09 | 2.929047 | 1.376652 | 0.003244 | 1.429566 |
| 2026-11-10 (parcial) | — | — | 0.000003 | 0.021775 |

El guion indica ausencia de registros de cómputo serverless para ese día en la salida, no una medición de costo cero. El total incluye ADLS, Blob y los demás productos; Flex Consumption y Log Analytics figuran con costo 0 en este corte. Las unidades de almacenamiento Databricks (DSU) no se suman a las DBU-hora.

**Silver, día 2026-11-05:** **1.818198 DBU-hora y 0.854553 USD** de cómputo. Almacenamiento Databricks: 0.013192 USD; todos los productos del día: 0.954850 USD.

**Gold → Forecast → Risk, día 2026-11-09:** **2.929047 DBU-hora y 1.376652 USD** de cómputo, atribuidos a la corrida `684424188379814` por ser la única corrida documentada de ese día UTC. Almacenamiento Databricks: **0.003244 USD**; todos los productos del día: **1.429566 USD**. La API no identifica la corrida ni cada tarea: no permite repartir el costo entre gold, forecast y risk. La atribución de silver usa el mismo criterio por día UTC.

El cómputo de ambas etapas del backfill suma **2.231205 USD**; esta suma excluye las pruebas previas, almacenamiento y demás servicios.

**Consumo y crédito:** el reporte suma **3.748507 USD**. Azure devuelve **96.26 USD** de saldo estimado y 100.00 USD de saldo contable y del lote; vencimiento el 2027-11-03. Restar el consumo de 100 da **96.251493 USD**, o 96.25 USD a centavos: hay una diferencia de **0.008507 USD** frente al saldo estimado. No concilian exactamente con este corte; la causa queda sin confirmar. La bolsa de arranque de 25 USD conserva unos **21.25 USD** según el consumo reportado.

**Evolución de los cortes:** las dos consultas del 2026-11-09 sumaron 2.317491 y 2.339637 USD, con saldos estimados de 97.68 y 97.66 USD. Ninguna contenía el cómputo del día 9. La consulta del 10 ya lo incluye; el total aumenta **1.408870 USD** respecto al segundo corte. Los días 4 al 8 permanecen iguales. Para el día 4 se conserva la distinción entre los 1.1893 USD de la consulta inicial del 4 y los 1.207417 USD reportados después. Los importes siguen sujetos a actualización hasta el cierre de facturación.

### Implicación para el presupuesto semanal

**Escenario, no medición mensual:** repetir el cómputo de la segunda etapa a 1.376652 USD durante 4.33 corridas al mes daría **5.960903 USD al mes**, unos **5.96 USD**, antes de silver incremental, almacenamiento y otros servicios. Supera el tope mensual total de 5 USD.

La corrida completa `352711749063278` terminó en SUCCESS el **2026-11-11**, de 19:17:57.583 a 20:11:16.661 UTC, en **53 min 19.078 s** y modo STANDARD. El corte del día 12 ya registra 1.409256 USD de cómputo y 2.998416 DBU-hora para su día UTC. La duración no permite inferir DBU ni USD. Octubre ya estaba confirmado en bronze antes del inicio; las salidas confirman octubre en Silver y 1,112,988 filas nuevas de estado de estaciones; la calibración de Risk de esa corrida requirió la corrección 0.1.3, validada en Azure el 2026-11-12. La medición de la corrida del día 11 incluye octubre y fotos pendientes. El horario sigue pendiente de activación hasta comprobar costo y vigencia de los datos. Las opciones de ahorro ya previstas —reentrenar al llegar nuevos viajes y evaluar modelos menos costosos— requieren validación; en esta revisión no se modificaron modelos, frecuencia ni infraestructura.

## La suscripción: Azure for Students

**Decisión del 2026-11-02:** el proyecto corre en **Azure for Students**, no en la prueba gratuita de 200 USD por 30 días, que era el plan original.

**Lo que dice la página de la oferta** (términos de `MS-AZR-0170P` y "About the Azure for Students program"):
- **El crédito:** 100 USD durante 12 meses, sin tarjeta de crédito. Lo que se gasta se descuenta del crédito.
- **Si se acaba el crédito, la suscripción se deshabilita.** También termina a los 12 meses; la oferta se puede renovar mientras se siga siendo estudiante.
- **El tope real es el crédito mismo:** no hay cobros extra, pero quedarse sin crédito apaga la Function y el job a medio año.
- **Inactividad:** Microsoft puede quitar recursos de cómputo de una suscripción inactiva más de 90 días.

**Lo que limita la suscripción:**
- **Cost Management sí funciona** (corregido el 2026-11-04). La tabla de ofertas de "Understand Cost Management data" pone a "Azure for Students" (`MS-AZR-0170P`) entre las no soportadas, pero la suscripción está en una cuenta **Microsoft Customer Agreement individual** (verificado el 2026-11-04 con la API de facturación): el presupuesto se creó, y el portal y la API de uso muestran el costo.
- **El crédito vive en el perfil de facturación,** como un lote: "Azure for students credit", 100 USD, del 2026-11-03 al 2027-11-03.
  - **El portal de Azure Sponsorships no aplica:** dice "This account does not have an active Sponsorship".
  - **Los cargos se descuentan del crédito al procesar el periodo,** no al momento: el 2026-11-04 el saldo seguía en 100 con 1.19 USD de consumo.
- **Flex Consumption:** las suscripciones de Azure for Students tienen una cuota regional de **15 núcleos**. La Function usa 1 (2,048 MB y máximo 1 instancia).
- **Regiones:** la política de la suscripción solo permite `belgiumcentral`, `brazilsouth`, `chilecentral`, `canadacentral` y `francecentral` (revisado el 2026-11-03). Mexico Central no está; por eso la región es Canada Central ([infra.md](infra.md)).

## Reparto del crédito (decisión del 2026-11-02)

| Concepto | Tope | Qué cubre |
| --- | --- | --- |
| Bolsa de arranque | **25 USD, una vez** | Backfill (silver de 50 meses), primeras corridas del job y el recolector cada 5 min el primer mes |
| Operación | **5 USD al mes** | Recolector cada 15 min, almacenamiento, telemetría y el job semanal |
| **Total al año** | **85 USD** | Quedan 15 USD de margen antes de que se deshabilite la suscripción |

## Precios usados

| Servicio | Medidor | Precio (USD) |
| --- | --- | --- |
| Functions, Flex Consumption bajo demanda | Ejecuciones | 0 las primeras 250,000 al mes; después, 0.000004 por cada 10 |
| | Tiempo de ejecución | 0 los primeros 100,000 GB-s al mes; después, 0.000037 por GB-s |
| ADLS Gen2 (HNS), Hot LRS | Datos guardados | 0.020 por GB al mes |
| | Escrituras | 0.078 por cada 10,000 |
| | Lecturas | 0.006 por cada 10,000 |
| Blob (cuenta de la Function), Hot LRS | Datos guardados | 0.020 por GB al mes |
| | Escrituras | 0.055 por cada 10,000 |
| Log Analytics (Analytics Logs) | Ingesta | 0 hasta 5 GB; después, 2.76 por GB |
| Azure Databricks | Premium Automated Serverless Compute (jobs serverless) | 0.47 por DBU-hora, con el cómputo incluido |
| | Premium Jobs Compute (clásico, como referencia) | 0.30 por DBU-hora, más la VM |

**Sobre las cifras gratuitas:**
- **Flex Consumption:** la página del plan describe la "free grant" mensual. Las cifras salen de los escalones de la API: el precio cambia a partir de 250,000 ejecuciones y de 100,000 GB-s.
- **Log Analytics:** los 5 GB gratis también salen del escalón de la API; la API no lo dice con palabras.

## Estimación por recurso

| Recurso | Supuesto | Estimación mensual |
| --- | --- | --- |
| Function: recolector cada 5 min (primer mes) | 8,640 corridas; 2 GB × hasta 3 s = 6 GB-s cada una → 51,840 GB-s | 0: dentro de lo gratuito |
| Function: recolector cada 15 min (después) | 2,880 corridas → 17,280 GB-s | 0 |
| Function: descarga de viajes | 4 o 5 corridas; una con un CSV de ~100 MB | 0: unos cientos de GB-s |
| Lake guardado | 6.1 GB, medido hoy en el lake local: bronze de viajes 4.0 GB, fotos GBFS 35 MB, silver 1.8 GB y gold 368 MB | ~0.12 USD, más ~0.006 USD por cada mes de fotos nuevas (~0.29 GB a 5 min) |
| Escrituras al lake | Unos 1.6 archivos por corrida, según el log local; 3 escrituras por archivo (crear, anexar y cerrar), supuesto no verificado | ~0.32 USD a 5 min y ~0.11 USD a 15 min |
| Cuenta de la Function | Paquete de unos MB y operaciones del host | **Sin estimar**: los temporizadores coordinan con *leases* en Blob; se mide al desplegar |
| Log Analytics y Application Insights | Topes diarios de 0.1 GB → como mucho ~3 GB al mes | 0: debajo de 5 GB. La retención de 30 días no se verificó contra lo incluido |
| Databricks serverless | Ver abajo | 2.04 USD por cada DBU-hora de cada corrida semanal |
| Almacenamiento por defecto del workspace serverless | Solo la wheel (~150 KB). Los datos van al lake propio | Despreciable; su medidor (DSU) se revisa al desplegar |

**Estimación inicial:** menos de 0.5 USD al mes para lo que no es Databricks, sin contar la cuenta de la Function. Sigue pendiente contrastarla con un mes de operación; el consumo medido del arranque se muestra arriba.

### Databricks: lo que no se sabe hasta medir

El consumo de DBU de un job serverless no se puede calcular de antemano: depende de cuánto cómputo asigne Databricks. Lo que sí es exacto es la cuenta:

> Costo al mes = 0.47 USD × DBU-hora por corrida × 4.33 corridas (una por semana) ≈ **2.04 USD por cada DBU-hora de cada corrida**.

**Hasta cuánto puede consumir cada corrida:**
- **Objetivo:** unos 1 USD al mes para Databricks, unas 0.49 DBU-hora por corrida. Es el mismo objetivo de antes (15 a 20 MXN al mes).
- **Máximo** para no pasar de 5 USD con lo demás: unas 2.2 DBU-hora por corrida.
- **Como referencia,** en local la corrida completa de la semana (silver incremental, gold, forecast y risk) tarda unos 31 min con 2 núcleos: 318 s, 8 min 14 s, 15 min y 2.5 min, medidos en las corridas locales de cada paso.

**La bolsa de arranque:** 25 USD alcanzan para unas 53 DBU-hora. El backfill de silver tardó ~42 min en local con contratos, pero en serverless no se sabe cuánto cómputo va a asignar Databricks. Por eso, al desplegar:
1. primero una corrida chica (un mes de viajes), para medir sus DBU;
2. con esa medida se decide si el backfill completo va de una vez o por partes.

**Medidas ya incluidas en la infraestructura para bajar el consumo:**
- el job usa `performance_target = "STANDARD"`, que según Databricks "consumes fewer DBUs";
- tiene un tope de 2 h por corrida y una sola corrida a la vez;
- forecast es el paso más pesado, y ARIMA es el 69 % de su tiempo de modelos en local (salió del job el 2026-11-22).

**Si la corrida medida pasa del objetivo** (modo ahorro):
- pronóstico solo una vez al mes, cuando llega el archivo de viajes;
- sin ARIMA;
- silver y risk, que son ligeros, cada semana.

## Avisos y medición

**Avisos.** Hay una alerta de presupuesto desde el día 1. En esta suscripción no hay admin de la cuenta de Databricks ([infra.md](infra.md)):
1. **Presupuesto de Cost Management** (`enable_cost_budget = true`): `budget-ecobici-mensual`, 5 USD al mes, con avisos al 50, 80 y 100 % (reales) y al 100 % (pronosticado). Se creó el 2026-11-03.
2. **Presupuesto de Databricks** ([infra/terraform/databricks/budget.tf](../infra/terraform/databricks/budget.tf)): **no disponible,** porque pide ser admin de la cuenta. Queda escrito por si eso cambia.
3. **Saldo del crédito:** con `tools/azure_usage.py --credit` (saldo y vencimiento de cada lote). Se revisa cada 3 días el primer mes y cada semana después.
4. **El límite de gasto** está activo (`spendingLimit = On`): si se acaba el crédito, la suscripción se deshabilita y no cobra de más.
5. **El freno** sigue siendo `scripts/apagar_todo.ps1`: ningún aviso apaga nada.

**Medición:**
1. **Gasto total:** con `tools/azure_usage.py`, por día UTC y medidor (por día y producto hasta el 2026-11-24). Coincide con la vista general de la suscripción en el portal, que además lo desglosa por recurso (1.19 USD el 2026-11-04: `dbw-ecobici` 1.12 y el lake 0.07).
2. **Cost Management:** la API de consultas (`Microsoft.CostManagement/query`) trae el consumo del día anterior y acepta un periodo propio. La API de uso (`usageDetails`), que se usó hasta el 2026-11-24, solo trae el mes en curso.
3. **DBU por corrida del job:** sin admin de la cuenta no hay acceso a `system.billing.usage` ("Enable system tables and control who can access them" es del admin de la cuenta). Se toman del medidor "Premium Automated Serverless Compute DBU" por día, con `tools/azure_usage.py` ([despliegue.md](despliegue.md)). Los registros no traen el id del job ni de la corrida, solo el del workspace: para medir una corrida, esta tiene que ser la única del día UTC.
4. **Publicación:** el README y el caso de estudio publican solo lo medido, y dicen de dónde sale cada cifra.

## Fuentes

- API de precios de Azure: <https://prices.azure.com/api/retail/prices> (filtros `armRegionName eq 'canadacentral'` y `currencyCode=USD`; consultada el 2026-11-03, y comparada con `brazilsouth`, `francecentral` y `mexicocentral`).
- Azure for Students: <https://learn.microsoft.com/en-us/azure/education-hub/azure-dev-tools-teaching/azure-students-program> y términos de la oferta: <https://azure.microsoft.com/en-us/offers/ms-azr-0170p/>
- Ofertas que soporta Cost Management: <https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/understand-cost-mgt-data>
- Facturación y cuotas de Flex Consumption: <https://learn.microsoft.com/en-us/azure/azure-functions/flex-consumption-plan>
- Presupuestos de Databricks: <https://learn.microsoft.com/en-us/azure/databricks/admin/account-settings/budgets>
- Jobs serverless (modo de costo y monitoreo de costo): <https://learn.microsoft.com/en-us/azure/databricks/jobs/run-serverless-jobs>
- API de consultas de Cost Management (`2023-11-01`): <https://learn.microsoft.com/en-us/rest/api/cost-management/query/usage>
- API de uso, con su `$filter` y el aviso de retiro: <https://learn.microsoft.com/en-us/rest/api/consumption/usage-details/list>
- Regiones en Azure for Students (Microsoft Q&A, no oficial): <https://learn.microsoft.com/en-us/answers/questions/5638283/azure-policy-blocking-resource-deployment-in-multi>

### Validación de Risk del 2026-11-12

La corrida 87331392289278, tarea 1038975057703349, terminó en SUCCESS y sus resultados corregidos se revisaron completos. Ejecutó solo Risk, en STANDARD, durante 10 min 2.004 s totales, con 245 s de preparación y 356 s de ejecución. La medición del día 12 debe revisarse por separado de la corrida completa del día 11. El corte del 2026-11-12 ya registra el cómputo del día 11, con 2.998416 DBU-hora y 1.409256 USD. El cargo de cómputo de Risk del día 12 sigue pendiente de aparecer.

### Ahorro de Forecast preparado en 0.1.4 (2026-11-12)

Se implementó reutilización del pronóstico cuando coinciden contenido de demanda, cobertura y parámetros, con verificación de las cuatro tablas de salida. Cambios de datos, configuración o código provocan entrenamiento completo. Las tablas anteriores reciben su marcador tras el primer entrenamiento con 0.1.4. Se conserva trained_at y el horizonte original y se reporta el estado reused al reutilizar.

La validación local pasó 329 pruebas, con 8 omitidas y 2 deseleccionadas, y 13 pruebas de Forecast con Spark y Delta. Métricas, modelos seleccionados y horizonte se conservan en la regresión de Gold reconstruido con contenido idéntico. La comprobación de entradas sobre las series locales hasta septiembre tardó 25.274 s. Wheel 0.1.4 preparada y configuración local de Terraform actualizada.

Quedan commit y CI, revisar el plan, desplegar 0.1.4 y medir entrenamiento y reutilización en Azure. Esa medición completará la evaluación del presupuesto de operación. Horario PAUSED y cómputo de Risk del día 12 pendiente de aparecer.

### Primera ejecución de Forecast 0.1.4 en el día 13 UTC

La corrida 228027370044442, tarea 645307661612018, terminó en SUCCESS el 2026-11-13 UTC, de 03:22:39.750 a 04:07:29.319. Duración total de 44 min 49.569 s, con 215 s de preparación y 2,474 s de ejecución de Forecast. El cargo de cómputo del día 13 queda pendiente de consulta. Después se medirá una invocación con entradas idénticas para comparar consumo y verificar reutilización.

### Referencia del entrenamiento de Forecast 0.1.4 revisada

La salida de la corrida 228027370044442, ejecutada el 2026-11-13 UTC, confirma trained y cero pronósticos fallidos. Tiempo interno de 2,295 s, ejecución de tarea de 2,474 s y duración total de 2,689.569 s. Se registró una referencia de métricas, selección y huella para comparar con la invocación de reutilización prevista en otro día UTC. Los cargos correspondientes siguen pendientes de consulta.

### Reutilización de Forecast medida en tiempo (2026-11-15)

La corrida 885968942663404, tarea 1062381443076721, confirma reused con entradas iguales a las del entrenamiento inicial 228027370044442 del 13 UTC. Conserva la fecha de entrenamiento, la huella, las 20 selecciones y los 28 valores publicados de métricas. Tiempo interno de 25 s frente a 2,295 s, ejecución de tarea de 172 s frente a 2,474 s y total del job de 357.931 s frente a 2,689.569 s. Reducciones de tiempo de 98.9 %, 93.0 % y 86.7 %, respectivamente.

Los cargos de entrenamiento del 13 UTC y reutilización del 15 UTC quedan pendientes de consulta, junto con el cargo de Risk del 12 UTC. La evaluación monetaria se completará con DBU-hora, costo por producto y saldo actualizado. El último corte de consumo disponible sigue siendo el recibido el 2026-11-12, con total de 5.298754 USD. Horario PAUSED hasta completar la evaluación del presupuesto de operación.

### Corrida completa con 0.1.4 del día 17 UTC

La corrida 911577116136332 terminó en SUCCESS, STANDARD e intento 0 en sus cuatro tareas, el 2026-11-17 de 17:34:11.393 a 17:55:42.573 UTC. Duración total de 1,291.180 s, equivalente a 21 min 31.180 s. Silver ejecutó 406 s, Gold 250 s, Forecast 25 s y Risk 398 s. Quedan revisar las cuatro salidas y el cómputo del día 17 UTC para evaluar el presupuesto de operación. El último corte de uso recibido suma 6.775758 USD y carece del registro de cómputo de esta corrida. Horario PAUSED.

### Salidas de la corrida del 17 UTC revisadas

Las cuatro salidas de 911577116136332 están completas y revisadas. La corrida incorporó 1,745,620 viajes de febrero de 2025 y 1,053,412 filas nuevas de estado GBFS. Gold concilia y Forecast reutilizó resultados con 13 s internos y 25 s de ejecución de tarea. Risk produjo 345 movimientos y 608 bicicletas al corte del 2026-11-17 11:45 CDMX. El costo del día 17 UTC sigue pendiente de consulta. La evaluación mensual incorporará la carga histórica de esta ejecución y el costo de las cuatro tareas.

### Medición del ciclo con CSV ya cargados solicitada (registro del 2026-11-18 CDMX)

Databricks aceptó una corrida completa del job 251286548500947, con run_id y number_in_job 808790569354204. El comando indicado solicita STANDARD y las cuatro tareas Silver → Gold → Forecast → Risk.

Quedan consultar estado, modo efectivo, fechas UTC e IDs de tareas. Las salidas permitirán comprobar los meses omitidos en Silver, el volumen nuevo de GBFS, la reutilización de Forecast y los resultados de Gold y Risk. Se compararán las cargas y el consumo con 911577116136332 para precisar la proyección semanal. Duración, resultado y costo pendientes. El día UTC de atribución se registrará con los metadatos. Horario PAUSED.

### Medición del ciclo completo terminada (2026-11-18)

La corrida 808790569354204 terminó en TERMINATED / SUCCESS, modo efectivo STANDARD y trigger ONE_TIME. Inicio a las 19:12:25.530 UTC y fin a las 19:33:15.854 UTC del 2026-11-18, equivalentes a 13:12:25.530–13:33:15.854 CDMX. Duración total de 1,250,324 ms, equivalente a 20 min 50.324 s.

| Tarea | ID de tarea | Preparación | Ejecución | Limpieza |
| --- | --- | --- | --- | --- |
| Silver | 612169079872961 | 325 s | 376 s | 0 s |
| Gold | 20821691325627 | 2 s | 109 s | 0 s |
| Forecast | 235143667356853 | 1 s | 197 s | 0 s |
| Risk | 838446675051182 | 2 s | 235 s | 0 s |

Las cuatro tareas terminaron en SUCCESS e intento 0. Queda revisar las salidas para comprobar los CSV omitidos en Silver, el volumen nuevo de GBFS, la conciliación Gold, el estado de entrenamiento o reutilización de Forecast y los resultados de Risk. La duración total fue 40.856 s menor que la corrida del día 17. El costo de la corrida del día 18 UTC sigue pendiente y se revisará junto con la carga efectivamente procesada para precisar la proyección semanal. Horario PAUSED.

### Salidas del ciclo del día 18 UTC revisadas

808790569354204 terminó en 20 min 50.324 s, con las cuatro tareas en SUCCESS e intento 0. Las cuatro salidas completas confirman los 52 meses omitidos en Silver y Forecast reused, con 26 s internos y 197 s de ejecución de tarea. Gold concilia y Risk genera 336 movimientos y 553 bicicletas al 2026-11-18 13:15 CDMX.

El ciclo incorporó 205,131 filas nuevas de GBFS, frente a 1,053,412 en la referencia del día 17, que además incorporó febrero de 2025. El costo del día 18 UTC queda pendiente de consulta. La nueva proyección considerará las cargas observadas de ambas ejecuciones. Horario PAUSED.
