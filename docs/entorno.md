# Entorno de desarrollo

Dos entornos, cada uno con su propósito:

| Entorno | Para qué | Python | Spark |
| --- | --- | --- | --- |
| `.venv` local (Windows) | código puro (`ecobici`), `ruff`, pruebas sin Spark | 3.13 (el de la Function; `ecobici` sigue compatible con 3.12) | no |
| Contenedor `spark` (Docker) | pruebas de Spark + Delta y la suite completa | 3.12 | 4.1.1 |

Spark corre en un contenedor porque Spark 4.x solo soporta Java 17 y 21. El contenedor trae su propio Java 21, así que no hace falta tocar el Java local. Las pruebas de `tests/spark/` se saltan fuera del contenedor (`ECOBICI_SPARK` no está definida).

## Versiones fijadas (verificadas el 2026-10-15)

El job semanal correrá en Azure Databricks. El entorno local copia el runtime LTS vigente, **Databricks Runtime 18 LTS** (Spark 4.1.0; Ubuntu 24.04.4 LTS, Java Zulu21.42+19-CA, Scala 2.13.16, Python 3.12.3, Delta Lake 4.2.0; soporte hasta el 10-jun-2029), y no la última versión de Spark.

| Pieza | Versión local | Por qué |
| --- | --- | --- |
| Imagen base | `eclipse-temurin:21.0.12.1_1-jre-noble@sha256:000fd431958bc81a24abe1e8e5f0f0fd3ae365a594bd50aadb20696805f9408c` | Java 21 sobre Ubuntu 24.04 (noble), como DBR 18 LTS. Fijada por digest (índice multiarquitectura). |
| Python | 3.12 de Ubuntu noble (`python3.12`) | Mismo menor que DBR 18 LTS (3.12.3). |
| Spark | `pyspark==4.1.1` | Línea 4.1, como DBR 18 LTS (4.1.0). No 4.1.3: `delta-spark==4.3.1` exige `pyspark<=4.1.1,>=4.0.1`. |
| Delta Lake | `delta-spark==4.3.1` | Última línea compilada solo para Spark 4.1.0 y 4.0.1. `configure_spark_with_delta_pip` pide el artefacto según la versión de pyspark instalada: `io.delta:delta-spark_4.1_2.13:4.3.1`. |
| Scala | 2.13 | La de Spark 4.x y DBR 18 LTS. |
| pandas | `pandas==2.2.3` | La de DBR 18 LTS (verificada el 2026-10-16). Solo para `ecobici.trips.read_trips`, la normalización de referencia que silver repite en Spark. |
| numpy | `numpy==2.1.3` | La de DBR 18 LTS (verificada el 2026-10-16). |
| statsmodels | `statsmodels==0.14.4` | La de DBR 18 LTS **ML** (verificada el 2026-10-21). El runtime estándar no la trae; el job de pronóstico la instala como librería. ETS y ARIMA de `ecobici.forecasting`. |
| scipy | `scipy==1.15.3` | La de DBR 18 LTS y de DBR 18 LTS ML (verificada el 2026-10-21). Dependencia de statsmodels. |
| pyarrow | `pyarrow==21.0.0` | La de DBR 18 LTS (verificada el 2026-10-21). La pide `applyInPandas` en `spark_jobs.forecast`. |

statsmodels arrastra patsy sin versión fija: pip instaló patsy 1.0.3 y DBR 18 LTS ML trae 1.0.1. ETS y ARIMA no usan fórmulas de patsy, así que no se fijó.

Descartados:
- **Spark 4.2 / DBR 19**: DBR 19 no es LTS.
- **Delta 4.4.x**: también funcionaría con Spark 4.1 (`pyspark<=4.2.0`, y pip elegiría el mismo `delta-spark_4.1_2.13`), pero agrega soporte para Spark 4.2, que aquí no se usa. No se probó. Se revisa al pasar a la siguiente LTS.
- El Delta de Databricks es su propia distribución (4.2.0 en DBR 18 LTS); el Delta abierto local sirve para probar la lógica, no para fijar el formato de las tablas del lakehouse en Azure.

Las versiones viven en tres lugares y `tests/test_entorno.py` revisa que coincidan: los extras `spark`, `trips` y `forecast` de `pyproject.toml`, los `ARG` de `docker/spark/Dockerfile` y esta tabla.

## Cómo se arma la imagen

`docker/spark/Dockerfile`:
1. Instala `python3.12` y crea un venv con `pyspark`, `delta-spark`, `pandas`, `numpy`, `statsmodels`, `scipy`, `pyarrow` y `pytest`.
2. `warmup.py resolve` crea una sesión con `configure_spark_with_delta_pip`, que resuelve los jars de Delta con Ivy (aquí sí hay red) y escribe una tabla Delta mínima.
3. Copia `io.delta_*.jar` a `pyspark/jars` y `warmup.py verify` repite la prueba solo con el classpath (`ECOBICI_DELTA_JARS_IN_CLASSPATH=1`, sin `spark.jars.packages`). Se copian `delta-spark_4.1_2.13`, `delta-storage` y `delta-kernel-*`. El resto de lo que resuelve Ivy (hadoop, parquet, log4j, unitycatalog-client, …) no se copia: Spark ya trae sus propias versiones de casi todo y mezclar versiones en el classpath rompe cosas. Escribir, leer, `MERGE`, historial y time travel funcionan así (`tests/spark/`).
4. En ejecución, `spark_jobs/session.py:get_spark` ve `ECOBICI_DELTA_JARS_IN_CLASSPATH=1` y no pide paquetes. `docker-compose.yml` usa `network_mode: none` (el contenedor solo tiene `lo`): si algo necesitara red, las pruebas fallarían.
5. Sin red, el nombre aleatorio del contenedor no está en `/etc/hosts` y la JVM falla con `UnknownHostException` (`JAVA_GATEWAY_EXITED` en PySpark). Por eso el servicio usa `hostname: localhost` y `SPARK_LOCAL_IP=127.0.0.1`.

La imagen pesa 2.17 GB (medido el 2026-10-21, con statsmodels, scipy y pyarrow; antes, ~1.5 GB).

El contexto de build es la raíz del repo, pero `.dockerignore` deja pasar solo `docker/spark/` y `spark_jobs/` (nunca `data/`).

## Comandos

Local (PowerShell, desde la raíz del repo):

```powershell
py -3.13 -m venv .venv
.venv\Scripts\python -m pip install -e ".[dev,azure,functions,trips,forecast]"
.venv\Scripts\python -m pytest -q
.venv\Scripts\python -m ruff check .
```

Contenedor (Docker Desktop encendido):

```powershell
docker compose build spark
docker compose run --rm spark                                # toda la suite, sin red
docker compose run --rm spark python -m pytest -q -m spark   # solo Spark + Delta
```

La regeneración de fixtures desde `data/samples/` es opcional y aparte: ver `tests/fixtures/README.md`.

## En Azure: Databricks serverless

El job semanal corre en cómputo serverless ([infra.md](infra.md)), con el **entorno serverless 5**. Coincide con lo fijado aquí (página del entorno 5, revisada el 2026-11-02):
- **Mismas versiones:** Python 3.12.3, pandas 2.2.3, numpy 2.1.3, pyarrow 21.0.0, scipy 1.15.3 y patsy 1.0.1.
- **Spark:** Databricks Connect 18, la línea de DBR 18 y Spark 4.1.
- **statsmodels:** viene en el entorno ML (0.14.4); el job usa el estándar y la instala con `statsmodels==0.14.4`.
- **Delta:** el entorno no trae `delta-spark`, y no se puede instalar porque depende de PySpark. Delta llega por Spark Connect, y la API `DeltaTable` funciona ahí (prueba de humo del 2026-11-03, [despliegue.md](despliegue.md)).

## Fuentes
- Databricks Runtime 18 LTS (Azure): <https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/18>
- Databricks Runtime 18 LTS for Machine Learning (statsmodels, scipy): <https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/18ml>
- Entorno serverless 5: <https://learn.microsoft.com/en-us/azure/databricks/release-notes/serverless/environment-version/five>
- Versiones y soporte de Databricks Runtime: <https://docs.databricks.com/aws/en/release-notes/runtime/>
- Compatibilidad Delta Lake ↔ Spark: <https://docs.delta.io/latest/releases.html>
- Notas de Delta 4.3.x y 4.4.x (Spark soportado y artefactos): <https://github.com/delta-io/delta/releases>
- Restricciones de pip: <https://pypi.org/project/delta-spark/4.3.1/> y <https://pypi.org/project/pyspark/4.1.1/>
- Imagen base: <https://hub.docker.com/_/eclipse-temurin> (tag `21.0.12.1_1-jre-noble`)
