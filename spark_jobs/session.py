"""Sesión de Spark con Delta Lake: local (contenedor de docker/spark) o la de Databricks.

En Databricks la sesión la crea el runtime (serverless usa Spark Connect y no admite la
configuración local), así que `get_spark` la reutiliza y `stop_spark` no la detiene.
"""
from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}
LOCAL_CONF = {
    "spark.sql.shuffle.partitions": "2",
    # Delta reconstruye el estado de una tabla con 50 particiones por defecto; en local[2]
    # con tablas chicas eso solo agrega tareas vacías.
    "spark.databricks.delta.snapshotPartitions": "2",
    # VACUUM reparte el listado de archivos en 10,000 tareas por defecto: en local[2], de 21 a
    # 31 s por tabla chica, contra 1.2 s con 8 (medido el 2026-10-21).
    "spark.sql.sources.parallelPartitionDiscovery.parallelism": "8",
    "spark.ui.enabled": "false",
    # Explícita para no depender de la zona del contenedor. La conversión a
    # America/Mexico_City de los viajes se decide en silver.
    "spark.sql.session.timeZone": "UTC",
}


def on_databricks() -> bool:
    """¿Corre dentro de Databricks? El runtime define DATABRICKS_RUNTIME_VERSION."""
    return bool(os.getenv("DATABRICKS_RUNTIME_VERSION"))


def get_spark(app_name: str = "ecobici", extra_conf: dict[str, str] | None = None) -> SparkSession:
    from pyspark.sql import SparkSession

    if on_databricks():
        # Serverless solo admite algunas propiedades; la zona de la sesión es una de ellas
        # (docs/infra.md). El resto de LOCAL_CONF y extra_conf es para local[2].
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", LOCAL_CONF["spark.sql.session.timeZone"])
        return spark
    builder = SparkSession.builder.master("local[2]").appName(app_name)
    for key, value in {**DELTA_CONF, **LOCAL_CONF, **(extra_conf or {})}.items():
        builder = builder.config(key, value)
    if os.getenv("ECOBICI_DELTA_JARS_IN_CLASSPATH") == "1":
        # En la imagen los jars de Delta ya están en pyspark/jars: no hace falta red.
        return builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()


def stop_spark(spark: SparkSession) -> None:
    """Detiene la sesión local; la de Databricks la administra el runtime."""
    if not on_databricks():
        spark.stop()


def fail_on_error(code: int) -> int:
    """El código de salida de un `main()`, también para Databricks.

    Una `python_wheel_task` llama a la función de entrada y no usa lo que devuelve: con
    `return 1`, la prueba de humo del 2026-11-03 quedó en SUCCESS con un chequeo fallido.
    Un código distinto de 0 se vuelve SystemExit para que la tarea falle.
    """
    if code:
        raise SystemExit(code)
    return code
