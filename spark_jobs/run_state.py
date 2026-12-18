"""Estado de una corrida para saltarse trabajo repetido (gold y forecast).

Una tabla Delta de una fila con la firma de las entradas, el resumen de la corrida y la
identidad de cada salida. Se publica al terminar las escrituras y el mantenimiento; una
corrida interrumpida deja salidas con otra identidad y el estado deja de valer.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
from dataclasses import dataclass
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

COLUMNS = {"signature", "summary_json", "outputs_json"}


@dataclass(frozen=True)
class State:
    signature: str
    summary: dict
    outputs: dict


def code_fingerprint(modules: tuple[str, ...]) -> str:
    """Huella del código fuente de los módulos que deciden un resultado.

    Sustituye a la versión del paquete: una wheel nueva por un cambio en otro paso (p. ej.
    Risk) no obliga a recalcular gold ni a reentrenar Forecast.
    """
    digest = hashlib.sha256()
    for name in modules:
        digest.update(name.encode())
        digest.update(Path(importlib.util.find_spec(name).origin).read_bytes())
    return digest.hexdigest()[:16]


def table_identity(spark: SparkSession, path: str) -> dict | None:
    """Identidad y versión para detectar resultados reemplazados o modificados."""
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    table = DeltaTable.forPath(spark, path)
    return {"id": table.detail().select("id").first()[0],
            "version": table.history(1).select("version").first()[0]}


def read_state(spark: SparkSession, path: str) -> State | None:
    """El estado publicado, o None si no existe o no tiene la forma esperada."""
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    state = spark.read.format("delta").load(path)
    if set(state.columns) != COLUMNS:
        return None
    rows = state.take(2)
    if len(rows) != 1:
        return None
    try:
        summary = json.loads(rows[0].summary_json)
        outputs = json.loads(rows[0].outputs_json)
    except (ValueError, TypeError):
        return None
    if not isinstance(summary, dict) or not isinstance(outputs, dict):
        return None
    return State(rows[0].signature, summary, outputs)


def write_state(spark: SparkSession, path: str, signature: str, summary: dict,
                outputs: dict) -> None:
    row = (signature, json.dumps(summary, default=str), json.dumps(outputs, sort_keys=True))
    spark.createDataFrame([row], "signature string, summary_json string, outputs_json string") \
        .write.format("delta").mode("overwrite").option("overwriteSchema", True).save(path)
