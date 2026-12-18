"""Reutilización del pronóstico cuando la demanda y la configuración coinciden."""
from __future__ import annotations

import hashlib
import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.gold import gold_path
from spark_jobs.run_state import code_fingerprint, read_state, table_identity, write_state

STATE_TABLE = "forecast_run_state"
# El código que decide el pronóstico: si no cambia, una wheel nueva no obliga a reentrenar.
FORECAST_CODE = ("ecobici.forecasting", "spark_jobs.forecast", "spark_jobs.forecast_cache")
# Estados de 0.1.4: su firma (formato 1) llevaba la versión del paquete. De 0.1.4 a 0.1.5 no
# cambió el ajuste de modelos (ecobici.forecasting y make_forecaster, git diff 94126da): ese
# estado se acepta y se vuelve a publicar con el formato 2, sin reentrenar.
LEGACY_PACKAGES = ("0.1.4",)

__all__ = ["FORECAST_CODE", "LEGACY_PACKAGES", "STATE_TABLE", "cached_by_sources",
           "cached_summary", "forecast_code", "input_signature", "input_signatures",
           "save_summary", "table_identity"]


def forecast_code() -> str:
    return code_fingerprint(FORECAST_CODE)


def _digest(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def input_signatures(data: DataFrame, settings: dict) -> tuple[str, tuple[str, ...]]:
    """La huella de contenido y las de formato anterior (LEGACY_PACKAGES), en una pasada.

    Independiente del orden y las particiones de Gold. Dos hashes por fila se suman en
    decimal para evitar desbordamiento de long. Se incluyen cantidad, extremos, esquema,
    configuración del entrenamiento y el código de Forecast.
    """
    columns = sorted(data.columns)
    hashed = data.select(F.xxhash64(*columns).alias("a"),
                         F.xxhash64(F.lit("forecast"), *columns).alias("b"))
    stats = hashed.agg(
        F.count("*").alias("rows"),
        *[agg(F.col(c).cast("decimal(38,0)")).alias(f"{c}_{name}")
          for c in ("a", "b") for name, agg in
          (("sum", F.sum), ("min", F.min), ("max", F.max))]).first().asDict()
    common = {"spark": data.sparkSession.version,
              "schema": [(f.name, f.dataType.simpleString()) for f in data.schema],
              "settings": settings, "data": stats}
    current = _digest({"format": 2, "code": forecast_code(), **common})
    legacy = tuple(_digest({"format": 1, "package": v, **common}) for v in LEGACY_PACKAGES)
    return current, legacy


def input_signature(data: DataFrame, settings: dict) -> str:
    return input_signatures(data, settings)[0]


def _usable(spark: SparkSession, lake: str, summary: dict, expected: dict,
            tables: tuple[str, ...]) -> dict | None:
    """El resumen, si está completo y las salidas siguen siendo las que se publicaron."""
    if not {"run_at", "next", "model_seconds", "failed_forecasts"} <= summary.keys():
        return None
    if summary["failed_forecasts"] or set(expected) != set(tables):
        return None
    current = {n: table_identity(spark, gold_path(lake, n)) for n in tables}
    if any(v is None for v in current.values()) or current != expected:
        return None
    if "metrics_all" in summary:
        summary["metrics_all"] = [tuple(row) for row in summary["metrics_all"]]
    return summary


def cached_summary(spark: SparkSession, lake: str, signature: str,
                   tables: tuple[str, ...], legacy: tuple[str, ...] = ()) -> dict | None:
    """El resumen guardado si la firma coincide. Una firma de `legacy` solo vale para un
    estado sin `code`, es decir, publicado por un paquete de LEGACY_PACKAGES."""
    state = read_state(spark, gold_path(lake, STATE_TABLE))
    if state is None:
        return None
    if state.signature != signature and not (
            state.signature in legacy and "code" not in state.summary):
        return None
    return _usable(spark, lake, state.summary, state.outputs, tables)


def cached_by_sources(spark: SparkSession, lake: str, sources: dict, settings: dict,
                      tables: tuple[str, ...]) -> tuple[str, dict] | None:
    """La comprobación barata: mismas tablas de demanda (identidad y versión), mismos
    parámetros y mismo código de Forecast que la última corrida. No lee las series.

    Gold solo reescribe la demanda cuando cambian los viajes o las estaciones; si no la tocó,
    las versiones coinciden y no hace falta la firma de contenido.
    """
    state = read_state(spark, gold_path(lake, STATE_TABLE))
    if state is None:
        return None
    s = state.summary
    if (s.get("source_versions") != sources or s.get("settings") != settings
            or s.get("code") != forecast_code()):
        return None
    summary = _usable(spark, lake, s, state.outputs, tables)
    return None if summary is None else (state.signature, summary)


def save_summary(spark: SparkSession, lake: str, signature: str,
                 summary: dict, tables: tuple[str, ...]) -> None:
    """Publica el marcador al terminar las escrituras y el mantenimiento."""
    if summary["failed_forecasts"]:
        return
    outputs = {n: table_identity(spark, gold_path(lake, n)) for n in tables}
    write_state(spark, gold_path(lake, STATE_TABLE), signature, summary, outputs)
