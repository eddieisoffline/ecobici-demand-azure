"""Formato de los CSV de viajes: encabezados, encoding y reglas de normalización.

La validación (`canonical_header`, `profile_csv`) usa solo la biblioteca estándar: corre
en la ingesta, en local y en la Function. `read_trips` usa pandas (extra `trips`) y
fija las reglas que silver repite en Spark. Detalle: docs/reglas_viajes.md.
"""
from __future__ import annotations

import csv
import io
import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd

GENDER = "Genero_Usuario"
AGE = "Edad_Usuario"
BIKE = "Bici"
PICKUP_STATION = "Ciclo_Estacion_Retiro"
PICKUP_DATE = "Fecha_Retiro"
PICKUP_TIME = "Hora_Retiro"
DROPOFF_STATION = "Ciclo_Estacion_Arribo"
DROPOFF_DATE = "Fecha_Arribo"
DROPOFF_TIME = "Hora_Arribo"
CANONICAL = (GENDER, AGE, BIKE, PICKUP_STATION, PICKUP_DATE, PICKUP_TIME,
             DROPOFF_STATION, DROPOFF_DATE, DROPOFF_TIME)

# Variantes medidas en los 51 meses desde 2022-07 (encuesta del 2026-10-16).
COLUMN_ALIASES = {
    # 2022-08 a 2026-09
    "Ciclo_EstacionArribo": DROPOFF_STATION,
    "Fecha Arribo": DROPOFF_DATE,
    # 2022-09
    "Genero_usuario": GENDER,
    "Edad_usuario": AGE,
    "CE_retiro": PICKUP_STATION,
    "Fecha_retiro": PICKUP_DATE,
    "Hora_retiro": PICKUP_TIME,
    "CE_arribo": DROPOFF_STATION,
    "Fecha_arribo": DROPOFF_DATE,
    "Hora_arribo": DROPOFF_TIME,
}

NULL = "NULL"
BOM = b"\xef\xbb\xbf"
NO_DATE = "sin_fecha"
DATE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4}|\d{2})$")
DOUBLE_STATION = re.compile(r"^(\d+)-(\d+)$")  # short_name de una estación doble: 271-272
NEW_SYSTEM_FROM = "2022-07"  # ECOBICI cambió de sistema el 2022-06-19: lo anterior no entra


class TripsFileError(ValueError):
    """El archivo no se puede aceptar como CSV de viajes."""


class SchemaError(TripsFileError):
    """Encabezado con columnas desconocidas, faltantes o repetidas."""


def canonical_header(header: list[str]) -> list[str]:
    """Los nombres canónicos del encabezado, en el orden del archivo."""
    names = [COLUMN_ALIASES.get(h.strip(), h.strip()) for h in header]
    unknown = [h for h, n in zip(header, names, strict=True) if n not in CANONICAL]
    missing = [c for c in CANONICAL if c not in names]
    repeated = sorted({n for n in names if names.count(n) > 1})
    problems = []
    if unknown:
        problems.append("columnas no reconocidas: " + ", ".join(repr(h) for h in unknown))
    if missing:
        problems.append("faltan: " + ", ".join(missing))
    if repeated:
        problems.append("repetidas: " + ", ".join(repeated))
    if problems:
        raise SchemaError("; ".join(problems))
    return names


def date_month(value: str) -> str | None:
    """AAAA-MM de una fecha dd/mm/aaaa o dd/mm/aa (2022-09 trae año de 2 dígitos)."""
    m = DATE.match(value.strip())
    if not m or not 1 <= int(m.group(2)) <= 12:
        return None
    year = m.group(3) if len(m.group(3)) == 4 else f"20{m.group(3)}"
    return f"{year}-{int(m.group(2)):02d}"


@dataclass(frozen=True)
class CsvProfile:
    bom: bool
    line_ending: str              # CRLF, LF o mixto
    columns: list[str]            # encabezado original
    rows: int
    malformed_rows: int           # con un número de campos distinto al del encabezado
    arrival_months: dict[str, int]
    pickup_months: dict[str, int]


def _line_ending(data: bytes) -> str:
    lf, crlf = data.count(b"\n"), data.count(b"\r\n")
    if lf == 0:
        return "ninguno"
    return "CRLF" if crlf == lf else "LF" if crlf == 0 else "mixto"


def profile_csv(data: bytes) -> CsvProfile:
    """Lee el CSV una vez, en streaming: encabezado, filas y meses de llegada y de retiro.

    Exige UTF-8 (con o sin BOM) y un encabezado reconocido; si no, `TripsFileError`.
    """
    bom = data.startswith(BOM)
    stream = io.TextIOWrapper(
        io.BytesIO(data), encoding="utf-8-sig" if bom else "utf-8", newline=""
    )
    try:
        reader = csv.reader(stream)
        header = next(reader, None)
        if header is None:
            raise TripsFileError("archivo vacío")
        names = canonical_header(header)
        i_arrival, i_pickup = names.index(DROPOFF_DATE), names.index(PICKUP_DATE)
        arrivals: Counter[str] = Counter()
        pickups: Counter[str] = Counter()
        rows = malformed = 0
        for row in reader:
            if not row:
                continue
            rows += 1
            if len(row) != len(names):
                malformed += 1
                continue
            arrivals[date_month(row[i_arrival]) or NO_DATE] += 1
            pickups[date_month(row[i_pickup]) or NO_DATE] += 1
    except UnicodeDecodeError as exc:
        raise TripsFileError(f"no es UTF-8: {exc}") from None
    except csv.Error as exc:
        raise TripsFileError(f"CSV inválido: {exc}") from None
    return CsvProfile(
        bom=bom,
        line_ending=_line_ending(data),
        columns=header,
        rows=rows,
        malformed_rows=malformed,
        arrival_months=dict(sorted(arrivals.items())),
        pickup_months=dict(sorted(pickups.items())),
    )


def normalize_station_id(value: str | None) -> str | None:
    """IDs numéricos de 1 o 2 dígitos a 3 (`40` → `040`); el resto, tal cual.

    `390`, `1000`, las estaciones dobles (`271-272`) y los kioscos de texto no cambian.
    `NULL` y vacío son nulo.
    """
    if value is None:
        return None
    v = value.strip()
    if v in ("", NULL):
        return None
    if len(v) < 3 and v.isascii() and v.isdigit():
        return v.zfill(3)
    return v


def double_station_halves(short_names: Iterable[str]) -> dict[str, str]:
    """Mitad de una estación doble → su ID doble (`271` → `271-272`), ya normalizados.

    De 2022-07 a 2022-09 los viajes usan las mitades, y desde 2022-10 el ID doble del GBFS
    (docs/reglas_viajes.md). Una mitad que también es estación propia en el GBFS, o que
    aparece en dos dobles, no se convierte.
    """
    names = {n for n in short_names if n}
    candidates: dict[str, set[str]] = {}
    for name in names:
        m = DOUBLE_STATION.match(name)
        if m:
            for part in m.groups():
                candidates.setdefault(normalize_station_id(part), set()).add(name)
    return {part: next(iter(doubles)) for part, doubles in sorted(candidates.items())
            if len(doubles) == 1 and part not in names}


def read_trips(data: bytes) -> pd.DataFrame:
    """El CSV normalizado: una fila por viaje, columnas en inglés y tipos fijos.

    Columnas: gender, age (Int64), bike_id, pickup_station, pickup_at, dropoff_station,
    dropoff_at. Las horas son locales de CDMX sin zona horaria y sin fracción de segundo.
    Una fecha u hora que no se puede leer (p. ej. `47:14.4`, sin hora) queda nula.
    """
    import pandas as pd

    raw = pd.read_csv(
        io.BytesIO(data), dtype=str, keep_default_na=False, encoding="utf-8-sig"
    )
    raw.columns = canonical_header(list(raw.columns))
    raw = raw.fillna("")  # filas cortas

    def text(column: str) -> pd.Series:
        s = raw[column].str.strip()
        return s.mask(s.isin(["", NULL])).astype("string")

    def age() -> pd.Series:
        number = pd.to_numeric(text(AGE), errors="coerce")
        return number.where(number == number.round()).astype("Int64")

    def station(column: str) -> pd.Series:
        return raw[column].map(normalize_station_id).astype("string")

    def timestamp(day_column: str, time_column: str) -> pd.Series:
        day = raw[day_column].str.strip().str.replace(
            r"^(\d{1,2}/\d{1,2}/)(\d{2})$", r"\g<1>20\2", regex=True
        )
        clock = raw[time_column].str.strip().str.partition(".")[0]
        return pd.to_datetime(day + " " + clock, format="%d/%m/%Y %H:%M:%S", errors="coerce")

    return pd.DataFrame({
        "gender": text(GENDER),
        "age": age(),
        "bike_id": text(BIKE),
        "pickup_station": station(PICKUP_STATION),
        "pickup_at": timestamp(PICKUP_DATE, PICKUP_TIME),
        "dropoff_station": station(DROPOFF_STATION),
        "dropoff_at": timestamp(DROPOFF_DATE, DROPOFF_TIME),
    })
