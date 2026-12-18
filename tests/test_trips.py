"""Formato de los CSV de viajes: encabezado, encoding, perfil y normalización."""
import re
from datetime import datetime

import pytest
from fixture_files import TRIP_FILES, trip_bytes, trip_rows

from ecobici.trips import (
    CANONICAL,
    SchemaError,
    TripsFileError,
    canonical_header,
    date_month,
    double_station_halves,
    normalize_station_id,
    profile_csv,
)

# (archivo, mes, BOM, fin de línea, filas)
PROFILES = [
    ("2021-02.csv", "2021-02", True, "CRLF", 14),
    ("2022-09.csv", "2022-09", True, "CRLF", 11),
    ("2023-01.csv", "2023-01", False, "LF", 19),
    ("2024-08.csv", "2024-08", False, "CRLF", 12),
    ("public_data_web_2026-09.csv", "2026-09", False, "CRLF", 20),
]


@pytest.mark.parametrize("name", TRIP_FILES)
def test_every_header_variant_maps_to_the_canonical_columns(name):
    header, _ = trip_rows(name)
    assert sorted(canonical_header(header)) == sorted(CANONICAL)


def test_unknown_missing_and_repeated_columns_are_errors():
    header, _ = trip_rows("2023-01.csv")
    with pytest.raises(SchemaError, match="columnas no reconocidas: 'Ciclo_Estacion_Llegada'"):
        canonical_header([*header[:6], "Ciclo_Estacion_Llegada", *header[7:]])
    with pytest.raises(SchemaError, match="faltan: Hora_Arribo"):
        canonical_header(header[:8])
    with pytest.raises(SchemaError, match="repetidas: Fecha_Arribo"):
        canonical_header([*header, "Fecha_Arribo"])


@pytest.mark.parametrize(("value", "month"), [
    ("01/09/2026", "2026-09"),
    ("1/2/2021", "2021-02"),
    ("01/09/22", "2022-09"),
    (" 31/12/2022 ", "2022-12"),
    ("NULL", None),
    ("", None),
    ("31/13/2024", None),
])
def test_date_month(value, month):
    assert date_month(value) == month


@pytest.mark.parametrize(("raw", "normalized"), [
    ("1", "001"),
    ("40", "040"),
    ("33", "033"),
    ("040", "040"),
    ("390", "390"),
    ("1000", "1000"),
    ("271-272", "271-272"),
    ("Kiosco Reciclar Fue CE-008", "Kiosco Reciclar Fue CE-008"),
    ("tag 2", "tag 2"),
    (" 98 ", "098"),
    ("NULL", None),
    ("", None),
    (None, None),
])
def test_normalize_station_id(raw, normalized):
    assert normalize_station_id(raw) == normalized


def test_double_station_halves_map_each_half_to_its_double():
    names = ["107-108", "271-272", "001", "264-275", "275", "8-9", None, "Kiosco 150177"]
    assert double_station_halves(names) == {
        "107": "107-108", "108": "107-108",
        "271": "271-272", "272": "271-272",
        "264": "264-275",  # 275 es estación propia en el GBFS: no se toca
        "008": "8-9", "009": "8-9",  # las mitades quedan normalizadas, como los viajes
    }


def test_double_station_halves_skips_a_half_shared_by_two_doubles():
    assert double_station_halves(["100-101", "101-102"]) == {"100": "100-101", "102": "101-102"}


@pytest.mark.parametrize(("name", "month", "bom", "ending", "rows"), PROFILES)
def test_profile(name, month, bom, ending, rows):
    profile = profile_csv(trip_bytes(name))
    assert (profile.bom, profile.line_ending, profile.rows, profile.malformed_rows) == (
        bom, ending, rows, 0)
    assert profile.arrival_months == {month: rows}
    assert profile.columns == trip_rows(name)[0]


def test_profile_counts_pickups_from_previous_months_and_missing_dates():
    profile = profile_csv(trip_bytes("2021-02.csv"))
    assert profile.pickup_months == {"2021-01": 2, "2021-02": 10, "sin_fecha": 2}


def test_profile_counts_rows_with_another_number_of_fields():
    data = trip_bytes("2023-01.csv") + b"M,30,1000099,150,01/01/2023,10:00:00,040\n"
    profile = profile_csv(data)
    assert (profile.rows, profile.malformed_rows) == (20, 1)


def test_profile_rejects_other_encodings_and_empty_files():
    latin1 = "Genero_Usuario,Edad_Usuario,Bici,Ciclo_Estacion_Retiro,Fecha_Retiro,Hora_Retiro," \
             "Ciclo_Estacion_Arribo,Fecha_Arribo,Hora_Arribo\nM,30,1,Estación,01/01/2023," \
             "10:00:00,040,01/01/2023,10:05:00\n"
    with pytest.raises(TripsFileError, match="no es UTF-8"):
        profile_csv(latin1.encode("cp1252"))
    with pytest.raises(TripsFileError, match="archivo vacío"):
        profile_csv(b"")


# --- normalización con pandas ---------------------------------------------------------

pd = pytest.importorskip("pandas")
from ecobici.trips import read_trips  # noqa: E402

COLUMNS = ["gender", "age", "bike_id", "pickup_station", "pickup_at", "dropoff_station",
           "dropoff_at"]


def ts(text: str) -> pd.Timestamp:
    return pd.Timestamp(datetime.strptime(text, "%Y-%m-%d %H:%M:%S"))


@pytest.mark.parametrize("name", TRIP_FILES)
def test_read_trips_columns_types_and_rows(name):
    df = read_trips(trip_bytes(name))
    assert list(df.columns) == COLUMNS
    assert len(df) == len(trip_rows(name)[1])
    assert str(df["age"].dtype) == "Int64"
    assert str(df["pickup_at"].dtype) == str(df["dropoff_at"].dtype) == "datetime64[ns]"
    assert all(str(df[c].dtype) == "string" for c in ("gender", "bike_id", "pickup_station",
                                                      "dropoff_station"))


def test_read_trips_2021_02_pads_ids_and_keeps_the_arrival_of_null_rows():
    raw_rows = trip_rows("2021-02.csv")[1]
    df = read_trips(trip_bytes("2021-02.csv"))
    first = df.iloc[0]
    assert (first.pickup_station, first.dropoff_station) == ("390", "315")
    assert first.pickup_at == ts("2021-02-01 08:04:49")  # hora de un dígito: 8:04:49
    short = [(i, r[3]) for i, r in enumerate(raw_rows) if r[3].isdigit() and len(r[3]) < 3]
    assert {len(raw) for _, raw in short} == {1, 2}
    assert all(df.pickup_station.iloc[i] == raw.zfill(3) for i, raw in short)
    null_rows = df[df.pickup_station.isna()]
    assert len(null_rows) == 2
    assert null_rows[["gender", "age", "bike_id", "pickup_at"]].isna().all().all()
    assert null_rows.dropoff_at.notna().all() and null_rows.dropoff_station.notna().all()


def test_read_trips_2022_09_short_years_and_lost_hours():
    raw_rows = trip_rows("2022-09.csv")[1]
    df = read_trips(trip_bytes("2022-09.csv"))
    assert df.iloc[0].pickup_at == ts("2022-08-31 23:55:30")
    assert df.iloc[0].dropoff_at == ts("2022-09-01 00:00:27")
    no_hour = [re.fullmatch(r"\d{2}:\d{2}\.\d", r[8]) is not None for r in raw_rows]
    assert sum(no_hour) >= 2
    assert df.dropoff_at.isna().tolist() == no_hour  # sin la hora del día no hay timestamp
    assert {"001", "098"} <= set(df.pickup_station.dropna())


def test_read_trips_2023_01_drops_fractions_and_keeps_text_ids():
    df = read_trips(trip_bytes("2023-01.csv"))
    assert df.iloc[0].pickup_at == ts("2022-12-31 23:58:00")  # 23:58:00.7540
    stations = set(df.pickup_station.dropna()) | set(df.dropoff_station.dropna())
    assert {"033", "040", "1000", "Kiosco Reciclar Fue CE-008",
            "kiosco Buscar (tal vez CE-009)"} <= stations
    assert "33" not in stations
    assert any(re.fullmatch(r"\d{3}-\d{3}", s) for s in stations)


def test_read_trips_2024_08_strips_quotes():
    df = read_trips(trip_bytes("2024-08.csv"))
    first = df.iloc[0]
    assert (first.gender, first.pickup_station, first.dropoff_station) == ("M", "017", "061")
    assert first.pickup_at == ts("2024-07-31 23:53:06")
    assert "tag 2" in set(df.dropoff_station.dropna())
    assert "?" in set(df.gender.dropna()) and df.gender.isna().sum() == 1  # "NULL"


def test_read_trips_2026_09_decimal_and_empty_ages():
    raw_ages = [r[1] for r in trip_rows("public_data_web_2026-09.csv")[1]]
    df = read_trips(trip_bytes("public_data_web_2026-09.csv"))
    assert raw_ages[0] == "30.0" and df.age.iloc[0] == 30
    assert df.age.isna().tolist() == [a == "" for a in raw_ages]


def test_read_trips_rejects_unknown_columns():
    data = trip_bytes("2023-01.csv").replace(b"Hora_Arribo", b"Hora_Llegada", 1)
    with pytest.raises(SchemaError, match="Hora_Llegada"):
        read_trips(data)
