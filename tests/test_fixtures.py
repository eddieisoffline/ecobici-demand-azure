"""Los fixtures cubren a propósito la deriva de esquema real (ver tests/fixtures/README.md).

Estas pruebas leen los fixtures tal cual, sin el código del generador: si alguien
regenera con otras muestras y se pierde un caso, falla aquí.
"""
import os
import re
from datetime import datetime
from pathlib import Path

import pytest
from fixture_files import (
    CATALOG_HTML,
    FIXTURES,
    GBFS_FILES,
    STATION_KEYS,
    TRIP_FILES,
    gbfs,
    trip_bytes,
    trip_rows,
)

GENERO, EDAD, BICI, RETIRO, F_RETIRO, H_RETIRO, ARRIBO, F_ARRIBO, H_ARRIBO = range(9)
COMPOUND = re.compile(r"^\d{3}-\d{3}$")


def ts(day: str, time: str) -> datetime | None:
    if "NULL" in (day, time):
        return None
    return datetime.strptime(f"{day} {time.split('.')[0]}", "%d/%m/%Y %H:%M:%S")


def duration_s(row: list[str]) -> float | None:
    start, end = ts(row[F_RETIRO], row[H_RETIRO]), ts(row[F_ARRIBO], row[H_ARRIBO])
    return None if start is None or end is None else (end - start).total_seconds()


def test_2021_02_has_bom_crlf_and_old_column_names():
    raw = trip_bytes("2021-02.csv")
    assert raw.startswith(b"\xef\xbb\xbfGenero_Usuario,")
    assert raw.count(b"\n") == raw.count(b"\r\n")
    header, _ = trip_rows("2021-02.csv")
    assert header[ARRIBO] == "Ciclo_Estacion_Arribo" and header[F_ARRIBO] == "Fecha_Arribo"


def test_2023_01_has_lf_and_quoted_header_with_space():
    raw = trip_bytes("2023-01.csv")
    assert b"\r\n" not in raw and not raw.startswith(b"\xef\xbb\xbf")
    assert raw.splitlines()[0].endswith(b'Ciclo_EstacionArribo,"Fecha Arribo",Hora_Arribo')


def test_2022_09_has_bom_and_its_own_column_names():
    raw = trip_bytes("2022-09.csv")
    assert raw.startswith(b"\xef\xbb\xbfGenero_usuario,Edad_usuario,Bici,CE_retiro,")
    assert raw.count(b"\n") == raw.count(b"\r\n")
    header, _ = trip_rows("2022-09.csv")
    assert header[ARRIBO] == "CE_arribo" and header[F_ARRIBO] == "Fecha_arribo"


def test_2024_08_quotes_every_value_but_the_bike():
    lines = trip_bytes("2024-08.csv").splitlines()
    assert lines[0].startswith(b'"Genero_Usuario","Edad_Usuario","Bici","Ciclo_Estacion_Retiro"')
    assert all(re.match(rb'^"[^"]*","[^"]*",\d+,"', line) for line in lines[1:])


def test_2026_09_has_crlf_and_mixed_column_names():
    raw = trip_bytes("public_data_web_2026-09.csv")
    assert raw.count(b"\n") == raw.count(b"\r\n") and not raw.startswith(b"\xef\xbb\xbf")
    header, _ = trip_rows("public_data_web_2026-09.csv")
    assert header[ARRIBO] == "Ciclo_EstacionArribo" and header[F_ARRIBO] == "Fecha_Arribo"


def stations(row):
    return (row[RETIRO], row[ARRIBO])


M2026 = "public_data_web_2026-09.csv"
CASES = [
    ("2022-09.csv", "fecha con año de 2 dígitos",
     lambda r: re.fullmatch(r"\d{2}/\d{2}/\d{2}", r[F_ARRIBO]) is not None),
    ("2022-09.csv", "hora sin la hora del día (MM:SS.f) en retiro y arribo",
     lambda r: all(re.fullmatch(r"\d{2}:\d{2}\.\d", r[i]) for i in (H_RETIRO, H_ARRIBO))),
    ("2022-09.csv", "hora completa H:MM:SS",
     lambda r: re.fullmatch(r"\d:\d{2}:\d{2}", r[H_ARRIBO])),
    ("2022-09.csv", "ID de 1 dígito", lambda r: len(r[RETIRO]) == 1),
    ("2022-09.csv", "NULL en el retiro con arribo presente",
     lambda r: r[:H_RETIRO + 1] == ["NULL"] * 6 and r[ARRIBO].isdigit()),
    ("2022-09.csv", "ID 1000", lambda r: "1000" in stations(r)),
    ("2024-08.csv", "género ?", lambda r: r[GENERO] == "?"),
    ("2024-08.csv", "género y edad NULL", lambda r: r[GENERO] == r[EDAD] == "NULL"),
    ("2024-08.csv", "ID de texto 'tag 2'", lambda r: "tag 2" in stations(r)),
    ("2024-08.csv", "ID compuesto", lambda r: any(COMPOUND.match(s) for s in stations(r))),
    ("2024-08.csv", "retiro antes del 31/07/2024",
     lambda r: ts(r[F_RETIRO], r[H_RETIRO]) < datetime(2024, 7, 31)),
    ("2021-02.csv", "ID de 1 dígito", lambda r: len(r[RETIRO]) == 1 or len(r[ARRIBO]) == 1),
    ("2021-02.csv", "ID de 2 dígitos", lambda r: len(r[RETIRO]) == 2 or len(r[ARRIBO]) == 2),
    ("2021-02.csv", "género vacío", lambda r: r[GENERO] == ""),
    ("2021-02.csv", "NULL en el retiro con arribo presente",
     lambda r: r[:H_RETIRO + 1] == ["NULL"] * 6 and r[ARRIBO].isdigit()),
    ("2021-02.csv", "más de 24 h", lambda r: (duration_s(r) or 0) > 86_400),
    ("2021-02.csv", "retiro del mes anterior", lambda r: r[F_RETIRO].endswith("/01/2021")),
    ("2021-02.csv", "mismo origen y destino", lambda r: r[RETIRO] == r[ARRIBO]),
    ("2023-01.csv", "hora con fracción de 4 dígitos",
     lambda r: re.fullmatch(r"\d{2}:\d{2}:\d{2}\.\d{4}", r[H_RETIRO]) is not None),
    ("2023-01.csv", "ID con cero a la izquierda", lambda r: "040" in stations(r)),
    ("2023-01.csv", "ID 33 sin cero", lambda r: "33" in stations(r)),
    ("2023-01.csv", "ID compuesto", lambda r: any(COMPOUND.match(s) for s in stations(r))),
    ("2023-01.csv", "ID 1000", lambda r: "1000" in stations(r)),
    ("2023-01.csv", "kiosco CE-008", lambda r: "Kiosco Reciclar Fue CE-008" in stations(r)),
    ("2023-01.csv", "kiosco CE-009", lambda r: "kiosco Buscar (tal vez CE-009)" in stations(r)),
    ("2023-01.csv", "género NULL", lambda r: r[GENERO] == "NULL"),
    ("2023-01.csv", "menos de 1 min", lambda r: 0 <= (duration_s(r) or 60) < 60),
    ("2023-01.csv", "más de 24 h", lambda r: (duration_s(r) or 0) > 86_400),
    ("2023-01.csv", "retiro antes del 31/12/2022",
     lambda r: ts(r[F_RETIRO], r[H_RETIRO]) < datetime(2022, 12, 31)),
    (M2026, "género ?", lambda r: r[GENERO] == "?"),
    (M2026, "edad decimal", lambda r: r[EDAD].endswith(".0")),
    (M2026, "edad vacía", lambda r: r[EDAD] == ""),
    (M2026, "ID compuesto en el retiro", lambda r: COMPOUND.match(r[RETIRO])),
    (M2026, "ID compuesto en el arribo", lambda r: COMPOUND.match(r[ARRIBO])),
    (M2026, "menos de 1 min", lambda r: 0 <= (duration_s(r) or 60) < 60),
    (M2026, "más de 24 h", lambda r: (duration_s(r) or 0) > 86_400),
    (M2026, "retiro del 31/08", lambda r: r[F_RETIRO] == "31/08/2026"),
    (M2026, "retiro de un mes anterior que no es el último día",
     lambda r: ts(r[F_RETIRO], r[H_RETIRO]) < datetime(2026, 8, 31)),
    (M2026, "mismo origen y destino", lambda r: r[RETIRO] == r[ARRIBO]),
]


@pytest.mark.parametrize(("name", "case", "pred"), CASES, ids=[f"{n}:{c}" for n, c, _ in CASES])
def test_trip_case_present(name, case, pred):
    _, rows = trip_rows(name)
    assert any(pred(r) for r in rows), f"{name}: falta el caso '{case}'"


@pytest.mark.parametrize("name", TRIP_FILES)
def test_personal_columns_are_synthetic(name):
    """Bici = 10^(ancho-1) + número de fila; edad de un conjunto fijo; NULL y vacío intactos."""
    _, rows = trip_rows(name)
    for k, row in enumerate(rows, start=1):
        assert row[GENERO] in {"M", "F", "O", "?", "", "NULL"}
        assert row[EDAD] in {"", "NULL"} or float(row[EDAD]) in {25, 30, 35, 40}
        bike = row[BICI]
        assert bike == "NULL" or int(bike) == 10 ** (len(bike) - 1) + k


def test_every_row_has_nine_fields():
    for name in TRIP_FILES:
        header, rows = trip_rows(name)
        assert len(header) == 9 and all(len(r) == 9 for r in rows), name


def capacities() -> dict[str, int]:
    info = gbfs("station_information.json")["data"]["stations"]
    return {s["station_id"]: s["capacity"] for s in info}


def status(i: int) -> list[dict]:
    return gbfs(f"station_status_{i}.json")["data"]["stations"]


@pytest.mark.parametrize("i", [1, 2])
def test_gbfs_capacity_identity(i):
    cap = capacities()
    for s in status(i):
        total = (s["num_bikes_available"] + s["num_bikes_disabled"]
                 + s["num_docks_available"] + s["num_docks_disabled"])
        assert total == cap[s["station_id"]], s["station_id"]


def test_gbfs_same_stations_in_every_feed_and_snapshots_apart():
    ids = set(capacities())
    assert {s["station_id"] for s in status(1)} == ids == {s["station_id"] for s in status(2)}
    first, second = (gbfs(f"station_status_{i}.json")["last_updated"] for i in (1, 2))
    assert second - first >= 300


def test_gbfs_cases_present():
    s1 = status(1)
    updated = gbfs("station_status_1.json")["last_updated"]
    bikes_2 = {s["station_id"]: s["num_bikes_available"] for s in status(2)}
    assert any(s["num_bikes_available"] == 0 and s["is_renting"] == 1 for s in s1)
    assert any(s["num_docks_available"] == 0 and s["is_returning"] == 1 for s in s1)
    assert any(s["is_renting"] == 0 for s in s1)
    assert any(updated - s["last_reported"] > 3600 for s in s1)
    assert any(s["num_bikes_disabled"] > 0 and s["num_docks_disabled"] > 0 for s in s1)
    assert any(bikes_2[s["station_id"]] != s["num_bikes_available"] for s in s1)


def test_gbfs_has_false_join_pair_and_compound_short_name():
    """Unir por station_id en vez de short_name da coincidencias falsas: el fixture trae un par."""
    info = gbfs("station_information.json")["data"]["stations"]
    by_short = {s["short_name"]: s["station_id"] for s in info}
    assert any(by_short.get(s["station_id"], s["station_id"]) != s["station_id"] for s in info)
    _, trips = trip_rows("public_data_web_2026-09.csv")
    trip_ids = {x for r in trips for x in stations(r)}
    assert any(COMPOUND.match(sn) and sn in trip_ids for sn in by_short)
    assert trip_ids - set(by_short), "también debe haber IDs de viaje sin estación en el fixture"


def test_gbfs_system_information_declares_no_license():
    info = gbfs("system_information.json")["data"]
    assert info["license_url"] == "" and info["timezone"] == "GMT-06:00"


def test_fixtures_stay_small():
    size = sum(p.stat().st_size for p in FIXTURES.rglob("*") if p.is_file() and p.suffix != ".md")
    assert size < 50 * 1024


SAMPLES = Path(__file__).parents[1] / "data" / "samples"


@pytest.mark.skipif(
    os.getenv("ECOBICI_REGEN_FIXTURES") != "1",
    reason="opcional (~40 s, necesita data/samples/): ECOBICI_REGEN_FIXTURES=1",
)
def test_regeneration_is_identical(tmp_path):
    from tools.make_fixtures import main

    main(["--samples", str(SAMPLES), "--out", str(tmp_path)])
    for name in TRIP_FILES:
        assert (tmp_path / "trips" / name).read_bytes() == trip_bytes(name), name
    for name in GBFS_FILES:
        expected = (FIXTURES / "gbfs" / name).read_bytes()
        assert (tmp_path / "gbfs" / name).read_bytes() == expected, name
    assert (tmp_path / "catalog" / CATALOG_HTML.name).read_bytes() == CATALOG_HTML.read_bytes()
    assert (tmp_path / "gbfs" / STATION_KEYS.name).read_bytes() == STATION_KEYS.read_bytes()
