"""Rutas y lectores de los fixtures de tests/fixtures/ (ver su README)."""
import csv
import json
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures"
TRIP_FILES = (
    "2021-02.csv", "2022-09.csv", "2023-01.csv", "2024-08.csv", "public_data_web_2026-09.csv"
)
CATALOG_HTML = FIXTURES / "catalog" / "open-data.html"
GBFS_FILES = (
    "gbfs.json",
    "system_information.json",
    "station_information.json",
    "station_status_1.json",
    "station_status_2.json",
)


def trip_bytes(name: str) -> bytes:
    return (FIXTURES / "trips" / name).read_bytes()


def trip_rows(name: str) -> tuple[list[str], list[list[str]]]:
    """Encabezado y filas de un fixture de viajes, sin normalizar nada."""
    text = trip_bytes(name).decode("utf-8-sig")
    rows = list(csv.reader(text.splitlines()))
    return rows[0], rows[1:]


def catalog_html() -> str:
    return CATALOG_HTML.read_bytes().decode("utf-8")


def gbfs(name: str) -> dict:
    return json.loads((FIXTURES / "gbfs" / name).read_text(encoding="utf-8"))


STATION_KEYS = FIXTURES / "gbfs" / "station_keys.csv"


def station_keys() -> tuple[list[tuple[str, str]], set[str]]:
    """Las 677 parejas (station_id, short_name) y los short_name que salen en 2026-09."""
    rows = list(csv.DictReader(STATION_KEYS.read_text(encoding="utf-8").splitlines()))
    pairs = [(r["station_id"], r["short_name"]) for r in rows]
    return pairs, {r["short_name"] for r in rows if r["in_trips_2026_09"] == "1"}
