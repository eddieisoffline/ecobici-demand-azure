"""Genera los fixtures de prueba a partir de las muestras reales de ECOBICI.

Uso (desde la raíz del repo):
    python tools/make_fixtures.py [--samples data/samples] [--out tests/fixtures]

Viajes: lee `<samples>/<archivo>.csv` y escribe `<out>/trips/<archivo>.csv` solo con
las filas que cumplen las reglas de `TRIP_RULES` (las primeras `n` de cada regla, en
orden de archivo). El encabezado se copia byte a byte (BOM y comillas incluidos) y cada
fila conserva su fin de línea original (CRLF o LF) y sus columnas de estación, fecha y
hora. Las tres columnas personales (Genero_Usuario, Edad_Usuario, Bici) se reemplazan
por valores sintéticos con el mismo formato: ningún viaje real sale con datos personales.

GBFS: lee `<samples>/gbfs/` (dos fotos de station_status separadas ~5 min) y escribe
`<out>/gbfs/` con `data.stations` reducido a las estaciones de `select_stations`. Además,
`<out>/gbfs/station_keys.csv` con las parejas station_id/short_name de todas las
estaciones y si cada short_name sale en los viajes de 2026-09.

Catálogo: lee `<samples>/open-data.html` (la página de datos abiertos tal como la manda
el servidor) y escribe `<out>/catalog/open-data.html` solo con el acordeón de enlaces,
reducido a los meses de `CATALOG_LINKS`. El markup de cada año y de cada enlace queda
byte a byte; el esqueleto html/head/body es mínimo.

Es determinista: correrlo dos veces con las mismas muestras produce los mismos bytes.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import shutil
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

N_FIELDS = 9
NULL = "NULL"
KEPT_GENDERS = {"?", "", NULL}  # casos de formato: se conservan tal cual
SYNTHETIC_AGES = (25, 30, 35, 40)
COMPOUND_ID = re.compile(r"^\d{3}-\d{3}$")
NO_HOUR = re.compile(r"^\d{1,2}:\d{2}\.\d$")  # 2022-09: MM:SS.f, se perdió la hora del día


@dataclass(frozen=True)
class Trip:
    fields: tuple[str, ...]
    start: datetime | None
    end: datetime | None

    @property
    def gender(self) -> str:
        return self.fields[0]

    @property
    def age(self) -> str:
        return self.fields[1]

    @property
    def start_station(self) -> str:
        return self.fields[3]

    @property
    def end_station(self) -> str:
        return self.fields[6]

    @property
    def duration_s(self) -> float | None:
        if self.start is None or self.end is None:
            return None
        return (self.end - self.start).total_seconds()


def _parse_ts(day: str, time: str) -> datetime | None:
    """None si falta la fecha o la hora, o si la hora no trae la hora del día (2022-09)."""
    if NULL in (day, time) or NO_HOUR.match(time):
        return None
    year = "%Y" if len(day.rsplit("/", 1)[-1]) == 4 else "%y"  # 2022-09: dd/mm/aa
    return datetime.strptime(f"{day} {time.split('.')[0]}", f"%d/%m/{year} %H:%M:%S")


def parse_trip(fields: list[str]) -> Trip:
    return Trip(tuple(fields), _parse_ts(fields[4], fields[5]), _parse_ts(fields[7], fields[8]))


def _longer_than(seconds: int) -> Callable[[Trip], bool]:
    return lambda t: t.duration_s is not None and t.duration_s > seconds


def _shorter_than(seconds: int) -> Callable[[Trip], bool]:
    return lambda t: t.duration_s is not None and 0 <= t.duration_s < seconds


def _started_before(day: date) -> Callable[[Trip], bool]:
    return lambda t: t.start is not None and t.start.date() < day


def _same_station(t: Trip) -> bool:
    return t.start_station == t.end_station


def _is_compound(station: str) -> bool:
    return COMPOUND_ID.match(station) is not None


def _is_text(station: str) -> bool:
    return station != NULL and not station.replace("-", "").isdigit()


TRIP_FILES = (
    "2021-02.csv", "2022-09.csv", "2023-01.csv", "2024-08.csv", "public_data_web_2026-09.csv"
)
LAST = None  # predicado especial: las últimas `n` filas del archivo

# (archivo, motivo, n, predicado). El motivo documenta por qué está cada fila.
TRIP_RULES: list[tuple[str, str, int, Callable[[Trip], bool] | None]] = [
    ("2021-02.csv", "primeras filas del archivo", 3, lambda t: True),
    ("2021-02.csv", "ID de 1 dígito sin ceros", 1, lambda t: len(t.start_station) == 1),
    ("2021-02.csv", "ID de 2 dígitos sin ceros", 1, lambda t: len(t.start_station) == 2),
    ("2021-02.csv", "género vacío", 2, lambda t: t.gender == ""),
    ("2021-02.csv", "NULL literal en todos los campos de retiro", 2,
     lambda t: t.start_station == NULL),
    ("2021-02.csv", "más de 24 h", 1, _longer_than(86_400)),
    ("2021-02.csv", "retiro antes del último día del mes anterior", 1,
     _started_before(date(2021, 1, 31))),
    ("2021-02.csv", "mismo origen y destino", 1, _same_station),
    ("2021-02.csv", "últimas filas (fin de mes)", 2, LAST),

    ("2022-09.csv", "primeras filas (retiro 31/08/22, arribo 01/09/22)", 3, lambda t: True),
    ("2022-09.csv", "ID de 1 dígito sin ceros", 1, lambda t: len(t.start_station) == 1),
    ("2022-09.csv", "ID de 2 dígitos sin ceros", 1, lambda t: len(t.start_station) == 2),
    ("2022-09.csv", "hora sin la hora del día (MM:SS.f)", 2,
     lambda t: NO_HOUR.match(t.fields[5]) is not None),
    ("2022-09.csv", "NULL literal en los campos de retiro", 1, lambda t: t.start_station == NULL),
    ("2022-09.csv", "ID compuesto de estación doble", 1,
     lambda t: _is_compound(t.start_station) or _is_compound(t.end_station)),
    ("2022-09.csv", "ID de 4 dígitos", 1,
     lambda t: len(t.start_station) == 4 or len(t.end_station) == 4),
    ("2022-09.csv", "últimas filas (fin de mes)", 2, LAST),

    ("2023-01.csv", "primeras filas (retiro 31/12/2022, arribo 01/01/2023)", 3, lambda t: True),
    ("2023-01.csv", "ID 33 sin cero (033 no aparece en el archivo)", 2,
     lambda t: "33" in (t.start_station, t.end_station)),
    ("2023-01.csv", "ID compuesto de estación doble", 2,
     lambda t: _is_compound(t.start_station) or _is_compound(t.end_station)),
    ("2023-01.csv", "ID 1000", 1, lambda t: "1000" in (t.start_station, t.end_station)),
    ("2023-01.csv", "ID de texto en el retiro", 1, lambda t: _is_text(t.start_station)),
    ("2023-01.csv", "ID de texto 'Kiosco Reciclar Fue CE-008'", 1,
     lambda t: "Kiosco Reciclar Fue CE-008" in (t.start_station, t.end_station)),
    ("2023-01.csv", "ID de texto 'kiosco Buscar (tal vez CE-009)'", 1,
     lambda t: "kiosco Buscar (tal vez CE-009)" in (t.start_station, t.end_station)),
    ("2023-01.csv", "género NULL", 1, lambda t: t.gender == NULL),
    ("2023-01.csv", "menos de 1 min", 1, _shorter_than(60)),
    ("2023-01.csv", "más de 24 h", 1, _longer_than(86_400)),
    ("2023-01.csv", "retiro antes del último día del mes anterior", 2,
     _started_before(date(2022, 12, 31))),
    ("2023-01.csv", "mismo origen y destino", 1, _same_station),
    ("2023-01.csv", "últimas filas (fin de mes)", 2, LAST),

    ("2024-08.csv", "primeras filas (todo entre comillas salvo Bici)", 3, lambda t: True),
    ("2024-08.csv", "género ?", 1, lambda t: t.gender == "?"),
    ("2024-08.csv", "género NULL", 1, lambda t: t.gender == NULL),
    ("2024-08.csv", "ID de texto en el arribo", 1, lambda t: _is_text(t.end_station)),
    ("2024-08.csv", "ID compuesto de estación doble", 1,
     lambda t: _is_compound(t.start_station) or _is_compound(t.end_station)),
    ("2024-08.csv", "ID 1000", 1, lambda t: "1000" in (t.start_station, t.end_station)),
    ("2024-08.csv", "retiro antes del último día del mes anterior", 2,
     _started_before(date(2024, 7, 31))),
    ("2024-08.csv", "últimas filas (fin de mes)", 2, LAST),

    ("public_data_web_2026-09.csv", "primeras filas (retiro 31/08, arribo 01/09)", 3,
     lambda t: True),
    ("public_data_web_2026-09.csv", "género ?", 2, lambda t: t.gender == "?"),
    ("public_data_web_2026-09.csv", "edad vacía", 2, lambda t: t.age == ""),
    ("public_data_web_2026-09.csv", "menos de 1 min", 2, _shorter_than(60)),
    ("public_data_web_2026-09.csv", "más de 24 h", 2, _longer_than(86_400)),
    ("public_data_web_2026-09.csv", "retiro antes del último día del mes anterior", 3,
     _started_before(date(2026, 8, 31))),
    ("public_data_web_2026-09.csv", "ID compuesto en el retiro", 2,
     lambda t: _is_compound(t.start_station)),
    ("public_data_web_2026-09.csv", "ID compuesto en el arribo", 2,
     lambda t: _is_compound(t.end_station)),
    ("public_data_web_2026-09.csv", "mismo origen y destino", 1, _same_station),
    ("public_data_web_2026-09.csv", "últimas filas (fin de mes)", 2, LAST),
]


def _split(line: bytes) -> tuple[list[str], bytes, bytes]:
    """Campos de una fila de datos, la fila sin fin de línea y su fin de línea original."""
    ending = b"\r\n" if line.endswith(b"\r\n") else b"\n" if line.endswith(b"\n") else b""
    body = line[: len(line) - len(ending)]
    fields = next(csv.reader([body.decode("utf-8")]))
    if len(fields) != N_FIELDS:
        raise ValueError(f"fila con {len(fields)} campos, se esperaban {N_FIELDS}: {body!r}")
    return fields, body, ending


def rewrite(line: bytes, k: int, genders: tuple[str, ...]) -> bytes:
    """La fila con sus tres columnas personales anonimizadas; el resto, byte a byte.

    Si una columna personal venía entre comillas (2024-08), el valor nuevo también.
    """
    fields, body, ending = _split(line)
    *personal, rest = body.split(b",", 3)
    quoted = []
    for raw, value in zip(personal, fields[:3], strict=True):
        is_quoted = len(raw) >= 2 and raw[:1] == raw[-1:] == b'"'
        if (raw[1:-1] if is_quoted else raw).decode("utf-8") != value:
            raise ValueError(f"columna personal con comillas inesperadas: {body!r}")
        quoted.append(is_quoted)
    new = [f'"{v}"' if q else v
           for v, q in zip(anonymize(fields, k, genders)[:3], quoted, strict=True)]
    return ",".join(new).encode("utf-8") + b"," + rest + ending


def anonymize(fields: list[str], k: int, genders: tuple[str, ...]) -> list[str]:
    """Reemplaza Genero_Usuario, Edad_Usuario y Bici conservando su formato."""
    gender, age, bike = fields[0], fields[1], fields[2]
    if gender not in KEPT_GENDERS:
        gender = genders[k % len(genders)]
    if age not in ("", NULL):
        value = SYNTHETIC_AGES[k % len(SYNTHETIC_AGES)]
        decimals = len(age.split(".")[1]) if "." in age else 0
        age = f"{value}.{'0' * decimals}" if decimals else str(value)
    if bike not in ("", NULL):
        bike = str(10 ** (len(bike) - 1) + k)
    return [gender, age, bike, *fields[3:]]


def build_trips(src: Path, dest: Path) -> list[tuple[str, int]]:
    """Escribe el fixture de un archivo de viajes y devuelve (motivo, filas) por regla."""
    lines = src.read_bytes().splitlines(keepends=True)
    header, data = lines[0], lines[1:]
    rules = [(reason, n, pred) for name, reason, n, pred in TRIP_RULES if name == src.name]
    chosen: list[list[int]] = [[] for _ in rules]
    gender_counts: Counter[str] = Counter()
    for i, line in enumerate(data):  # una pasada, sin guardar los viajes en memoria
        fields = _split(line)[0]
        gender_counts[fields[0]] += 1
        trip = None
        for (_, n, pred), hits in zip(rules, chosen, strict=True):
            if pred is not LAST and len(hits) < n:
                trip = trip or parse_trip(fields)
                if pred(trip):
                    hits.append(i)
    picked: dict[int, None] = {}
    counts = []
    for (reason, n, pred), hits in zip(rules, chosen, strict=True):
        if pred is LAST:
            hits = list(range(len(data) - n, len(data)))
        if len(hits) < n:
            raise ValueError(f"{src.name}: la regla '{reason}' encontró {len(hits)} de {n}")
        picked.update(dict.fromkeys(hits))
        counts.append((reason, len(hits)))
    genders = tuple(sorted(g for g in gender_counts if g not in KEPT_GENDERS))
    out = [header]
    out += [rewrite(data[i], k, genders) for k, i in enumerate(sorted(picked), start=1)]
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(b"".join(out))
    return counts


def _load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def select_stations(
    info: dict, status_1: dict, status_2: dict, trip_stations: list[str]
) -> list[tuple[str, list[str]]]:
    """(motivo, station_ids) de cada caso GBFS, en orden fijo."""
    stations = info["data"]["stations"]
    s1 = status_1["data"]["stations"]
    bikes_2 = {s["station_id"]: s["num_bikes_available"] for s in status_2["data"]["stations"]}
    by_short = {s["short_name"]: s["station_id"] for s in stations}
    updated = status_1["last_updated"]

    def first(pred: Callable[[dict], bool], items: list[dict]) -> list[str]:
        return [next(s["station_id"] for s in items if pred(s))]

    oldest = min(s1, key=lambda s: (s["last_reported"], int(s["station_id"])))
    false_join = next(
        (a["station_id"], by_short[a["station_id"]])
        for a in stations
        if a["station_id"] in by_short and by_short[a["station_id"]] != a["station_id"]
    )
    known = [by_short[sn] for sn in dict.fromkeys(trip_stations) if sn in by_short]
    return [
        ("estaciones de los viajes 2026-09 del fixture (las 4 primeras conocidas)", known[:4]),
        ("short_name compuesto (estación doble) que aparece en los viajes", first(
            lambda s: "-" in s["short_name"] and s["short_name"] in trip_stations, stations)),
        ("vacía y rentando", first(
            lambda s: s["num_bikes_available"] == 0 and s["is_renting"] == 1, s1)),
        ("llena y recibiendo", first(
            lambda s: s["num_docks_available"] == 0 and s["is_returning"] == 1, s1)),
        ("is_renting = 0", first(lambda s: s["is_renting"] == 0, s1)),
        ("last_reported de hace más de 1 h, rentando", first(
            lambda s: updated - s["last_reported"] > 3600 and s["is_renting"] == 1, s1)),
        ("last_reported más viejo de la foto", [oldest["station_id"]]),
        ("bicis y anclajes deshabilitados", first(
            lambda s: s["num_bikes_disabled"] > 0 and s["num_docks_disabled"] > 0, s1)),
        ("cambió de bicis entre las dos fotos", first(
            lambda s: bikes_2.get(s["station_id"]) != s["num_bikes_available"], s1)),
        ("unión falsa: station_id de A = short_name de B", list(false_join)),
    ]


def _filtered(feed: dict, ids: set[str]) -> dict:
    """Mismo JSON con `data.stations` reducido; el resto queda intacto."""
    stations = [s for s in feed["data"]["stations"] if s["station_id"] in ids]
    return {**feed, "data": {**feed["data"], "stations": stations}}


def _dump(obj: dict, path: Path) -> None:
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
                    newline="\n")


def build_gbfs(src: Path, dest: Path, trip_fixture: Path) -> list[tuple[str, list[str]]]:
    info = _load(src / "station_information.json")
    status = [_load(src / f"station_status_{i}.json") for i in (1, 2)]
    rows = [_split(line)[0] for line in trip_fixture.read_bytes().splitlines()[1:]]
    trip_stations = [station for f in rows for station in (f[3], f[6])]
    cases = select_stations(info, *status, trip_stations)
    ids = {sid for _, sids in cases for sid in sids}
    dest.mkdir(parents=True, exist_ok=True)
    for name in ("gbfs.json", "system_information.json"):
        shutil.copyfile(src / name, dest / name)
    _dump(_filtered(info, ids), dest / "station_information.json")
    for i, feed in enumerate(status, start=1):
        _dump(_filtered(feed, ids), dest / f"station_status_{i}.json")
    return cases


STATION_KEYS = "station_keys.csv"


def build_station_keys(info: Path, trips: Path, dest: Path) -> tuple[int, int]:
    """Las parejas station_id/short_name de todas las estaciones, y si salen en los viajes.

    Solo IDs públicos del feed, sin viajes. Sirve para demostrar la unión falsa por
    station_id (contrato join.station_key), que necesita las 677 estaciones; el fixture
    de GBFS trae 14. Devuelve (estaciones, IDs distintos en los viajes).
    """
    stations = _load(info)["data"]["stations"]
    used: set[str] = set()
    with trips.open("rb") as fh:
        next(fh)
        for line in fh:
            fields = _split(line)[0]
            for raw in (fields[3], fields[6]):
                station = raw.strip()
                if station and station != NULL:
                    used.add(station.zfill(3) if len(station) < 3 and station.isdigit()
                             else station)
    rows = ["station_id,short_name,in_trips_2026_09"]
    rows += [f"{s['station_id']},{s['short_name']},{int(s['short_name'] in used)}"
             for s in stations]
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text("\n".join(rows) + "\n", encoding="utf-8", newline="\n")
    return len(stations), len(used)


CATALOG_FILE = "open-data.html"
# (mes, motivo) de cada enlace que se conserva del catálogo real.
CATALOG_LINKS = [
    ("2026-09", "mismo archivo que el fixture public_data_web_2026-09.csv"),
    ("2026-08", "sufijo _2 de WordPress (archivo reemplazado)"),
    ("2026-01", "nombre AAAA-MM"),
    ("2025-10", "sufijo -1"),
    ("2025-02", "apunta al archivo de 2025-01 (mismo URL)"),
    ("2025-01", "dueño correcto del archivo repetido"),
    ("2024-08", "mismo archivo que el fixture 2024-08.csv"),
    ("2024-03", "sufijo -1-1 y prefijo datos_abiertos_"),
    ("2024-01", "mes en español: ecobici_2024_enero"),
    ("2023-12", "mes en español: datos_abiertos_2023_diciembre"),
    ("2023-10", "mes en español: datosabiertos_2023_octubre"),
    ("2023-01", "mismo archivo que el fixture 2023-01.csv"),
    ("2022-10", "prefijo ecobici_"),
    ("2022-09", "mismo archivo que el fixture 2022-09.csv"),
    ("2022-07", "primer mes desde ECOBICI_TRIPS_FROM"),
    ("2022-06", "último mes antes del corte"),
    ("2021-02", "sistema anterior; mismo archivo que el fixture 2021-02.csv"),
    ("2010-04", "espacio duro (&nbsp;) después del enlace"),
    ("2010-02", "nombre AAAA-MM-mmm y atributo style antes de href"),
]
TOGGLE_ITEM = re.compile(rb'<div class="elementor-toggle-item">.*?</ul></div>\s*</div>', re.S)
LINK_ITEM = re.compile(rb"<li><a\b[^>]*>(\d{4}-\d{2})</a>[^<]*</li>")  # a veces con &nbsp;
CSV_HREF = re.compile(rb'href="[^"]*\.csv"')


def build_catalog(src: Path, dest: Path) -> list[tuple[str, str]]:
    """Recorte del catálogo: los años del acordeón con solo los enlaces de CATALOG_LINKS."""
    html = src.read_bytes()
    items = TOGGLE_ITEM.findall(html)
    in_items = sum(len(LINK_ITEM.findall(item)) for item in items)
    if in_items != len(CSV_HREF.findall(html)):
        raise ValueError(f"{src.name}: hay enlaces .csv fuera del acordeón; revisar la página")
    keep = {month.encode() for month, _ in CATALOG_LINKS}
    reduced = [LINK_ITEM.sub(lambda m: m.group(0) if m.group(1) in keep else b"", item)
               for item in items]
    reduced = [item for item in reduced if LINK_ITEM.search(item)]
    found = {m for item in reduced for m in LINK_ITEM.findall(item)}
    if found != keep:
        raise ValueError(f"{src.name}: faltan los meses {sorted(keep - found)}")
    title = re.search(rb"<title>(.*?)</title>", html, re.S).group(1)
    page = (b'<!DOCTYPE html>\n<html lang="en-US">\n<head>\n<meta charset="UTF-8">\n'
            b"<title>" + title + b"</title>\n</head>\n<body>\n"
            b'<div class="elementor-toggle" role="tablist">\n'
            + b"\n".join(reduced) + b"\n</div>\n</body>\n</html>\n")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(page)
    return CATALOG_LINKS


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--samples", default="data/samples", type=Path)
    parser.add_argument("--out", default="tests/fixtures", type=Path)
    args = parser.parse_args(argv)

    for name in TRIP_FILES:
        counts = build_trips(args.samples / name, args.out / "trips" / name)
        print(f"{name}: {sum(n for _, n in counts)} filas por regla, {len(counts)} reglas")
    cases = build_gbfs(
        args.samples / "gbfs", args.out / "gbfs", args.out / "trips" / TRIP_FILES[-1]
    )
    for reason, sids in cases:
        print(f"gbfs: {reason}: station_id {', '.join(sids)}")
    stations, used = build_station_keys(
        args.samples / "gbfs" / "station_information.json", args.samples / TRIP_FILES[-1],
        args.out / "gbfs" / STATION_KEYS)
    print(f"gbfs: {STATION_KEYS}: {stations} estaciones, {used} IDs en los viajes")
    links = build_catalog(args.samples / CATALOG_FILE, args.out / "catalog" / CATALOG_FILE)
    print(f"catálogo: {len(links)} enlaces")
    size = sum(p.stat().st_size for p in args.out.rglob("*") if p.is_file() and p.suffix != ".md")
    print(f"total: {size / 1024:.1f} KB en {args.out}")


if __name__ == "__main__":
    main()
