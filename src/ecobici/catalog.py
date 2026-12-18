"""Catálogo de viajes: la página de datos abiertos de ECOBICI.

Cada mes es un enlace `<a href="/wp-content/uploads/AAAA/MM/<archivo>.csv">AAAA-MM</a>`.
El texto del enlace es el mes declarado. El nombre del archivo lo confirma: si los dos
dicen meses distintos, el enlace se marca y no se baja (caso real: el enlace de 2025-02
apunta a `2025-01.csv`). Al final decide el contenido (`trips_ingest`). La carpeta
`uploads/AAAA/MM` es la fecha de subida a WordPress, no el mes de los datos.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from html.parser import HTMLParser
from urllib.parse import unquote, urljoin, urlsplit

MONTH = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")
NAME_NUMERIC = re.compile(r"(\d{4})[-_](\d{2})(?!\d)")
SPANISH_MONTHS = {
    "enero": 1, "febrero": 2, "marzo": 3, "abril": 4, "mayo": 5, "junio": 6, "julio": 7,
    "agosto": 8, "septiembre": 9, "octubre": 10, "noviembre": 11, "diciembre": 12,
}
NAME_SPANISH = re.compile(rf"(\d{{4}})[-_]({'|'.join(SPANISH_MONTHS)})", re.IGNORECASE)
UPLOADED = re.compile(r"/wp-content/uploads/(\d{4})/(\d{2})/")


def is_month(value: str) -> bool:
    return MONTH.match(value) is not None


def name_month(file_name: str) -> str | None:
    """Mes de datos según el nombre del archivo, o None si no lo trae."""
    m = NAME_NUMERIC.search(file_name)
    if m and 1 <= int(m.group(2)) <= 12:
        return f"{m.group(1)}-{m.group(2)}"
    m = NAME_SPANISH.search(file_name)
    if m:
        return f"{m.group(1)}-{SPANISH_MONTHS[m.group(2).lower()]:02d}"
    return None


@dataclass(frozen=True)
class CatalogLink:
    label: str              # texto del enlace, sin espacios a los lados
    url: str                # absoluta
    file_name: str
    label_month: str | None  # el texto, si tiene forma AAAA-MM
    name_month: str | None   # el mes que dice el nombre del archivo
    uploaded: str | None     # AAAA-MM de la carpeta de WordPress

    @property
    def month(self) -> str | None:
        return self.label_month or self.name_month


@dataclass(frozen=True)
class Issue:
    month: str | None
    url: str
    reason: str


@dataclass
class Inventory:
    months: dict[str, CatalogLink] = field(default_factory=dict)  # mes → enlace elegido
    flagged: dict[str, Issue] = field(default_factory=dict)       # meses sin enlace válido
    issues: list[Issue] = field(default_factory=list)


class _CsvLinks(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.found: list[tuple[str, str]] = []
        self._href: str | None = None
        self._text: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag != "a":
            return
        href = (dict(attrs).get("href") or "").strip()
        if urlsplit(href).path.lower().endswith(".csv"):
            self._href, self._text = href, []

    def handle_data(self, data):
        if self._href is not None:
            self._text.append(data)

    def handle_endtag(self, tag):
        if tag == "a" and self._href is not None:
            self.found.append((self._href, " ".join("".join(self._text).split())))
            self._href = None


def parse_catalog(html: str, base_url: str) -> list[CatalogLink]:
    """Los enlaces a `.csv` de la página, en orden; el resto de los enlaces se ignora."""
    parser = _CsvLinks()
    parser.feed(html)
    parser.close()
    links = []
    for href, text in parser.found:
        url = urljoin(base_url, href)
        path = urlsplit(url).path
        file_name = unquote(path.rsplit("/", 1)[-1])
        up = UPLOADED.search(path)
        links.append(CatalogLink(
            label=text,
            url=url,
            file_name=file_name,
            label_month=text if is_month(text) else None,
            name_month=name_month(file_name),
            uploaded=f"{up.group(1)}-{up.group(2)}" if up else None,
        ))
    return links


def build_inventory(links: list[CatalogLink]) -> Inventory:
    """Un enlace por mes. Marca los que no cuadran y resuelve los repetidos."""
    inventory = Inventory()
    candidates: dict[str, list[CatalogLink]] = {}
    for link in links:
        if link.month is None:
            inventory.issues.append(Issue(None, link.url, f"sin mes: texto {link.label!r}"))
            continue
        if link.label_month and link.name_month and link.label_month != link.name_month:
            issue = Issue(
                link.label_month, link.url,
                f"el enlace de {link.label_month} apunta a {link.file_name}, "
                f"que es de {link.name_month}",
            )
            inventory.issues.append(issue)
            inventory.flagged.setdefault(link.label_month, issue)
            continue
        candidates.setdefault(link.month, []).append(link)
    for month, options in candidates.items():
        # Gana la subida más reciente; con la misma carpeta, el último en la página.
        winner = max(enumerate(options), key=lambda p: (p[1].uploaded or "", p[0]))[1]
        inventory.months[month] = winner
        inventory.flagged.pop(month, None)
        for other in options:
            if other is not winner:
                inventory.issues.append(Issue(
                    month, other.url,
                    f"repetido: gana {winner.file_name} (subido {winner.uploaded}) "
                    f"sobre {other.file_name} (subido {other.uploaded})",
                ))
    inventory.months = dict(sorted(inventory.months.items()))
    return inventory
