"""Catálogo: enlaces de la página de datos abiertos, mes de cada uno y problemas."""
from pathlib import Path

import pytest
from fixture_files import catalog_html

from ecobici.catalog import build_inventory, name_month, parse_catalog
from ecobici.config import TRIPS_CATALOG_URL

UPLOADS = "https://ecobici.cdmx.gob.mx/wp-content/uploads/"
FULL_PAGE = Path(__file__).parents[1] / "data" / "samples" / "open-data.html"


def links():
    return parse_catalog(catalog_html(), TRIPS_CATALOG_URL)


def page(*items: str) -> str:
    """HTML mínimo con la forma del catálogo real: <li><a href=...>AAAA-MM</a></li>."""
    return "<ul>" + "".join(f"<li>{item}</li>" for item in items) + "</ul>"


def test_parses_only_csv_links_with_absolute_urls():
    found = links()
    assert len(found) == 19  # los títulos de año (<a href="">2026</a>) no son CSV
    assert all(link.url.startswith(UPLOADS) for link in found)
    first = found[0]
    assert (first.label, first.file_name, first.uploaded, first.month) == (
        "2026-01", "2026-01.csv", "2026-02", "2026-01")
    assert first.url == UPLOADS + "2026/02/2026-01.csv"


@pytest.mark.parametrize(("file_name", "month"), [
    ("2026-01.csv", "2026-01"),
    ("public_data_web_2026-08_2.csv", "2026-08"),
    ("2025-10-1.csv", "2025-10"),
    ("datos_abiertos_2024_03-1-1.csv", "2024-03"),
    ("ecobici_2022_10.csv", "2022-10"),
    ("ecobici_2024_enero.csv", "2024-01"),
    ("datosabiertos_2023_octubre.csv", "2023-10"),
    ("datos_abiertos_2023_diciembre.csv", "2023-12"),
    ("2010-02-feb.csv", "2010-02"),
    ("datos.csv", None),
    ("2024-13.csv", None),
])
def test_name_month(file_name, month):
    assert name_month(file_name) == month


def test_every_fixture_link_agrees_except_2025_02():
    disagree = [(lk.label, lk.name_month) for lk in links() if lk.label_month != lk.name_month]
    assert disagree == [("2025-02", "2025-01")]


def test_inventory_flags_the_link_that_points_to_another_month():
    inventory = build_inventory(links())
    assert "2025-02" not in inventory.months
    assert list(inventory.flagged) == ["2025-02"]
    assert inventory.flagged["2025-02"].reason == (
        "el enlace de 2025-02 apunta a 2025-01.csv, que es de 2025-01")
    assert inventory.months["2025-01"].url == inventory.flagged["2025-02"].url
    assert len(inventory.months) == 18 and list(inventory.months) == sorted(inventory.months)
    assert inventory.months["2024-01"].file_name == "ecobici_2024_enero.csv"


def test_repeated_month_keeps_the_latest_upload():
    html = page(
        '<a href="/wp-content/uploads/2026/10/public_data_web_2026-08_2.csv">2026-08</a>',
        '<a href="/wp-content/uploads/2026/09/public_data_web_2026-08.csv">2026-08</a>',
    )
    inventory = build_inventory(parse_catalog(html, TRIPS_CATALOG_URL))
    assert inventory.months["2026-08"].file_name == "public_data_web_2026-08_2.csv"
    (issue,) = inventory.issues
    assert issue.month == "2026-08" and issue.reason.startswith("repetido: gana")


def test_same_upload_folder_keeps_the_last_link_on_the_page():
    html = page(
        '<a href="/wp-content/uploads/2026/09/public_data_web_2026-08.csv">2026-08</a>',
        '<a href="/wp-content/uploads/2026/09/public_data_web_2026-08_2.csv">2026-08</a>',
    )
    inventory = build_inventory(parse_catalog(html, TRIPS_CATALOG_URL))
    assert inventory.months["2026-08"].file_name == "public_data_web_2026-08_2.csv"


def test_label_without_month_falls_back_to_the_name_and_unknown_is_reported():
    html = page(
        '<a href="/wp-content/uploads/2026/10/public_data_web_2026-09.csv">Septiembre</a>',
        '<a href="/wp-content/uploads/2026/10/leeme.csv">Léeme</a>',
    )
    inventory = build_inventory(parse_catalog(html, TRIPS_CATALOG_URL))
    assert list(inventory.months) == ["2026-09"]
    (issue,) = inventory.issues
    assert issue.month is None and issue.reason == "sin mes: texto 'Léeme'"


@pytest.mark.skipif(not FULL_PAGE.exists(), reason="opcional: necesita data/samples/open-data.html")
def test_full_page_saved_by_the_author():
    """La página completa del 2026-10-16: 200 enlaces, uno por mes, y solo 2025-02 mal."""
    found = parse_catalog(FULL_PAGE.read_bytes().decode("utf-8"), TRIPS_CATALOG_URL)
    inventory = build_inventory(found)
    assert len(found) == 200
    assert list(inventory.flagged) == ["2025-02"] and len(inventory.issues) == 1
    months = list(inventory.months)
    assert (len(months), months[0], months[-1]) == (199, "2010-02", "2026-09")
