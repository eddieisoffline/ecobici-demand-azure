"""Configuración del pipeline, leída de variables de entorno ECOBICI_*.

No hay secretos aquí: en Azure la autenticación es por identidad administrada
(DefaultAzureCredential), así que la configuración se puede imprimir sin riesgo.
"""
from __future__ import annotations

import os
from dataclasses import dataclass

GBFS_DISCOVERY_URL = "https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json"
TRIPS_CATALOG_URL = "https://ecobici.cdmx.gob.mx/en/open-data/"
TRIPS_CATALOG_ALTERNATE_URL = "https://ecobici.cdmx.gob.mx/datos-abiertos/"
# El modelo usa solo el sistema nuevo (desde el 2022-06-19): primer mes completo.
TRIPS_FROM = "2022-07"


@dataclass(frozen=True)
class Settings:
    backend: str = "local"         # almacenamiento: "local" o "adls"
    data_dir: str = "data/lake"    # raíz del lake con backend local
    adls_account: str = ""         # cuenta de almacenamiento (ADLS Gen2) con backend adls
    adls_filesystem: str = "lake"  # contenedor (file system) dentro de la cuenta
    gbfs_discovery_url: str = GBFS_DISCOVERY_URL  # gbfs.json del sistema
    gbfs_language: str = "es"      # idioma de los feeds dentro del descubrimiento
    trips_catalog_url: str = TRIPS_CATALOG_URL  # página de datos abiertos (catálogo de CSV)
    trips_from: str = TRIPS_FROM   # primer mes (AAAA-MM) que baja `fetch-trips --new`

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            backend=os.getenv("ECOBICI_BACKEND", "local"),
            data_dir=os.getenv("ECOBICI_DATA_DIR", "data/lake"),
            adls_account=os.getenv("ECOBICI_ADLS_ACCOUNT", ""),
            adls_filesystem=os.getenv("ECOBICI_ADLS_FILESYSTEM", "lake"),
            gbfs_discovery_url=os.getenv("ECOBICI_GBFS_URL", GBFS_DISCOVERY_URL),
            gbfs_language=os.getenv("ECOBICI_GBFS_LANG", "es"),
            trips_catalog_url=os.getenv("ECOBICI_TRIPS_CATALOG_URL", TRIPS_CATALOG_URL),
            trips_from=os.getenv("ECOBICI_TRIPS_FROM", TRIPS_FROM),
        )
