from ecobici.config import Settings

ENV_VARS = (
    "ECOBICI_BACKEND",
    "ECOBICI_DATA_DIR",
    "ECOBICI_ADLS_ACCOUNT",
    "ECOBICI_ADLS_FILESYSTEM",
    "ECOBICI_GBFS_URL",
    "ECOBICI_GBFS_LANG",
    "ECOBICI_TRIPS_CATALOG_URL",
    "ECOBICI_TRIPS_FROM",
)


def test_defaults_without_env(monkeypatch):
    for name in ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    assert Settings.from_env() == Settings()
    assert Settings() == Settings(
        backend="local",
        data_dir="data/lake",
        adls_account="",
        adls_filesystem="lake",
        gbfs_discovery_url="https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json",
        gbfs_language="es",
        trips_catalog_url="https://ecobici.cdmx.gob.mx/en/open-data/",
        trips_from="2022-07",
    )


def test_reads_env(monkeypatch):
    monkeypatch.setenv("ECOBICI_BACKEND", "adls")
    monkeypatch.setenv("ECOBICI_DATA_DIR", "/tmp/lake")
    monkeypatch.setenv("ECOBICI_ADLS_ACCOUNT", "stecobici")
    monkeypatch.setenv("ECOBICI_ADLS_FILESYSTEM", "datos")
    monkeypatch.setenv("ECOBICI_GBFS_URL", "https://example.invalid/gbfs.json")
    monkeypatch.setenv("ECOBICI_GBFS_LANG", "en")
    monkeypatch.setenv("ECOBICI_TRIPS_CATALOG_URL", "https://example.invalid/open-data/")
    monkeypatch.setenv("ECOBICI_TRIPS_FROM", "2023-01")
    assert Settings.from_env() == Settings(
        "adls", "/tmp/lake", "stecobici", "datos", "https://example.invalid/gbfs.json", "en",
        "https://example.invalid/open-data/", "2023-01",
    )
