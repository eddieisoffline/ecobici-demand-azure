"""Almacenamiento del data lake: carpeta local o contenedor de ADLS Gen2.

Ambas implementaciones exponen la misma interfaz, así el resto del pipeline
no sabe dónde corre y las pruebas locales equivalen a las de la nube.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol

from .config import Settings


class Storage(Protocol):
    def write_bytes(self, path: str, data: bytes) -> None: ...
    def read_bytes(self, path: str) -> bytes: ...
    def exists(self, path: str) -> bool: ...
    def list(self, prefix: str) -> list[str]: ...


class LocalStorage:
    def __init__(self, root: str):
        self.root = Path(root)

    def write_bytes(self, path: str, data: bytes) -> None:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + ".tmp")
        tmp.write_bytes(data)
        tmp.replace(target)  # escritura atómica: nunca queda un archivo a medias

    def read_bytes(self, path: str) -> bytes:
        return (self.root / path).read_bytes()

    def exists(self, path: str) -> bool:
        return (self.root / path).exists()

    def list(self, prefix: str) -> list[str]:
        """Rutas de archivo que empiezan con `prefix` (semántica de prefijo, no de carpeta)."""
        if prefix == "" or prefix.endswith("/"):
            start = self.root / prefix
        else:
            start = (self.root / prefix).parent
        if not start.exists():
            return []
        found = []
        for p in start.rglob("*"):
            if p.is_file() and not p.name.endswith(".tmp"):
                rel = p.relative_to(self.root).as_posix()
                if rel.startswith(prefix):
                    found.append(rel)
        return sorted(found)


class AdlsStorage:
    """Un contenedor (file system) de ADLS Gen2, autenticado con DefaultAzureCredential
    (identidad administrada en Azure, `az login` en local)."""

    def __init__(self, account: str, filesystem: str, file_system_client: Any = None):
        if file_system_client is None:
            # import tardío: son dependencias opcionales (extra "azure")
            from azure.identity import DefaultAzureCredential
            from azure.storage.filedatalake import DataLakeServiceClient

            service = DataLakeServiceClient(
                account_url=f"https://{account}.dfs.core.windows.net",
                credential=DefaultAzureCredential(),
            )
            file_system_client = service.get_file_system_client(filesystem)
        self.fs = file_system_client

    def write_bytes(self, path: str, data: bytes) -> None:
        self.fs.get_file_client(path).upload_data(data, overwrite=True)

    def read_bytes(self, path: str) -> bytes:
        return self.fs.get_file_client(path).download_file().readall()

    def exists(self, path: str) -> bool:
        return self.fs.get_file_client(path).exists()

    def list(self, prefix: str) -> list[str]:
        """Misma semántica que LocalStorage.list.

        `get_paths` recorre un directorio, no un prefijo arbitrario: se lista el
        directorio que contiene al prefijo y se filtra. Si no existe, no hay rutas.
        """
        directory = prefix.rstrip("/") if prefix.endswith("/") else prefix.rpartition("/")[0]
        if directory and not self.fs.get_directory_client(directory).exists():
            return []
        paths = self.fs.get_paths(path=directory or None, recursive=True)
        return sorted(p.name for p in paths if not p.is_directory and p.name.startswith(prefix))


def get_storage(settings: Settings) -> Storage:
    if settings.backend == "adls":
        if not settings.adls_account:
            raise ValueError("ECOBICI_ADLS_ACCOUNT es obligatorio con backend adls")
        return AdlsStorage(settings.adls_account, settings.adls_filesystem)
    if settings.backend != "local":
        raise ValueError(
            f"ECOBICI_BACKEND desconocido: {settings.backend!r} (usa 'local' o 'adls')"
        )
    return LocalStorage(settings.data_dir)
