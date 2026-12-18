import pytest

from ecobici.config import Settings
from ecobici.storage import AdlsStorage, LocalStorage, get_storage


def test_local_write_read_exists(tmp_path):
    storage = LocalStorage(str(tmp_path))
    storage.write_bytes("bronze/a/b.bin", b"hola")
    assert storage.exists("bronze/a/b.bin")
    assert storage.read_bytes("bronze/a/b.bin") == b"hola"
    assert not storage.exists("bronze/a/otro.bin")


def test_local_write_replaces_and_leaves_no_tmp(tmp_path):
    storage = LocalStorage(str(tmp_path))
    storage.write_bytes("x/f.json", b"1")
    storage.write_bytes("x/f.json", b"2")
    assert storage.read_bytes("x/f.json") == b"2"
    assert [p.name for p in (tmp_path / "x").iterdir()] == ["f.json"]


def test_local_list_ignores_tmp_files(tmp_path):
    storage = LocalStorage(str(tmp_path))
    storage.write_bytes("bronze/a.csv", b"z")
    (tmp_path / "bronze" / "b.csv.tmp").write_bytes(b"a medias")
    assert storage.list("bronze/") == ["bronze/a.csv"]


# Mismo árbol para las dos implementaciones: la semántica de `list` debe ser idéntica.
TREE = (
    "bronze/gbfs/station_status/date=2026-10-15/hour=21/1.json.gz",
    "bronze/gbfs/station_status/date=2026-10-15/hour=22/2.json.gz",
    "bronze/gbfs/station_status_x/a",
    "bronze/trips/month=2026-09/public_data_web_2026-09.csv",
)
LIST_CASES = [
    ("bronze/gbfs/station_status/", TREE[:2]),
    ("bronze/gbfs/station_status", TREE[:3]),
    ("bronze/gbfs/station_status/date=2026-10-15/hour=2", TREE[:2]),
    ("bronze/gbfs/station_status/date=2026-10-15/hour=22", TREE[1:2]),
    ("bronze/nada/", ()),
    ("nada/", ()),
    ("", TREE),
]


@pytest.mark.parametrize(("prefix", "expected"), LIST_CASES)
def test_local_list_prefix_semantics(tmp_path, prefix, expected):
    storage = LocalStorage(str(tmp_path))
    for path in TREE:
        storage.write_bytes(path, b"")
    assert storage.list(prefix) == list(expected)


class FakeDownload:
    def __init__(self, data):
        self.data = data

    def readall(self):
        return self.data


class FakeFileClient:
    def __init__(self, files, path):
        self.files, self.path = files, path

    def upload_data(self, data, overwrite=False):
        if self.path in self.files and not overwrite:
            raise FileExistsError(self.path)
        self.files[self.path] = bytes(data)

    def download_file(self):
        return FakeDownload(self.files[self.path])

    def exists(self):
        return self.path in self.files


class FakeDirectoryClient:
    def __init__(self, fs, path):
        self.fs, self.path = fs, path

    def exists(self):
        return self.path in self.fs.directories()


class FakePath:
    def __init__(self, name, is_directory):
        self.name, self.is_directory = name, is_directory


class FakeFileSystemClient:
    """La parte de FileSystemClient que usa AdlsStorage. Con namespace jerárquico los
    directorios existen como entradas propias y `get_paths` también los devuelve."""

    def __init__(self):
        self.files = {}

    def directories(self):
        dirs = set()
        for name in self.files:
            parts = name.split("/")[:-1]
            dirs.update("/".join(parts[: i + 1]) for i in range(len(parts)))
        return dirs

    def get_file_client(self, path):
        return FakeFileClient(self.files, path)

    def get_directory_client(self, path):
        return FakeDirectoryClient(self, path)

    def get_paths(self, path=None, recursive=True):
        if path and path not in self.directories():
            raise LookupError(f"ResourceNotFoundError simulado: {path}")
        base = f"{path}/" if path else ""
        entries = [FakePath(d, True) for d in self.directories() if d.startswith(base)]
        entries += [FakePath(f, False) for f in self.files if f.startswith(base)]
        return entries


def test_adls_write_read_exists_overwrite():
    fs = FakeFileSystemClient()
    storage = AdlsStorage("cuenta", "lake", file_system_client=fs)
    storage.write_bytes("bronze/a/b.bin", b"hola")
    storage.write_bytes("bronze/a/b.bin", b"adios")
    assert storage.read_bytes("bronze/a/b.bin") == b"adios"
    assert storage.exists("bronze/a/b.bin") and not storage.exists("bronze/a/c.bin")


@pytest.mark.parametrize(("prefix", "expected"), LIST_CASES)
def test_adls_list_matches_local_semantics(prefix, expected):
    fs = FakeFileSystemClient()
    storage = AdlsStorage("cuenta", "lake", file_system_client=fs)
    for path in TREE:
        storage.write_bytes(path, b"")
    assert storage.list(prefix) == list(expected)


def test_adls_builds_real_sdk_clients_without_network():
    pytest.importorskip("azure.storage.filedatalake")
    pytest.importorskip("azure.identity")
    storage = get_storage(Settings(backend="adls", adls_account="stecobici"))
    assert isinstance(storage, AdlsStorage)
    assert storage.fs.url.startswith("https://stecobici.dfs.core.windows.net/lake")


def test_get_storage_local(tmp_path):
    assert isinstance(get_storage(Settings(data_dir=str(tmp_path))), LocalStorage)


def test_get_storage_adls_requires_account():
    with pytest.raises(ValueError, match="ECOBICI_ADLS_ACCOUNT"):
        get_storage(Settings(backend="adls"))


def test_get_storage_rejects_unknown_backend():
    with pytest.raises(ValueError, match="ECOBICI_BACKEND"):
        get_storage(Settings(backend="s3"))
