"""Paquete de despliegue de la Function (tools/package_function.py), sin Azure."""
import importlib.util
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
spec = importlib.util.spec_from_file_location("package_function",
                                              ROOT / "tools" / "package_function.py")
package_function = importlib.util.module_from_spec(spec)
spec.loader.exec_module(package_function)


def test_package_has_the_app_and_the_ecobici_package(tmp_path):
    out = package_function.build(tmp_path / "function")
    assert {p.name for p in out.iterdir()} == {
        "function_app.py", "host.json", "requirements.txt", "ecobici", package_function.MARKER}
    assert (out / "ecobici" / "trips_ingest.py").is_file()
    assert not list(out.rglob("__pycache__"))


def test_package_imports_with_the_three_timers(tmp_path, monkeypatch):
    pytest.importorskip("azure.functions")
    out = package_function.build(tmp_path / "function")
    monkeypatch.syspath_prepend(str(out))
    for name in [m for m in sys.modules if m == "ecobici" or m.startswith("ecobici.")]:
        monkeypatch.delitem(sys.modules, name)
    spec = importlib.util.spec_from_file_location("packaged_app", out / "function_app.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert sys.modules["ecobici"].__file__.startswith(str(out))   # el ecobici del paquete
    names = sorted(f.get_function_name() for f in module.app.get_functions())
    assert names == ["gbfs_collector", "risk_live", "trips_fetcher"]
    assert (out / "ecobici" / "live_risk.py").is_file()
    requirements = (out / "requirements.txt").read_text(encoding="utf-8")
    assert "numpy>=2.1,<3" in requirements   # ecobici.risk lo importa


def test_rebuild_replaces_its_own_output_but_not_other_folders(tmp_path):
    out = package_function.build(tmp_path / "function")
    (out / "stale.txt").write_text("viejo")
    package_function.build(out)
    assert not (out / "stale.txt").exists()
    other = tmp_path / "otra"
    other.mkdir()
    (other / "importante.txt").write_text("no borrar")
    with pytest.raises(SystemExit, match="no se toca"):
        package_function.build(other)
    assert (other / "importante.txt").exists()


def test_wheel_entry_points_point_to_existing_mains():
    scripts = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))[
        "project"]["scripts"]
    jobs = {name: target for name, target in scripts.items() if name != "ecobici"}
    assert set(jobs) == {"ecobici-silver", "ecobici-gold", "ecobici-forecast", "ecobici-risk",
                         "ecobici-contracts", "ecobici-smoke", "ecobici-export"}
    for target in jobs.values():
        module, func = target.split(":")
        source = (ROOT / Path(*module.split("."))).with_suffix(".py").read_text(encoding="utf-8")
        assert f"def {func}(" in source, target


def test_wheel_version_matches_the_package():
    # La versión de la wheel sube con cada wheel nueva para serverless (docs/despliegue.md).
    from ecobici import __version__

    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["version"] == __version__


def test_deploy_only_follows_the_ci_of_a_push_to_this_repo():
    # workflow_run tiene acceso a los secrets aunque el CI venga del pull request de un fork.
    text = (ROOT / ".github" / "workflows" / "deploy.yml").read_text(encoding="utf-8")
    condition = " ".join(text.split("if: >-")[1].split("runs-on:")[0].split())
    assert "github.event.workflow_run.event == 'push' &&" in condition
    assert "workflow_run.head_repository.full_name == github.repository" in condition
