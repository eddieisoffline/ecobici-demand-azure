"""Las versiones fijadas del entorno Spark no se desalinean entre archivos."""
import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).parents[1]
DOCKERFILE = (ROOT / "docker" / "spark" / "Dockerfile").read_text(encoding="utf-8")
ENTORNO = (ROOT / "docs" / "entorno.md").read_text(encoding="utf-8")


def extra(name: str) -> dict[str, str]:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    pins = pyproject["project"]["optional-dependencies"][name]
    return dict(pin.split("==") for pin in pins)


def dockerfile_arg(name: str) -> str:
    return re.search(rf"^ARG {name}=(\S+)$", DOCKERFILE, re.MULTILINE).group(1)


def test_pyproject_and_dockerfile_pin_the_same_versions():
    assert extra("spark") == {
        "pyspark": dockerfile_arg("PYSPARK_VERSION"),
        "delta-spark": dockerfile_arg("DELTA_VERSION"),
    }
    assert extra("trips") == {
        "pandas": dockerfile_arg("PANDAS_VERSION"),
        "numpy": dockerfile_arg("NUMPY_VERSION"),
    }
    assert extra("forecast") == {
        "statsmodels": dockerfile_arg("STATSMODELS_VERSION"),
        "scipy": dockerfile_arg("SCIPY_VERSION"),
        "pyarrow": dockerfile_arg("PYARROW_VERSION"),
    }


def test_docs_list_the_pinned_versions_and_base_image():
    for package, pinned in (extra("spark") | extra("trips") | extra("forecast")).items():
        assert f"`{package}=={pinned}`" in ENTORNO, package
    base_image = re.search(r"^FROM (\S+)$", DOCKERFILE, re.MULTILINE).group(1)
    assert "@sha256:" in base_image, "la imagen base va fijada por digest"
    assert f"`{base_image}`" in ENTORNO
