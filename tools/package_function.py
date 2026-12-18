"""Arma el paquete de despliegue de la Azure Function (docs/infra.md).

    python tools/package_function.py dist/function

Copia `functions/function_app.py`, `host.json` y `requirements.txt`, y el paquete `src/ecobici`
al lado: `requirements.txt` instala las dependencias de PyPI en la compilación remota, pero no
`ecobici`. Lo usa el workflow de despliegue (.github/workflows/deploy.yml).

Solo vuelve a crear una carpeta de salida que esté vacía o que haya armado este mismo script
(tiene el archivo MARKER); cualquier otra la deja intacta y falla.
"""
from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
APP_FILES = ("function_app.py", "host.json", "requirements.txt")
MARKER = ".ecobici-function-package"
IGNORE = shutil.ignore_patterns("__pycache__", "*.pyc")


def build(out: Path, root: Path = ROOT) -> Path:
    out = out.resolve()
    if out.exists():
        if any(out.iterdir()) and not (out / MARKER).exists():
            raise SystemExit(f"{out} existe y no lo armó este script: no se toca")
        shutil.rmtree(out)
    out.mkdir(parents=True)
    for name in APP_FILES:
        shutil.copy2(root / "functions" / name, out / name)
    shutil.copytree(root / "src" / "ecobici", out / "ecobici", ignore=IGNORE)
    (out / MARKER).write_text("armado por tools/package_function.py\n", encoding="utf-8")
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Paquete de despliegue de la Function.")
    parser.add_argument("out", type=Path, help="carpeta de salida, p. ej. dist/function")
    args = parser.parse_args(argv)
    out = build(args.out)
    print(f"paquete en {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
