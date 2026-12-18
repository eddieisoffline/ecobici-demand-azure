"""Recolección local de GBFS: una corrida de `ecobici gbfs` por llamada.

La lanza el Programador de tareas de Windows cada 15 min con pythonw.exe, que no abre
ventana: una consola que aparece le quita el foco a un juego o app en pantalla completa.
Como pythonw no tiene consola, la salida se agrega a data/logs/gbfs_local_AAAA-MM.log.
Instalar o quitar la tarea: docs/recolector_gbfs.md, sección "Recolección local".
"""
from __future__ import annotations

import contextlib
import os
import socket
import sys
import time
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from ecobici.cli import main
from ecobici.config import Settings
from ecobici.http_client import HttpClient

ROOT = Path(__file__).resolve().parents[1]
NETWORK_WAIT = 60.0  # s: al despertar de la suspensión, el Wi-Fi tarda unos segundos en volver


def can_connect(host: str, port: int = 443, timeout: float = 3.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def wait_for_network(
    ready: Callable[[], bool],
    timeout: float = NETWORK_WAIT,
    step: float = 2.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> float | None:
    """Segundos que tardó la red en estar lista, o None si no llegó dentro de `timeout`."""
    start = clock()
    while not ready():
        if clock() - start >= timeout:
            return None
        sleep(step)
    return clock() - start


def run(
    log_dir: Path, http: HttpClient | None = None, wait: Callable[[], float | None] | None = None
) -> int:
    """Una corrida con la salida en el log del mes; devuelve 0, o 1 si algo falló.

    `wait` espera a que haya red antes de bajar (la tarea lo usa; las pruebas no).
    """
    now = datetime.now(UTC)
    log_dir.mkdir(parents=True, exist_ok=True)
    with (
        open(log_dir / f"gbfs_local_{now:%Y-%m}.log", "a", encoding="utf-8") as out,
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(out),
    ):
        print(f"--- {now:%Y-%m-%dT%H:%M:%SZ}")
        if wait is not None:
            waited = wait()
            if waited is None:
                print(f"red: sin conexión tras {NETWORK_WAIT:.0f} s; se intenta de todos modos")
            elif waited >= 1:
                print(f"red: lista tras {waited:.0f} s")
        try:
            main(["gbfs"], http=http)
        except SystemExit as exc:
            return int(exc.code or 0)
        except Exception:
            traceback.print_exc()
            return 1
    return 0


if __name__ == "__main__":
    os.environ.setdefault("ECOBICI_DATA_DIR", str(ROOT / "data" / "lake"))
    host = urlsplit(Settings.from_env().gbfs_discovery_url).hostname or ""
    sys.exit(run(ROOT / "data" / "logs", wait=lambda: wait_for_network(lambda: can_connect(host))))
