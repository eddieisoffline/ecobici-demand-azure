"""Detección de Databricks y códigos de salida en spark_jobs.session, sin Spark."""
from pathlib import Path

import pytest

from spark_jobs.session import fail_on_error, on_databricks, stop_spark

ROOT = Path(__file__).parents[1]


class FakeSpark:
    def __init__(self):
        self.stopped = False

    def stop(self):
        self.stopped = True


def test_on_databricks_reads_the_runtime_variable(monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    assert not on_databricks()
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.5.0")
    assert on_databricks()


def test_stop_spark_only_stops_the_local_session(monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    local = FakeSpark()
    stop_spark(local)
    assert local.stopped
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.5.0")
    managed = FakeSpark()
    stop_spark(managed)
    assert not managed.stopped


def test_fail_on_error_raises_so_databricks_marks_the_task_failed():
    assert fail_on_error(0) == 0
    with pytest.raises(SystemExit) as exc:
        fail_on_error(1)
    assert exc.value.code == 1


def test_job_mains_do_not_return_bare_error_codes():
    # Una python_wheel_task ignora lo que devuelve la entrada: un `return 1` no falla la tarea.
    for path in (ROOT / "spark_jobs").glob("*.py"):
        assert "    return 1 if" not in path.read_text(encoding="utf-8"), path.name
