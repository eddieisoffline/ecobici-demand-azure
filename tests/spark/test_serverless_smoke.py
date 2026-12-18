"""Prueba de humo (spark_jobs.smoke) sobre el lake de los fixtures, dentro del contenedor."""
from datetime import UTC, datetime

import pytest

pytest.importorskip("pyspark")  # fuera del contenedor no hay Spark: se salta todo el módulo

from spark_jobs import smoke  # noqa: E402
from tests.spark.test_silver import make_lake  # noqa: E402

pytestmark = pytest.mark.spark

NOW = datetime(2026, 11, 3, 18, tzinfo=UTC)


def by_check(results):
    return {r["check"]: r for r in results}


def test_all_checks_pass_on_the_fixture_lake(spark, tmp_path):
    _, lake = make_lake(tmp_path)
    results = by_check(smoke.run(spark, lake, bronze=True, now=NOW))
    failed = {k: r.get("error") for k, r in results.items() if r["status"] == smoke.FAILED}
    assert failed == {}
    assert results["metastore"]["status"] == smoke.SKIPPED  # solo existe en Databricks
    assert results["delta_merge"]["detail"] == {"version": 1, "inserted": 1, "updated": 1,
                                                "deleted": 1}
    assert results["restore_and_vacuum"]["detail"] == {"vacuumed": ["merge"]}
    assert results["bronze"]["detail"]["month"] == "2026-09"
    assert results["bronze"]["detail"]["snapshots"] == 2
    assert smoke.exit_code(list(results.values())) == 0


def test_tables_stay_inside_the_smoke_folder(spark, tmp_path):
    _, lake = make_lake(tmp_path)
    before = {p.name for p in (tmp_path / "lake").iterdir()}
    smoke.run(spark, lake, now=NOW)
    assert {p.name for p in (tmp_path / "lake").iterdir()} - before == {"_smoke"}
    assert {p.name for p in (tmp_path / "lake" / "_smoke" / "20261103T180000Z").iterdir()} == {
        "partitioned", "merge"}


def test_empty_bronze_fails_the_run(spark, tmp_path):
    results = by_check(smoke.run(spark, (tmp_path / "vacio").as_posix(), bronze=True, now=NOW))
    assert results["bronze"]["status"] == smoke.FAILED
    assert "manifiestos" in results["bronze"]["error"]
    assert smoke.exit_code(list(results.values())) == 1
