import os

import pytest

# Toda la suite comparte una JVM. Con 1 GB (el valor por defecto) se quedó sin heap en el CI del
# 2026-12-15, al final de la suite: 2 GB, como los jobs locales, y sin guardar el detalle de
# los jobs, etapas y consultas anteriores (por defecto, los últimos 1,000 de cada uno).
TEST_CONF = {
    "spark.driver.memory": "2g",
    "spark.ui.retainedJobs": "20",
    "spark.ui.retainedStages": "20",
    "spark.ui.retainedTasks": "200",
    "spark.sql.ui.retainedExecutions": "20",
}


@pytest.fixture(scope="session")
def spark():
    # Fuera del contenedor no se intenta: el Java local (22) no está soportado por Spark 4.1.
    if os.getenv("ECOBICI_SPARK") != "1":
        pytest.skip("Spark + Delta corren en el contenedor: docker compose run --rm spark")
    from spark_jobs.session import get_spark

    session = get_spark("ecobici-tests", TEST_CONF)
    yield session
    session.stop()
