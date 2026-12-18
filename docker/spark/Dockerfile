# Spark + Delta Lake para pruebas locales, alineado con Databricks Runtime 18 LTS
# (Ubuntu 24.04, Java 21, Python 3.12, Spark 4.1). Versiones y fuentes: docs/entorno.md.
# Se construye desde la raíz del repo: docker compose build spark
FROM eclipse-temurin:21.0.12.1_1-jre-noble@sha256:000fd431958bc81a24abe1e8e5f0f0fd3ae365a594bd50aadb20696805f9408c

# Deben coincidir con los extras "spark", "trips" y "forecast" de pyproject.toml (lo revisa
# tests/test_entorno.py).
ARG PYSPARK_VERSION=4.1.1
ARG DELTA_VERSION=4.3.1
ARG PANDAS_VERSION=2.2.3
ARG NUMPY_VERSION=2.1.3
ARG STATSMODELS_VERSION=0.14.4
ARG SCIPY_VERSION=1.15.3
ARG PYARROW_VERSION=21.0.0

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3.12 python3.12-venv \
    && rm -rf /var/lib/apt/lists/*

ENV VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1
RUN python3.12 -m venv /opt/venv \
    && pip install --no-cache-dir \
        "pyspark==${PYSPARK_VERSION}" "delta-spark==${DELTA_VERSION}" \
        "pandas==${PANDAS_VERSION}" "numpy==${NUMPY_VERSION}" \
        "statsmodels==${STATSMODELS_VERSION}" "scipy==${SCIPY_VERSION}" \
        "pyarrow==${PYARROW_VERSION}" "pytest>=8.0"

# Jars de Delta: se resuelven aquí una vez (con red) y se copian a pyspark/jars, así las
# pruebas corren sin red (docker-compose.yml usa network_mode: none). La fase "verify"
# confirma que Delta funciona solo con el classpath.
WORKDIR /opt/ecobici
COPY spark_jobs/ spark_jobs/
COPY docker/spark/warmup.py .
RUN python warmup.py resolve /tmp/ivy \
    && ls /tmp/ivy/jars \
    && cp /tmp/ivy/jars/io.delta_*.jar "$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')/" \
    && rm -rf /tmp/ivy \
    && ECOBICI_DELTA_JARS_IN_CLASSPATH=1 python warmup.py verify

ENV ECOBICI_DELTA_JARS_IN_CLASSPATH=1 \
    ECOBICI_SPARK=1
WORKDIR /workspace
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider"]
