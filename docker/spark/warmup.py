"""Prepara la imagen de Spark.

    python warmup.py resolve <dir_ivy>  # resuelve los jars de Delta con Ivy (usa red)
    python warmup.py verify             # Delta solo con el classpath, sin spark.jars.packages

Ambas fases escriben y leen una tabla Delta mínima.
"""
import sys
import tempfile

from spark_jobs.session import get_spark


def main(argv: list[str]) -> None:
    phase = argv[0]
    extra = {"spark.jars.ivy": argv[1]} if phase == "resolve" else {}
    spark = get_spark(f"warmup-{phase}", extra)
    with tempfile.TemporaryDirectory() as tmp:
        spark.range(3).write.format("delta").save(f"{tmp}/t")
        assert spark.read.format("delta").load(f"{tmp}/t").count() == 3
    print(f"warmup {phase}: Spark {spark.version}, Delta OK")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
