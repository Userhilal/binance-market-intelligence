#!/usr/bin/env bash
# Run on the image's own Spark/PySpark 4.0.0, separate from the streaming driver.
set -euo pipefail
cd /home/jovyan/work
runtime=/home/jovyan/lakehouse/runtime/delta-4.0.0
if [[ ! -f "$runtime/delta/tables.py" ]]; then
    python -m pip install --disable-pip-version-check --no-deps --target "$runtime" delta-spark==4.0.0
fi
export PYTHONPATH="$runtime:/home/jovyan/work:${PYTHONPATH:-}"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
packages=io.delta:delta-spark_2.13:4.0.0
if [[ $1 == streaming/spark/0[34]* ]]; then
    packages+=,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0
fi
exec /usr/local/spark/bin/spark-submit --master 'local[2]' --driver-memory 1536m \
    --packages "$packages" --conf spark.jars.ivy=/home/jovyan/.ivy2 \
    --conf spark.sql.session.timeZone=UTC --conf spark.sql.shuffle.partitions=4 \
    --conf spark.databricks.delta.snapshotPartitions=4 --conf spark.ui.showConsoleProgress=false "$@"
