#!/usr/bin/env bash
# Run on the image's own Spark/PySpark 4.0.0, separate from the streaming driver.
set -euo pipefail
cd /home/jovyan/work
runtime=/home/jovyan/lakehouse/runtime/python-locked
test -f "$runtime/delta/tables.py"
export PYTHONPATH="/usr/local/spark/python/lib/pyspark.zip:/usr/local/spark/python/lib/py4j-0.10.9.9-src.zip:$runtime:/home/jovyan/work"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
# The Kafka connector is always listed, so that Install downloads it and the first Live does not wait.
packages=io.delta:delta-spark_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0
master='local[2]'
# The live driver runs Bronze, Silver and Gold queries together: measured at 200 % CPU
# with local[2] (two task slots saturated) while the container is allowed 3 CPUs.
if [[ $1 == streaming/spark/03_run_phase6_pipeline.py ]]; then master='local[3]'; fi
exec /usr/local/spark/bin/spark-submit --master "$master" --driver-memory 1536m \
    --packages "$packages" --conf spark.jars.ivy=/home/jovyan/.ivy2 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    --conf spark.sql.session.timeZone=UTC --conf spark.sql.shuffle.partitions=4 \
    --conf spark.databricks.delta.snapshotPartitions=4 --conf spark.ui.showConsoleProgress=false "$@"
