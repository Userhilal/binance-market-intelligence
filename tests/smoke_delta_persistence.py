
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BinanceDeltaPersistenceTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

path = "/home/jovyan/lakehouse/tests/smoke_delta"

try:
    # Read existing table without rewriting it
    df = spark.read.format("delta").load(path)

    count = df.count()

    assert count == 1000, f"Expected 1000 rows, got {count}"

    print("Persisted rows:", count)

    # Verify transaction history
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")

    history.select(
        "version",
        "timestamp",
        "operation"
    ).show(truncate=False)

    print("DELTA_PERSISTENCE_TEST_PASSED")

finally:
    spark.stop()
