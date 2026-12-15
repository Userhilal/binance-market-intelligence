
import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BinanceDeltaSmokeTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

path = "/home/jovyan/lakehouse/tests/smoke_delta"

try:
    print("Spark version:", spark.version)

    # 1. Create test DataFrame
    df = spark.range(1000)

    # 2. Write Delta table
    df.write.format("delta").mode("overwrite").save(path)

    print("DELTA_WRITE_PASSED")

    # 3. Read Delta table
    result = spark.read.format("delta").load(path)

    count = result.count()

    assert count == 1000

    print("Row count:", count)
    print("DELTA_READ_PASSED")

    # 4. Verify transaction log
    assert os.path.isdir(f"{path}/_delta_log")

    print("DELTA_LOG_PASSED")

    # 5. Verify transaction history
    spark.sql(
        f"DESCRIBE HISTORY delta.`{path}`"
    ).select(
        "version",
        "timestamp",
        "operation"
    ).show(truncate=False)

    print("DELTA_TEST_PASSED")

finally:
    spark.stop()
