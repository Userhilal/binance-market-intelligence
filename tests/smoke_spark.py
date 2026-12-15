
import sys
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BinanceSparkSmokeTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Python version:", sys.version)
print("Spark version:", spark.version)
print("Spark master:", spark.sparkContext.master)

# Test de traitement
df = spark.range(1000)

count = df.count()

assert count == 1000

print("Row count:", count)
print("SPARK_TEST_PASSED")

spark.stop()
