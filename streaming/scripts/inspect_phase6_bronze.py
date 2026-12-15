from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PATH = "/home/jovyan/lakehouse/bronze/binance_trades_realtime"

spark = (
    SparkSession.builder
    .appName("Phase6BronzeInspection")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

try:
    df = spark.read.format("delta").load(PATH)

    print("\n===== BRONZE SCHEMA =====")
    df.printSchema()

    print("\n===== ROW COUNT =====")
    print(df.count())

    print("\n===== AVAILABLE COLUMNS =====")
    print(df.columns)

    print("\n===== SAMPLE RECORDS =====")
    df.show(5, truncate=False)

    if "symbol" in df.columns:
        print("\n===== SYMBOL DISTRIBUTION =====")
        df.groupBy("symbol").count().show()

    if "is_valid_trade" in df.columns:
        print("\n===== VALIDATION STATUS =====")
        df.groupBy("is_valid_trade").count().show()

finally:
    spark.stop()
