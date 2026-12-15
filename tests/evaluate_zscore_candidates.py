import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("ZScoreCandidateEvaluation")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    df = spark.read.format("delta").load(
        "/home/jovyan/lakehouse/silver/market_features"
    )

    required = [
        "symbol", "open_time_us",
        "log_return_1m", "return_zscore_5m"
    ]

    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    df = df.withColumn(
        "log_return_1m",
        F.col("log_return_1m").cast("double")
    ).withColumn(
        "_stored_zscore",
        F.col("return_zscore_5m").cast("double")
    ).cache()

    df.count()

    results = {}

    for n in [5, 20, 60]:

        w = (
            Window.partitionBy("symbol")
            .orderBy("open_time_us")
            .rowsBetween(-n, -1)
        )

        data = (
            df.withColumn(
                "_history_count",
                F.count("log_return_1m").over(w)
            )
            .withColumn(
                "_mean",
                F.avg("log_return_1m").over(w)
            )
            .withColumn(
                "_std",
                F.stddev_samp("log_return_1m").over(w)
            )
            .withColumn(
                "_zscore",
                F.when(
                    (F.col("_history_count") == n)
                    & (F.col("_std") > 0)
                    & F.col("log_return_1m").isNotNull(),
                    (
                        F.col("log_return_1m") -
                        F.col("_mean")
                    ) / F.col("_std")
                )
            )
            .withColumn(
                "_abs_zscore",
                F.abs("_zscore")
            )
            .cache()
        )

        data.count()

        valid = (
            F.col("_zscore").isNotNull()
            & (~F.isnan("_zscore"))
            & (F.abs("_zscore") < float("inf"))
        )

        summary = (
            data.groupBy("symbol")
            .agg(
                F.count("*").alias("total_candles"),

                F.sum(
                    F.when(
                        F.col("_history_count") < n, 1
                    ).otherwise(0)
                ).alias("insufficient_history"),

                F.sum(
                    F.when(
                        (F.col("_history_count") == n)
                        & (F.col("_std") == 0), 1
                    ).otherwise(0)
                ).alias("zero_stddev"),

                F.sum(
                    F.when(valid, 1).otherwise(0)
                ).alias("valid_zscores"),

                F.sum(
                    F.when(
                        valid & (F.col("_abs_zscore") > 2), 1
                    ).otherwise(0)
                ).alias("abs_zscore_gt_2"),

                F.sum(
                    F.when(
                        valid & (F.col("_abs_zscore") > 3), 1
                    ).otherwise(0)
                ).alias("abs_zscore_gt_3"),

                F.sum(
                    F.when(
                        valid & (F.col("_abs_zscore") > 5), 1
                    ).otherwise(0)
                ).alias("abs_zscore_gt_5")
            )
            .orderBy("symbol")
            .collect()
        )

        results[str(n)] = {}

        for row in summary:

            symbol = row["symbol"]

            subset = data.filter(
                (F.col("symbol") == symbol) & valid
            )

            quantiles = subset.approxQuantile(
                "_zscore",
                [0.01, 0.05, 0.50, 0.95, 0.99],
                0.001
            )

            abs_quantiles = subset.approxQuantile(
                "_abs_zscore",
                [0.50, 0.95, 0.99],
                0.001
            )

            metrics = {
                key: int(row[key])
                for key in [
                    "total_candles",
                    "insufficient_history",
                    "zero_stddev",
                    "valid_zscores",
                    "abs_zscore_gt_2",
                    "abs_zscore_gt_3",
                    "abs_zscore_gt_5"
                ]
            }

            metrics["zscore_quantiles"] = quantiles
            metrics["absolute_zscore_quantiles"] = abs_quantiles

            if n == 5:

                comparison = (
                    data.filter(
                        (F.col("symbol") == symbol)
                        & valid
                        & F.col("_stored_zscore").isNotNull()
                        & (~F.isnan("_stored_zscore"))
                    )
                    .agg(
                        F.count("*").alias("compared_rows"),
                        F.avg(
                            F.abs(
                                F.col("_zscore") -
                                F.col("_stored_zscore")
                            )
                        ).alias("mean_absolute_difference"),
                        F.max(
                            F.abs(
                                F.col("_zscore") -
                                F.col("_stored_zscore")
                            )
                        ).alias("max_absolute_difference"),
                        F.corr(
                            "_zscore", "_stored_zscore"
                        ).alias("correlation")
                    )
                    .first()
                    .asDict()
                )

                metrics["stored_5m_comparison"] = {
                    k: (
                        float(v) if v is not None
                        and k != "compared_rows"
                        else v
                    )
                    for k, v in comparison.items()
                }

            results[str(n)][symbol] = metrics

            print(f"\nLOOKBACK={n} SYMBOL={symbol}")
            print(json.dumps(metrics, indent=2))

        data.unpersist()

    report = {
        "investigation": "zscore_candidate_evaluation",
        "lookbacks": [5, 20, 60],
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "results": results,
        "status": "COMPLETED"
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "zscore_candidate_evaluation.json"
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2))

    print("\nREPORT:", output)
    print("ZSCORE_CANDIDATE_EVALUATION_COMPLETED")

finally:
    df.unpersist()
    spark.stop()
