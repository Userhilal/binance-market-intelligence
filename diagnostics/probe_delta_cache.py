"""Synthetic Delta cache invalidation probe; never reads market tables."""
import argparse,json,tempfile
from pathlib import Path
from pyspark.sql import SparkSession,functions as F,types as T

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True);a=p.parse_args()
    if a.output.exists():raise ValueError("Existing probe preserved")
    spark=SparkSession.builder.appName("SyntheticDeltaCacheProbe").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    cases=[]
    try:
        with tempfile.TemporaryDirectory() as folder:
            for kind in ("persist","local_checkpoint"):
                path=str(Path(folder)/kind)
                spark.range(8,numPartitions=2).write.format("delta").save(path)
                evaluations=spark.sparkContext.accumulator(0)
                def observed(value):
                    evaluations.add(1)
                    return int(value)
                frame=spark.read.format("delta").load(path).select(F.udf(observed,T.LongType())("id").alias("x"))
                frozen=frame.persist() if kind=="persist" else frame.localCheckpoint(eager=True)
                first=frozen.agg(F.sum("x")).first()[0];before=evaluations.value
                spark.range(8,9,numPartitions=1).write.format("delta").mode("append").save(path)
                second=frozen.agg(F.sum("x")).first()[0];after_append=evaluations.value
                spark.catalog.clearCache()
                third=frozen.agg(F.sum("x")).first()[0];after_clear=evaluations.value
                cases.append(dict(mode=kind,first_sum=first,sum_after_append=second,sum_after_clear=third,
                    evaluations_before=before,evaluations_after_append=after_append,evaluations_after_clear=after_clear))
                frozen.unpersist()
        report=dict(scope="Synthetic cache semantics only; not market observations or a controlled performance benchmark",cases=cases)
        a.output.parent.mkdir(parents=True,exist_ok=True);a.output.write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")
        print(json.dumps(report,indent=2))
    finally:spark.stop()
if __name__=="__main__":main()
