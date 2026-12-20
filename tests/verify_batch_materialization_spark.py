"""Synthetic eight-row test: consume a batch once even if Delta invalidates SQL caches."""
import importlib
from contextlib import ExitStack
import sys
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession, functions as F, types as T
pipeline=importlib.import_module('streaming.spark.03_run_phase6_pipeline')


class BatchMaterializationTests(unittest.TestCase):
    def test_sql_cache_invalidation_does_not_recompute_input(self):
        spark=SparkSession.builder.appName('SyntheticBatchMaterialization').getOrCreate()
        spark.sparkContext.setLogLevel('ERROR')
        try:
            evaluations=spark.sparkContext.accumulator(0)
            def observed(value):
                evaluations.add(1)
                return int(value)
            batch=spark.range(8,numPartitions=2).select(F.udf(observed,T.LongType())('id').alias('x'))
            def business_job(session,materialized,*unused):
                session.catalog.clearCache()  # Delta writes invalidate dependent SQL caches.
                self.assertEqual(materialized.agg(F.sum('x')).first()[0],28)
            with patch.object(pipeline,'_write_gold',business_job):
                pipeline._process_gold_batch(spark,batch,0,None,None,None)
            print('OBSERVED_SOURCE_EVALUATIONS',evaluations.value)
            self.assertEqual(evaluations.value,8,'Batch input was recomputed after SQL cache invalidation')
        finally:
            spark.stop()


    def test_derived_context_is_fixed_when_source_delta_changes(self):
        spark=SparkSession.builder.appName("SyntheticDerivedContextPin").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        try:
            with tempfile.TemporaryDirectory() as folder, ExitStack() as cleanup:
                path=str(Path(folder)/"source")
                spark.range(8,numPartitions=2).write.format("delta").save(path)
                evaluations=spark.sparkContext.accumulator(0)
                def observed(value):
                    evaluations.add(1)
                    return int(value)
                source=spark.read.format("delta").load(path)
                derived=source.select(F.udf(observed,T.LongType())("id").alias("x"))
                pinned=pipeline._pin_batch_frame(derived,cleanup)
                self.assertEqual(pinned.agg(F.sum("x")).first()[0],28)
                spark.range(8,9,numPartitions=1).write.format("delta").mode("append").save(path)
                spark.catalog.clearCache()
                self.assertEqual(pinned.agg(F.sum("x")).first()[0],28)
                self.assertEqual(evaluations.value,8)
                self.assertEqual(spark.read.format("delta").load(path).count(),9)
                print("DERIVED_CONTEXT_PINNED_DURING_DELTA_APPEND_PASS")
        finally:spark.stop()

    def test_watermarked_state_is_fully_consumed_across_batches(self):
        spark=SparkSession.builder.appName('SyntheticStatefulBatchMaterialization').getOrCreate()
        spark.sparkContext.setLogLevel('ERROR')
        try:
            with tempfile.TemporaryDirectory() as folder:
                root=Path(folder);source=root/'input';source.mkdir()
                rows=[dict(symbol=s,event_time=f'2025-01-01T00:{m:02d}:00Z')
                      for s in ('BTCUSDT','ETHUSDT') for m in (0,0,5,5)]
                (source/'events.json').write_text('\n'.join(json.dumps(r) for r in rows)+'\n')
                stream=spark.readStream.schema('symbol string,event_time timestamp').json(str(source))
                grouped=(stream.withWatermark('event_time','2 minutes')
                         .groupBy('symbol',F.window('event_time','1 minute')).count())
                observed=[]
                def business_job(session,materialized,*unused):
                    session.catalog.clearCache()
                    observed.extend(r.asDict() for r in materialized.collect())
                with patch.object(pipeline,'_write_gold',business_job):
                    query=(grouped.writeStream.outputMode('append')
                           .option('checkpointLocation',str(root/'checkpoint'))
                           .foreachBatch(lambda frame,bid:pipeline._process_gold_batch(spark,frame,bid,None,None,None))
                           .trigger(availableNow=True).start())
                    try:
                        self.assertTrue(query.awaitTermination(90),'Stateful fixture did not finish within its bound')
                    finally:
                        if query.isActive:query.stop()
                self.assertEqual(sum(r['count'] for r in observed),4)
                self.assertEqual({r['symbol'] for r in observed},{'BTCUSDT','ETHUSDT'})
                print('STATEFUL_AVAILABLE_NOW_FULL_CONSUMPTION_PASS',len(observed))
        finally:
            spark.stop()


if __name__=='__main__':unittest.main()
