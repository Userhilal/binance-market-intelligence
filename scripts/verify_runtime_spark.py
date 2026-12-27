"""Check driver/worker versions and load only the anomaly bundles tracked in this clone.
This is an artifact/runtime probe, not historical feature parity or live acceptance.
"""
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession


def versions(_=None):
    import numpy, pandas, scipy, sklearn, joblib, numba, pyspark
    from importlib.metadata import version
    result = {m.__name__: m.__version__ for m in (numpy, pandas, scipy, sklearn, joblib, numba, pyspark)}
    result['delta-spark'] = version('delta-spark')
    expected = dict(numpy='2.2.6', pandas='2.2.3', scipy='1.15.3', sklearn='1.7.1', joblib='1.5.1', numba='0.61.2', pyspark='4.0.0')
    expected['delta-spark'] = '4.0.0'
    if result != expected:
        raise RuntimeError(f'Runtime version mismatch: {result}; expected {expected}')
    return result


def main():
    spark = SparkSession.builder.appName('DriverWorkerArtifactProbe').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try:
        driver = versions()
        workers = spark.sparkContext.parallelize([1, 2], 2).map(versions).collect()
        import joblib
        from streaming.common.phase6_contract import ML_FEATURES
        bundles = {}
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            path = Path(__file__).resolve().parents[1] / 'models/anomaly_detection' / (symbol.lower() + '_anomaly_models.joblib')
            bundle = joblib.load(path)
            assert bundle['symbol'] == symbol
            assert bundle['feature_columns'] == ML_FEATURES
            assert bundle['scaler'].n_features_in_ == len(ML_FEATURES) == 21
            assert bundle['isolation_forest'].n_features_in_ == len(ML_FEATURES) == 21
            assert bundle['kmeans'].n_features_in_ == len(ML_FEATURES) == 21
            bundles[symbol] = {'features': bundle['feature_columns'], 'iforest_threshold': float(bundle['iforest_threshold']), 'kmeans_threshold': float(bundle['kmeans_threshold'])}
        print(json.dumps({'driver': driver, 'workers': workers, 'bundles': bundles}, indent=2))
        print('DRIVER_WORKER_ARTIFACT_PROBE_PASS; historical parity not exercised')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
