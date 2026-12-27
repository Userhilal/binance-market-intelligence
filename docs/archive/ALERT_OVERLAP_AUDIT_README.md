# Binance alert-overlap audit

This package adds a reproducible pairwise overlap audit for the three Phase 5
detectors: Isolation Forest, MiniBatch K-Means, and the rule-based baseline.

## Files

- `machine_learning/validation/03_alert_overlap_audit.py`
  Reads the scored Gold Delta table, validates binary alert flags, computes
  pairwise intersections/unions/Jaccard scores for every symbol and split, and
  writes the CSV report. It does not modify the Delta table or trained models.
- `docs/anomaly_detection/alert_overlap_matrix.csv`
  Complete six-row matrix based on the successful Spark aggregate output shared
  in the conversation. The validation and test pairwise values agree with the
  previously generated `model_overlap_test.csv`. The script recomputes all
  values directly from the scored Delta table when run.

## Install into the repository

Extract this ZIP at the root of
`C:\Users\hindh\projects\binance-market-anomaly`, preserving folders.
It adds the script and report without replacing existing files.

## Run from PowerShell

From the repository root, with Docker Compose and the Spark container running:

```powershell
docker compose exec -T spark /usr/local/spark/bin/spark-submit `
    --master "local[1]" `
    --packages io.delta:delta-spark_2.13:4.0.0 `
    --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" `
    --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" `
    --conf "spark.sql.session.timeZone=UTC" `
    /home/jovyan/work/machine_learning/validation/03_alert_overlap_audit.py
```

Expected output:

```text
ALERT_OVERLAP_AUDIT_COMPLETED
```

The script reads `config/anomaly_detection.json`, including
`scored_delta_path` and `report_dir`. It expects the scored table to contain
`symbol`, `split`, `iforest_alert`, `kmeans_alert`, and `rule_alert`.

## Commit the new files

```powershell
git add machine_learning/validation/03_alert_overlap_audit.py
git add docs/anomaly_detection/alert_overlap_matrix.csv
git commit -m "feat: add reproducible detector alert overlap audit"
git status
```

## Interpretation

Jaccard is `intersection / union`. It measures agreement between two detectors,
not predictive accuracy. There is no labelled anomaly ground truth, so overlap
must not be presented as precision, recall, or model accuracy.
