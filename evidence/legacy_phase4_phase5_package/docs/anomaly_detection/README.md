# Binance Market Anomaly Detection — Phase 4 & Phase 5

This package extends the existing Binance project. It reads the engineered
Delta dataset and does **not** download, synthesize, or modify the raw Binance
candles or the existing Silver feature table.

## Existing project assumptions

- Windows repository: `C:\Users\hindh\projects\binance-market-anomaly`
- Docker Compose service: `spark`
- Spark: 4.0.0
- Delta: 4.0.0 (`io.delta:delta-spark_2.13:4.0.0`)
- Existing feature Delta:
  `/home/jovyan/lakehouse/silver/market_features`
- Symbols: BTCUSDT and ETHUSDT
- Interval: 1 minute
- Existing engineered features: 21
- Existing engineered rows: 1,051,200

The scripts expect the repository to be mounted in the Spark container at
`/home/jovyan/work`, consistent with the existing feature-engineering job.

## Phase 4 — anomaly detection preparation

### 1. Verify the rolling Z-scores and known events

`machine_learning/validation/02_validate_zscores_and_events.py`

- Recomputes log returns and 5m/15m/60m rolling statistics from raw columns
  in the engineered Delta table.
- Filters event rows using `open_time_us` (BIGINT microseconds), not the
  `open_time` timestamp.
- Checks one-minute continuity and compares stored versus recomputed features.
- Reports Z-score distributions and rows with very small rolling return
  standard deviations.
- Writes:
  - `docs/anomaly_detection/phase4_validation_audit.json`
  - `docs/anomaly_detection/zscore_diagnostics.csv`
  - `docs/anomaly_detection/event_verification.csv`

The low-standard-deviation floor is a diagnostic only; it is not used to
silently alter the existing feature values.

### 2. Prepare the detection datasets

`machine_learning/preparation/01_prepare_detection_dataset.py`

- Retains only rows with complete, finite model inputs.
- Does not fill missing values with zero and does not create synthetic data.
- Applies signed `log1p` transforms to heavy-tailed changes and Z-score
  features; original columns remain available for interpretation.
- Excludes `return_zscore_5m` and `return_zscore_15m` from model inputs because
  event verification exposed sensitivity to near-zero short-window return
  standard deviations. `return_zscore_60m` remains available.
- Creates chronological, per-symbol splits:
  - Train: first 70%
  - Validation: next 15%
  - Test: final 15%
- Excludes a +/-5-minute neighbourhood around the two selected January
  case-study events from model fitting and threshold calibration. Those rows
  remain in the scored output for retrospective inspection.
- Creates a transparent rule-based baseline:
  - Price signal: `abs(return_zscore_60m) >= 4`
  - Volume signal: 15m or 60m volume Z-score `>= 4`
  - Activity signal: 15m or 60m trade-count Z-score `>= 4`
  - Alert: at least two signal families, or an extreme 60m price Z-score
    `>= 8`

These thresholds are provisional engineering thresholds for candidate
generation and sensitivity review, not market-wide truths or labelled
ground truth.

Writes:
- Delta: `/home/jovyan/lakehouse/gold/anomaly_detection/prepared`
- `docs/anomaly_detection/phase4_preparation_audit.json`
- `docs/anomaly_detection/detection_dataset_summary.csv`

## Phase 5 — machine learning and evaluation

`machine_learning/detection/01_train_evaluate_anomaly_models.py`

Three detectors are compared:

1. Rule-based rolling Z-score baseline.
2. Isolation Forest, fitted independently for BTCUSDT and ETHUSDT.
3. MiniBatch K-Means distance, fitted independently for BTCUSDT and ETHUSDT.

### Leakage-safe model protocol

- Models fit on the first 80% of the training period.
- The later 20% of the training period calibrates score thresholds.
- Thresholds are the 99.5th percentile of the calibration scores.
- Validation and test periods are not used to fit models or calibrate
  thresholds.
- Scaling uses `RobustScaler`, fitted only on the model-fit sample.
- Inference is batched through Spark RDD partitions to avoid collecting the
  full million-row dataset into driver memory.

### Evaluation policy

There are no labelled anomaly outcomes in the current dataset. Therefore,
accuracy, precision, recall, F1 and ROC-AUC are **not** reported.

The evaluation reports:
- Alert counts and alert rates on validation and test.
- Test score distributions.
- Jaccard overlap between detectors.
- Top-ranked test candidates per symbol and detector.
- Whether the two manually selected January 2026 events are flagged. These
  events are in the train time period, so they are retrospective case studies,
  not independent held-out test examples; their +/-5-minute neighbourhoods
  are excluded from model fitting and calibration.

The two known events are case studies only; they do not establish general
model precision or recall.

Writes:
- Delta: `/home/jovyan/lakehouse/gold/anomaly_detection/scored`
- Model artifacts: `models/anomaly_detection/`
- `docs/anomaly_detection/model_thresholds.json`
- `docs/anomaly_detection/model_comparison.csv`
- `docs/anomaly_detection/model_overlap_test.csv`
- `docs/anomaly_detection/test_score_distributions.csv`
- `docs/anomaly_detection/top_anomalies_test.csv`
- `docs/anomaly_detection/event_model_case_study.csv`
- `docs/anomaly_detection/phase5_evaluation_report.json`

## Run everything from Windows PowerShell

1. Extract the ZIP contents directly into the existing repository root. The
   archive paths are already relative to the repo root; allow the new files to
   merge into the existing folders.
2. Open PowerShell in:
   `C:\Users\hindh\projects\binance-market-anomaly`
3. Run:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\run_phase4_phase5.ps1
```

The runner installs the scikit-learn dependencies inside the Spark container,
then executes Phase 4 validation, dataset preparation and Phase 5 training
and evaluation in order.

You can also run the pure policy unit tests from the repository root:

```powershell
python -m unittest tests.test_phase45_policy -v
```

## Important interpretation

- A very large short-window return Z-score can be caused by an almost-zero
  rolling standard deviation. It should not be interpreted literally without
  checking the denominator and neighbouring candles.
- The 5m and 15m return Z-scores are retained in the original Silver dataset
  for auditability, but excluded from the primary rule detector and ML inputs.
- No model output is a trading signal or investment recommendation.
- The package does not overwrite the existing Silver Delta dataset. It writes
  separate Gold datasets and model/report artifacts.
