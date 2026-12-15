# Threshold and evaluation policy

## Rule baseline

The first detector is intentionally interpretable and is used as a baseline,
not as a supervised label generator.

| Signal family | Candidate condition |
|---|---|
| Price | `abs(return_zscore_60m) >= 4` |
| Volume | `volume_zscore_15m >= 4` or `volume_zscore_60m >= 4` |
| Trading activity | `trades_zscore_15m >= 4` or `trades_zscore_60m >= 4` |

A candidate is raised when at least two signal families fire, or when the
absolute 60-minute return Z-score is at least 8.

The 5-minute return Z-score is deliberately excluded from the rule detector.
The 5-minute and 15-minute return Z-scores are excluded from ML model inputs
until their near-zero denominator behaviour is resolved and documented.
Their values remain in the original Silver table for audit.

## Model thresholds

Isolation Forest and MiniBatch K-Means are trained independently for each
symbol. Their anomaly-score thresholds are calibrated at the 99.5th percentile
of a later chronological calibration slice inside the training period.

This percentile is an initial alert-budget setting, not a claim that exactly
0.5% of all market candles are true anomalies. Validation and test are scored
with the frozen training-derived thresholds.

## Data split

Per symbol, chronological time split:
- 70% train
- 15% validation
- 15% test

Inside train:
- first 80%: model fitting
- final 20%: threshold calibration

## Evaluation without labels

The dataset has no confirmed anomaly labels. Do not report classification
accuracy, precision, recall, F1 or ROC-AUC. Use alert rate, score distribution,
temporal holdout stability, detector agreement, top-event review and the two
known real-event case studies. Manual review is needed before any operational
use.


## January 2026 case-study handling

The two manually selected events are inside the chronological training period.
Their exact candles and a five-minute neighbourhood on either side are excluded
from model fitting and threshold calibration, but are retained for scoring and
retrospective review. They are not independent held-out test examples because
the models are trained on the wider training time period. Test-period model
comparison remains separate.
