# Historical anomaly detection · Phases 4 and 5

The one-minute BTCUSDT and ETHUSDT spot study covers **1 December 2025 through 30 November 2026 UTC**. Isolation Forest is the primary candidate, MiniBatch K-Means provides complementary alerts, and a rolling Z-score rule gives an interpretable baseline. No human-labelled outcomes are available. The comparison measures how often the detectors flag observations, how their scores change, where they agree and how well they find exceptionally wide candles.

## 1. Why 122 rows were excluded

The 24 monthly archives contain 525,600 minutes per symbol. All 1,051,200 observations remain in the historical feature table. The [preparation job](../../machine_learning/preparation/01_prepare_detection_dataset.py) requires all 21 inputs to be finite and present.

The 60-minute return baseline uses the 60 log returns **before** the current observation. Those returns require 61 earlier closes. On 1 December 2025 the first 61 observations per symbol, from 00:00 through 01:00 UTC inclusive, lack that history. The first usable observation is 01:01 UTC. Recomputing the features from the verified source CSVs identifies exactly those 122 excluded rows, leaving **1,051,078 prepared and scored observations**. The [source audit](../audit_historical_2025-12_2026-11.json) found no duplicate timestamps, missing minutes or malformed candles.

The [chronological split](phase4_preparation_audit.json) contains the following counts for each symbol.

| Split | First minute UTC | Last minute UTC | Rows per symbol |
|---|---|---|---:|
| Train | 2025-12-01 01:01 | 2026-08-13 12:18 | 367,878 |
| Validation | 2026-08-13 12:19 | 2026-10-07 06:09 | 78,831 |
| Test | 2026-10-07 06:10 | 2026-11-30 23:59 | 78,830 |

Each symbol has its own scaler and models. Fitting used 50,000 sampled observations from the first 80% of the training period. Calibration used 25,664 BTCUSDT and 25,663 ETHUSDT observations from the later 20%. The thresholds stayed fixed throughout validation and testing.

## 2. Rule sensitivity and feature stability

The baseline flags an observation when at least two of price, volume and trade activity reach the threshold, or the absolute 60-minute return Z-score reaches 8. The [sensitivity analysis](threshold_sensitivity.csv) keeps this override fixed.

| Rule threshold | BTCUSDT test alert rate | ETHUSDT test alert rate |
|---:|---:|---:|
| 3 | 2.3887% | 2.4864% |
| 4 | 1.2026% | 1.3637% |
| 5 | 0.7218% | 0.8296% |
| 6 | 0.4846% | 0.5658% |

At the configured threshold of 4, the training rates were 5,152 / 367,878 (1.4005%) for BTCUSDT and 6,386 / 367,878 (1.7359%) for ETHUSDT. Earlier figures of 2.6930% and 3.0355% correspond to threshold 3.

The [Z-score audit](../feature_engineering/zscore_stability_audit.csv) found zero mismatches against independently recomputed values and missingness for all six symbol/window combinations. A small denominator can still produce extreme values. The counts below use the strict condition 0 < sample standard deviation < 0.000001.

| Symbol | 5 minutes | 15 minutes | 60 minutes |
|---|---:|---:|---:|
| BTCUSDT | 2,514 | 271 | 4 |
| ETHUSDT | 0 | 0 | 0 |

All 21 variables are model inputs. The 5- and 15-minute return Z-scores divide by at least 0.000001, so the small denominators counted above can no longer create extreme values; both stay out of the price rule. Models read every Z-score through a signed log1p transform. The historical rule uses its original magnitude. The [floor sensitivity analysis](../feature_engineering/low_volatility_floor_impact.json) found that suppressing the 60-minute price signal below 0.000001 affects four BTC validation windows and leaves the composite alert totals unchanged. This diagnostic does not establish robustness under different market conditions.

## 3. Model comparison

The 99.5th percentile of the calibration scores sets each [model threshold](model_thresholds.json).

| Symbol | Isolation Forest | MiniBatch K-Means distance |
|---|---:|---:|
| BTCUSDT | 0.6234708663 | 3.4298762679 |
| ETHUSDT | 0.6157896887 | 3.3250584507 |

The [observed alert rates](model_comparison.csv) vary by period and detector.

| Split | Symbol | Rule | Isolation Forest | MiniBatch K-Means |
|---|---|---:|---:|---:|
| Validation | BTCUSDT | 1.2901% | 0.4097% | 0.5100% |
| Validation | ETHUSDT | 1.6047% | 0.5150% | 0.6026% |
| Test | BTCUSDT | 1.2026% | 0.5810% | 0.8575% |
| Test | ETHUSDT | 1.3637% | 0.6647% | 0.8867% |

The [monthly breakdown](monthly_test_score_drift.csv) covers 35,630 October and 43,200 November minutes per symbol. October starts at the test boundary on 7 October.

| Symbol | October K-Means alert rate | November K-Means alert rate | October distance p99 | November distance p99 |
|---|---:|---:|---:|---:|
| BTCUSDT | 0.3115% | 1.3079% | 2.7248 | 3.7126 |
| ETHUSDT | 0.4631% | 1.2361% | 2.7985 | 3.5762 |

Alert rates rise in November. The live monitoring job follows this shift every 15 minutes.

### Accuracy, precision, recall and F1

The [reference evaluation](reference_evaluation.csv) counts as positive a minute whose range (high − low) / open reaches the 99.5th training percentile of its market: 0.388% for BTCUSDT and 0.556% for ETHUSDT. The test period holds 449 and 373 such minutes. This is an observable reference, not a human label: an alert outside it can still be a real volume or activity anomaly. Accuracy is high for every detector because positives are rare; precision, recall and F1 carry the information.

| Symbol (test) | Detector | Accuracy | Precision | Recall | F1 |
|---|---|---:|---:|---:|---:|
| BTCUSDT | Z-score rule | 98.63% | 16.8% | 35.4% | 0.228 |
| BTCUSDT | Isolation Forest | 99.50% | 55.7% | 56.8% | 0.562 |
| BTCUSDT | MiniBatch K-Means | 99.26% | 39.8% | 59.9% | 0.478 |
| ETHUSDT | Z-score rule | 98.60% | 16.2% | 46.6% | 0.240 |
| ETHUSDT | Isolation Forest | 99.54% | 50.8% | 71.3% | 0.593 |
| ETHUSDT | MiniBatch K-Means | 99.30% | 37.5% | 70.2% | 0.489 |

## 4. Detector overlap and case studies

[Pairwise Jaccard similarity](model_overlap_test.csv) is the intersection of flagged minutes divided by their union.

| Comparison | BTCUSDT | ETHUSDT |
|---|---:|---:|
| Rule and Isolation Forest | 27.12% | 28.54% |
| Rule and K-Means | 13.49% | 13.65% |
| Isolation Forest and K-Means | 37.79% | 37.26% |

The [top 50 per detector and symbol](top_anomalies_test.csv) contain 300 entries. All 300 timestamps, closes, log returns, base volumes and trade counts match the raw candles.

Two [BTCUSDT case studies](event_model_case_study.csv) triggered all three detectors. On 24 January at 13:59 UTC, the log return was −0.1884%, volume was 46.29176 BTC and 4,853 trades occurred. On 11 January at 08:56 UTC, the log return was +0.1055%, volume was 43.68349 BTC and 4,136 trades occurred. Both events fell in the training period. The fitting and calibration jobs excluded their five-minute neighbourhoods on each side. They remain retrospective examples.

## 5. Reproduce the checks

From the repository root, with the monthly archives, CSVs and reports present, run the read-only verifier with NumPy installed.

```powershell
python tests/verify_history.py
```

In the configured Spark container, the optional model check loads the trusted joblib bundles, rescores all 157,660 test rows, and checks thresholds, counts, ranking, overlap and monthly rates.

```powershell
docker compose exec -T spark python tests/verify_history.py --models
```

The [limitations](limitations_and_risks.md) explain what the reference can and cannot prove. The separate five-minute forecast has a different target and evaluation protocol.
