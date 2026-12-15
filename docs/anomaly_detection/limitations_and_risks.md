# Limits of the historical anomaly study

## Interpreting alerts

The study has no confirmed historical anomaly labels. Scores measure unusual market activity under each detector. Agreement among detectors can help prioritize review. Estimating precision, recall, F1, accuracy or ROC-AUC would require an independently labelled set of both flagged and unflagged observations. The separately trained five-minute forecast has its own measurable outcome.

The [January BTCUSDT events](event_model_case_study.csv) are retrospective examples within the training period. Although fitting and calibration excluded their five-minute neighbourhoods on each side, they cannot serve as independent test cases. The [top-ranked test candidates](top_anomalies_test.csv) match their source candles. Determining whether any of these candidates correspond to a genuine incident requires further evidence.

## Rolling windows and exclusions

The [preparation audit](phase4_preparation_audit.json) records 1,051,078 prepared rows from 1,051,200 historical candles. The first 61 minutes per symbol on 1 December 2025 lack 60 complete prior log returns. The [offline verification](../../tests/verify_history.py) checks that only those 122 observations are excluded. After a gap in a stream, a new uninterrupted window is needed before scoring resumes.

The [Z-score checks](../feature_engineering/zscore_stability_audit.csv) reproduce the historical calculations, including extreme values associated with very small denominators. The 5- and 15-minute return Z-scores are excluded from the price rule and ML vector. The 60-minute return Z-score remains in the vector with a signed log1p transform. Four BTCUSDT validation windows have positive 60-minute standard deviations below 0.000001. Suppressing those price signals left the historical composite alert totals unchanged in the [sensitivity audit](../feature_engineering/low_volatility_floor_impact.json). Future periods may behave differently.

## Alert rates over time

At [threshold 4](threshold_sensitivity.csv), the rule alerted on 1.4005% of BTCUSDT training minutes, 1.2901% of validation minutes and 1.2026% of test minutes. The ETHUSDT rates were 1.7359%, 1.6047% and 1.3637% respectively.

The [monthly audit](monthly_test_score_drift.csv) shows K-Means alert rates rising from 0.3480% to 1.4236% for BTCUSDT and from 0.6147% to 1.3148% for ETHUSDT between the October test interval and November. Both November 99th-percentile distances exceeded their fitted thresholds. The cause of this shift remains uncertain. Monitor future score distributions and alert volumes, and reserve fresh chronological data for any recalibration.

Spark's original [test score summary](test_score_distributions.csv) used an approximate quantile rank tolerance of 0.001. The p99.9 values equal the maxima and cannot support precise tail comparisons. The current evaluation code uses exact test ranks when run again.

## Scope

Coverage is limited to one year of BTCUSDT and ETHUSDT spot data at one-minute resolution. Results can vary across assets, intervals and market regimes. The [historical assessment](FINAL_PHASE4_PHASE5_ASSESSMENT.md) documents the experiment. Reliability under sustained live traffic, recovery after interruptions and alert handling require separate operational evidence.
