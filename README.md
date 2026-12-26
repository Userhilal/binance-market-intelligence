# Binance Market Monitoring

Plateforme Big Data pour BTCUSDT et ETHUSDT : transactions Binance réelles, traitement Spark/Delta, détection d’anomalies et classification distincte du risque de forte volatilité à cinq minutes.

```text
Binance Vision (12 mois, 1 min) ──► Bronze ► Silver ► Gold historiques ─┐
                                                                        ├─► 21 variables partagées
Binance Spot WebSocket ► Kafka ► Spark ► Bronze ► Silver ► Gold 1 min ──┘        │
                                    │                                            │
                            quarantaine (invalides, minutes partielles)          │
                                                                                 │
   Branche 1 · anomalies : Isolation Forest, MiniBatch K-Means, règle Z-score ◄──┤
        └─► scores et alertes Delta ► Kafka                                      │
   Branche 2 · risque à +5 min : RandomForestClassifier Spark MLlib ◄────────────┘
        └─► registre des prévisions ► performance réelle

   Superset : prix, volumes, anomalies, risque      Grafana : débit, latence, erreurs, jobs, dérive
```

Les deux branches sont indépendantes : aucune sortie d’anomalie n’entre dans le classifieur de risque. Le code qui calcule les 21 variables est le même pour l’historique et le direct : `machine_learning/features/market_features.py`.

- [Matrice de conformité à l’architecture finale](docs/CONFORMITE.md)
- [Prise en main et limites de validation](docs/delivery/README_FR.md)
- [Relancer ou arrêter la plateforme](docs/RELANCE_BINANCE.md)
- [Validation en direct du 26 décembre 2026](evidence/live-2026-12-26/README.md)
- [Streaming, récupération et vérification](README_PHASE6_COMPLETE.md)
- [Dashboard et métriques Grafana](monitoring/README.md)
- [Tableau de bord Superset](monitoring/superset/README.md)
- [Critères d’acceptation](docs/delivery/acceptance.md)

Une alerte décrit une anomalie observée. Le Random Forest estime le risque que le prix bouge d’au moins 1 % en cinq minutes : son score n’est pas une probabilité calibrée. Les rejeux sont identifiés comme historiques et aucune donnée de marché inventée n’est utilisée.

# Historical anomaly detection (Phases 4–5)

The historical unsupervised anomaly-detection experiment covers BTCUSDT and ETHUSDT one-minute candles from December 2025 through November 2026.

Three approaches were evaluated:

- Transparent rolling-Z-score composite rule baseline (threshold 4 as the provisional comparison setting).
- Per-symbol Isolation Forest (0.995 calibration quantile).
- Per-symbol MiniBatch K-Means distance scoring (0.995 calibration quantile).

Isolation Forest is the primary candidate, MiniBatch K-Means is complementary, and the rule baseline is retained for interpretability. This is a provisional model-selection conclusion based on alert rates, score distributions, overlap and retrospective case studies—not proof of predictive accuracy.

There is no human-labelled anomaly ground truth. Accuracy, precision, recall and F1 are therefore measured against an explicit market reference: a minute whose range (high − low) / open reaches the 99.5th training percentile of its market. They measure how well each detector finds large candles, not confirmed incidents. The January event case studies are within the training period and are not independent held-out test examples.

The 122 rows excluded from the 1,051,200 candles are the 61 warm-up minutes of each market: the 60-minute windows need 60 earlier real returns.

See `docs/anomaly_detection/FINAL_PHASE4_PHASE5_ASSESSMENT.md` and `docs/anomaly_detection/limitations_and_risks.md` for the complete assessment.
