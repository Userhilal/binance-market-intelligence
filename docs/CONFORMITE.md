# Matrice de conformité à l’architecture finale

Référence : schéma « Binance Market Intelligence » de Hind HILAL et Asmae EL RHERARI. Ce document explique ce qui a été corrigé par rapport au schéma, les 26 et 27 décembre 2026. Les essais de la version finale, installée et lancée avec `delivery.ps1`, sont dans la [matrice de validation](VALIDATION_FINALE.md).

La mise en conformité a d’abord été construite et exécutée en direct dans une copie de travail, le 26 décembre. Elle a ensuite été fusionnée ici avec la version livrée (`delivery.ps1`), dont le pilote Spark, l’installation et les contrôles sont conservés. Les preuves de ce tableau viennent de cette première exécution, sauf mention contraire.

## Sources et ingestion

| Composant du schéma | Avant | Correction | État final | Preuve |
|---|---|---|---|---|
| Historique Binance Vision, BTCUSDT et ETHUSDT | Conforme | – | Conforme | 24 archives contrôlées par SHA-256, `tests/verify_history.py` |
| WebSocket Spot en direct | Conforme | – | Conforme | [validation du direct](../evidence/architecture-finale/live-validation.json) |
| Reconnexion et rattrapage par l’API | Conforme | – | Conforme | Arrêt réel de 80 s à 22:48 UTC : 3 976 transactions récupérées automatiquement |
| Kafka | Conforme | – | Conforme | [validation du direct](../evidence/architecture-finale/live-validation.json) |

## Traitement et stockage

| Composant du schéma | Avant | Correction | État final | Preuve |
|---|---|---|---|---|
| Bronze, Silver, Gold (Delta) | Conforme | – | Conforme | Même fichier |
| Table Features | **Non conforme** : historique rangé dans Silver, rien en direct | `gold/market_features` et `gold/binance_features_1m_v3` | Conforme | Même fichier, `features_21` |
| Contrôles qualité et déduplication | Conforme | – | Conforme | 12 contrôles, `docs/feature_engineering/feature_audit.json` |
| Quarantaine | **Incomplet** : minutes partielles seulement | Transactions invalides isolées dans `silver/binance_trades_realtime_v3_quarantine` | Conforme | `streaming/tests`, panneau Grafana |
| Bougies OHLCV 1 min | Conforme | – | Conforme | 671 bougies sur 671 identiques à celles de Binance |
| Événements tardifs, watermark, checkpoints | Conforme | – | Conforme | Reprise de Spark sans perte ni doublon |

## Variables et Machine Learning

| Composant du schéma | Avant | Correction | État final | Preuve |
|---|---|---|---|---|
| 21 variables, contrat unique | **Non conforme** : 17 pour les anomalies, 10 pour le risque, trois calculs séparés | Un contrat (`machine_learning/features/contract.py`) et un seul calcul (`market_features.py`) pour l’historique et le direct | Conforme | `tests/test_market_features.py`, `features_21` |
| Découpage chronologique, sans fuite | Conforme | Minutes proches des coupures retirées aussi pour le nouveau classifieur | Conforme | [contrôle du test](../evidence/risk-holdout-verification.json) |
| Isolation Forest, MiniBatch K-Means, Z-score | **Incomplet** : 17 variables | Réentraînés avec les 21 variables | Conforme | `docs/anomaly_detection/phase5_evaluation_report.json` |
| Risque à +5 min, seuil de 1 % | **Non conforme** : volatilité au-delà du 90e percentile | RandomForestClassifier Spark MLlib, cible \|variation du prix sur 5 min\| ≥ 1 % | Conforme | `models/volatility_risk/metrics.json` |
| Classification dans le flux | **Non conforme** : calculée à part, dans la boucle de Grafana | Second consommateur des mêmes variables dans Spark Streaming ; chaque prévision est écrite une seule fois, avec ses heures de calcul et d’enregistrement | Conforme | Registre `gold/binance_volatility_forecast_ledger_return-1pct-v2` |
| Accuracy, Precision, Recall, F1 pour chaque modèle | **Absent** pour les anomalies | Mesurées contre une référence de marché explicite | Conforme, voir limites | `docs/anomaly_detection/reference_evaluation.csv` |
| Sauvegarde des modèles | Conforme | Version des modèles inscrite dans chaque score | Conforme | `models/` |
| Suivi des scores, de la dérive et des performances | **Absent** en direct | `monitoring/model_monitor.py`, toutes les 5 minutes dans le pilote Spark | Scores, dérive et taux d’alerte : conforme. Performance en direct : 43 prévisions vérifiées par marché, taux affichés à partir de 100 | [capture](../evidence/architecture-finale/grafana-modeles-fusion.jpg) |

## Restitution

| Composant du schéma | Avant | Correction | État final | Preuve |
|---|---|---|---|---|
| Alertes Delta et Kafka | Conforme | – | Conforme | Chaque alerte Delta retrouvée dans Kafka |
| Superset : prix, volumes, anomalies, risque | Conforme | – | Conforme | [capture finale](../evidence/version-finale/superset-vue-ensemble.jpg), tableau construit par `monitoring/superset/bootstrap_market.py` |
| Grafana : débit, latence, erreurs, état des jobs | **Incomplet** : ni retard Kafka, ni quarantaine, ni suivi des modèles | Panneaux ajoutés à « État des données » et tableau « Suivi des modèles » | Conforme | [capture finale](../evidence/version-finale/grafana-etat-coupure-kafka.jpg) |

## Chiffres affichés sur le schéma

| Chiffre | Vérification | Verdict |
|---|---|---|
| 1 051 200 bougies | 365 jours × 1 440 minutes × 2 marchés, recomptées dans les archives et dans Delta | Exact |
| 122 lignes exclues | 61 minutes de démarrage par marché : les fenêtres de 60 minutes n’ont pas encore assez de passé. Ce ne sont pas des doublons. | Exact, à formuler ainsi |
| 21 variables | Liste unique dans le contrat | Exact |
| Période 01/01/2024 → 31/12/2024 | Les données couvrent le 01/12/2025 → 30/11/2026. L’année 2024 est bissextile et donnerait 1 054 080 bougies. | **Faux sur l’image d’origine**, corrigé dans la [copie](architecture-finale-corrigee.png) |

## Résultats des modèles sur la période de test

| Modèle | Marché | Accuracy | Precision | Recall | F1 |
|---|---|---:|---:|---:|---:|
| Z-score (règle) | BTCUSDT | 98,63 % | 16,8 % | 35,4 % | 0,228 |
| Isolation Forest | BTCUSDT | 99,50 % | 55,7 % | 56,8 % | 0,562 |
| MiniBatch K-Means | BTCUSDT | 99,26 % | 39,8 % | 59,9 % | 0,478 |
| Z-score (règle) | ETHUSDT | 98,60 % | 16,2 % | 46,6 % | 0,240 |
| Isolation Forest | ETHUSDT | 99,54 % | 50,8 % | 71,3 % | 0,593 |
| MiniBatch K-Means | ETHUSDT | 99,30 % | 37,5 % | 70,2 % | 0,489 |
| Random Forest, risque ≥ 1 % à +5 min | les deux | 98,74 % | 5,0 % | 23,0 % | 0,082 |

- **Détecteurs d’anomalies.** Aucune étiquette humaine n’existe. La référence est une minute dont l’amplitude (haut − bas) / ouverture atteint le 99,5e percentile de l’entraînement. Une alerte hors de cette référence peut être une vraie anomalie de volume.
- **Risque à +5 min.** Seulement 387 des 157 670 fenêtres du test dépassent 1 % (0,25 %). La précision est 20 fois supérieure à cette fréquence, mais 1 685 alertes sur 1 774 sont fausses. ROC-AUC 0,877. Une simple règle de volatilité récente obtient un F1 plus faible (0,029) mais une PR-AUC équivalente (0,034 dans les deux cas) : le gain du modèle est réel mais limité.
- L’Accuracy est élevée partout parce que les événements sont rares : elle ne prouve rien à elle seule.
- Le modèle et son seuil ont été choisis sur la validation ; le test n’a été lu qu’une fois.

## Quelles variables comptent pour le risque ?

Importance dans le Random Forest livré, et pouvoir de classement de chaque variable seule sur le test (ROC-AUC ; 0,5 = hasard). Calcul : `diagnostics/variable_relevance.py`, [tableau complet](risk_variable_relevance.csv).

| Variable | Importance | AUC seule |
|---|---:|---:|
| Volatilité 15 min | 36,6 % | 0,858 |
| Volatilité 5 min | 17,5 % | 0,826 |
| Volatilité 60 min | 15,4 % | 0,854 |
| Rendement absolu de la minute | 9,6 % | 0,763 |
| Z-score des transactions, 60 min | 3,3 % | 0,716 |
| Les 16 autres ensemble | 17,6 % | 0,51 à 0,68 |

La volatilité récente explique l’essentiel du risque. Les autres variables apportent peu au classifieur, mais servent aux détecteurs d’anomalies (volume et activité inhabituels). Les 21 sont conservées pour garder un contrat unique.

## Limites

Elles sont tenues à jour dans [delivery/LIMITS.md](../delivery/LIMITS.md).
