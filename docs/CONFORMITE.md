# Matrice de conformité à l’architecture finale

Référence : schéma « Binance Market Intelligence » de Hind HILAL et Asmae EL RHERARI. État constaté les 26 et 27 décembre 2026. Chaque ligne renvoie au code et à une preuve d’exécution.

La mise en conformité a d’abord été construite et exécutée en direct dans une copie de travail, le 26 décembre. Elle a ensuite été fusionnée ici avec la version livrée (`delivery.ps1`), dont le pilote Spark, l’installation et les contrôles sont conservés. « En direct » désigne la première exécution ; les [contrôles après fusion](../evidence/architecture-finale/README.md) sont listés à part.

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
| Superset : prix, volumes, anomalies, risque | Conforme | – | Conforme | [capture](../evidence/architecture-finale/superset-marche.png), tableau construit par `monitoring/superset/bootstrap_market.py` |
| Grafana : débit, latence, erreurs, état des jobs | **Incomplet** : ni retard Kafka, ni quarantaine, ni suivi des modèles | Panneaux ajoutés à « État des données » et tableau « Suivi des modèles » | Conforme. Panneaux du producteur vides tant que la version fusionnée ne fait pas elle-même la collecte | [capture](../evidence/architecture-finale/grafana-technique.png) |

## Chiffres affichés sur le schéma

| Chiffre | Vérification | Verdict |
|---|---|---|
| 1 051 200 bougies | 365 jours × 1 440 minutes × 2 marchés, recomptées dans les archives et dans Delta | Exact |
| 122 lignes exclues | 61 minutes de démarrage par marché : les fenêtres de 60 minutes n’ont pas encore assez de passé. Ce ne sont pas des doublons. | Exact, à formuler ainsi |
| 21 variables | Liste unique dans le contrat | Exact |
| Période 01/01/2024 → 31/12/2024 | Les données couvrent le 01/12/2025 → 30/11/2026. L’année 2024 est bissextile et donnerait 1 054 080 bougies. | **À corriger sur l’image** |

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

## Limites

- **La version fusionnée n’a pas encore tourné en continu avec `delivery.ps1` (Install, Start, Live).** Chaque partie a été vérifiée séparément, sur de vraies données. L’essai complet demande d’arrêter la collecte en cours, car le PC n’a pas la mémoire pour deux piles Spark.
- Les captures montrent les tableaux de la première exécution en direct, sauf `grafana-modeles-fusion.jpg`, prise sur les tableaux de cette branche.
- Le rattrapage par l’API s’arrête à 100 000 transactions par marché. Une mise en veille de plusieurs heures dépasse cette limite : le 27 décembre, le trou de 00:30 à 11:40 UTC environ et un second dans l’après-midi n’ont pas été comblés. Il faut désactiver la veille du PC pendant la collecte.
- Aucun regroupement automatique des petits fichiers Delta. Après une journée, les tables Bronze et Silver comptent environ 5 000 fichiers chacune, ce qui ralentit les lectures. Pour une collecte de plusieurs jours, il faudra ajouter un `OPTIMIZE` périodique.
- Le classifieur de risque sert à classer les minutes selon leur risque, pas à annoncer un mouvement de façon fiable.
- En direct, une prévision n’est comparée au prix réel que si elle a été émise avant la fin des cinq minutes. Le watermark prend deux minutes, puis le traitement ajoute une à deux minutes : le 26 décembre vers 23:42 UTC, la prévision arrivait 2 min 50 à 3 min 20 après la clôture. Quand le PC est surchargé, elle peut arriver trop tard ; elle est alors conservée, mais exclue de la performance. Sur 134 prévisions, 18 avaient été émises à temps à cette heure-là : 72 dataient du rattrapage après l’arrêt volontaire de Spark, les autres d’une période de surcharge, corrigée depuis.
- Tout tourne sur un seul PC avec 7,9 Go de mémoire pour Docker : un seul broker Kafka, un seul nœud Spark, sans haute disponibilité.
- Parmi les prévisions déjà comparées au prix réel, aucune minute n’a connu de mouvement d’au moins 1 % : la précision et le rappel réels du classifieur ne sont pas encore mesurables.
- La dérive s’affiche après 100 minutes de direct avec les nouveaux modèles. Première mesure le 27 décembre, sur 104 minutes : très forte pour la volatilité sur 60 minutes (PSI de 4,9 pour BTCUSDT et 4,0 pour ETHUSDT). C’est attendu sur une fenêtre aussi courte : deux heures calmes ne ressemblent pas à neuf mois de marché. L’indicateur devient parlant sur 24 heures.
- Les prévisions et le suivi ont été observés pendant quelques heures, pas sur plusieurs jours.
