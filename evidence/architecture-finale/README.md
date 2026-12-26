# Preuves d’exécution de l’architecture finale

Exécutions du 26 décembre 2026 sur un PC Windows, avec les archives et le WebSocket officiels de Binance. Heures en UTC.

| Fichier | Produit par | Ce qu’il montre |
|---|---|---|
| [training-log.txt](training-log.txt) | `run_training.ps1` | Reconstruction des 21 variables, 12 contrôles qualité, entraînement, évaluation et vérification |
| [risk-holdout-verification.json](../risk-holdout-verification.json) | `machine_learning/forecast/verify_holdout.py` | Les 157 670 prédictions du test, recalculées avec le modèle enregistré, sont identiques |
| [live-validation.json](live-validation.json) | `tests/verify_live_stream.py` | Bronze, Silver, Gold, variables, prévisions et alertes du direct, comparés aux bougies officielles |
| [phase6-verification.txt](phase6-verification.txt) | `streaming/scripts/verify_phase6_pipeline.ps1` | Clés uniques, provenance, cohérence des alertes Delta et Kafka |
| Captures `.png` | `scripts/capture_interfaces.py` | Superset, Grafana, Spark et Prometheus en fonctionnement |

## Tests relancés le 26 décembre, de 23:44 à 23:50

| Suite | Où | Résultat |
|---|---|---|
| `tests` | Windows | 37 tests, OK (dont 4 ignorés, car ils demandent Spark) |
| `streaming/tests` | Windows | 17 tests, OK |
| `tests/verify_delivery.py` | Windows | OK |
| `tests.test_model_monitoring` | Conteneur Spark | 6 tests, OK |
| `tests.test_market_features` | Conteneur Spark | 2 tests, OK |
| `tests.test_trade_quarantine` | Conteneur Spark | 1 test, OK |

## Reprise après interruption

| Essai | Résultat |
|---|---|
| Producteur arrêté 80 s à 22:48 | 3 976 transactions manquées redemandées à Binance au redémarrage |
| Spark arrêté de 22:36 à 23:08, producteur actif | 71 445 transactions absorbées en un seul lot, retard comblé vers 23:17 |
| Spark arrêté puis relancé à 23:33 | Reprise au checkpoint, sans perte ni doublon |
| Continuité | Aucune minute manquante entre 18:41 et 23:37 pour les deux marchés ; 671 bougies sur 671 identiques à celles de Binance |

Le trou de 18:11 à 18:41 vient d’une mise en veille du PC avant ces essais. Il n’a pas été comblé et reste visible.
