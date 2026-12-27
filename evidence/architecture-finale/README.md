# Preuves d’exécution de l’architecture finale

Le direct ci-dessous a été exécuté le 26 décembre dans une copie de travail, avant la fusion avec la version livrée `delivery.ps1`. Les contrôles refaits sur la version fusionnée sont [en bas de page](#version-fusionnée).

Exécutions du 26 décembre 2026 sur un PC Windows, avec les archives et le WebSocket officiels de Binance. Heures en UTC.

| Fichier | Produit par | Ce qu’il montre |
|---|---|---|
| [training-log.txt](training-log.txt) | `run_training.ps1` | Reconstruction des 21 variables, 12 contrôles qualité, entraînement, évaluation et vérification |
| [risk-holdout-verification.json](../risk-holdout-verification.json) | `machine_learning/forecast/verify_holdout.py` | Les 157 670 prédictions du test, recalculées avec le modèle enregistré, sont identiques |
| [live-validation.json](live-validation.json) | `tests/verify_live_stream.py` | Bronze, Silver, Gold, variables, prévisions et alertes du direct, comparés aux bougies officielles |
| [phase6-verification.txt](phase6-verification.txt) | `streaming/scripts/verify_phase6_pipeline.ps1` | Clés uniques, provenance, cohérence des alertes Delta et Kafka |
| Captures `.png` | Navigateur, sur la chaîne en direct | Superset, Grafana, Spark et Prometheus en fonctionnement |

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

## Version fusionnée

Contrôles du 27 décembre 2026 (UTC), code de cette branche, vraies données Binance, écritures dans des dossiers isolés.

| Contrôle | Résultat |
|---|---|
| `tests` et `streaming/tests`, Windows | 76 et 26 tests, OK (5 et 3 ignorés, car ils demandent Spark ou Linux) |
| `tests/verify_history.py`, Windows | 24 archives, 21 variables recalculées avec NumPy, découpage et règle Z-score : OK pour les deux marchés |
| `tests/verify_delivery.py` | Preuves archivées cohérentes |
| Tests Spark : prévision, convergence, matérialisation, variables, quarantaine, suivi des modèles | 5 + 5 + 3 + 2 + 1 + 6, OK |
| Producteur réel, coupé 12 s entre deux connexions | 426 transactions récupérées par l’API ; 885 messages, 0 doublon, 0 identifiant manquant |
| Étape Gold du pilote fusionné sur les 3 dernières minutes réelles de chaque marché | 21 variables, scores et 2 prévisions identiques à la chaîne en direct (écart 0,0) ; le même lot rejoué n’ajoute aucune ligne |
| Package et modèles | 81 fichiers du package et 9 fichiers de `models/` conformes à leurs empreintes SHA-256 |
| Étapes modèle de l’installation, dans un conteneur séparé (`import_spark.py`, `verify_holdout.py`) | 157 670 minutes de test recalculées avec le modèle enregistré, 0 écart, mêmes résultats que l’entraînement |
| `tests/verify_history.py --models`, Linux | 150 anomalies classées conformes aux bougies brutes, les trois détecteurs recalculés sur les 78 830 lignes de test par marché |
| Tableaux Grafana de cette branche, dans une copie temporaire lisant les fichiers du direct | « Suivi des modèles » : scores, taux d’alerte et dérive affichés ([capture](grafana-modeles-fusion.jpg)). « État des données » s’affiche ; ses panneaux du producteur restent vides, car le producteur fusionné ne tourne pas |
| Tables du direct, lues sans Spark (`diagnostics/check_live_tables.py`, 17:11 UTC) | 1 271 479 transactions, les mêmes dans Bronze et Silver, 0 doublon ; bougies, 212 scores à 21 variables et 8 alertes cohérents ([relevé](live-tables-check.txt)) |

**Remplacé :** `04_verify_phase6_pipeline.py` n’a pas abouti sur la version fusionnée. À côté de la collecte, il surchargeait le PC et retardait les données ; il a été arrêté. Le contrôle ci-dessus applique les mêmes règles, sauf les comparaisons avec Kafka et l’API de Binance. L’exécution complète du 26 décembre, avant la fusion, est [conservée](phase6-verification.txt).

**Non exécuté :** `delivery.ps1` Install, Start et Live avec cette version. Il faut arrêter la collecte en cours, faute de mémoire pour deux piles Spark.
