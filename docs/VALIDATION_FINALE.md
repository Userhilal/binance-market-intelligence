# Validation finale

Version installée et lancée avec `delivery.ps1` le 27 décembre 2026, sur des tables neuves. Données réelles de Binance uniquement ; heures en UTC. Un composant n’est PASS que si l’essai indiqué a réellement été exécuté sur cette version.

**Résultat : 27 vérifications réussies sur 27, avec des [limites connues](../delivery/LIMITS.md).** Les fichiers de preuve sont dans [evidence/version-finale](../evidence/version-finale/).

## Chaîne historique

| Exigence | Implémentation | Test exécuté | Preuve obtenue | Verdict | Correction faite |
|---|---|---|---|---|---|
| Archives Binance Vision, BTC et ETH | `ingestion/batch`, `delivery/assets.py` | Empreintes recalculées, puis reconstruction complète | 24 archives sur 24 conformes, 1 051 200 bougies, 0 minute absente | PASS | – |
| 12 contrôles qualité | `ingestion/batch/01_build_market_features.py` | Exécutés pendant `Install` | 12 sur 12, [rapport](../evidence/version-finale/controles-qualite.json) | PASS | – |
| Bronze, Silver, Gold, Features (Delta) | Même script | Relecture des tables après écriture | 1 051 200 lignes relues, 0 clé en double | PASS | Features séparée de Silver |
| 21 variables | `machine_learning/features/contract.py`, `market_features.py` | `tests/verify_history.py` et `tests/test_market_features.py` | Recalcul indépendant avec NumPy identique | PASS | Un seul contrat au lieu de trois |
| Chiffres du schéma | `diagnostics/recount_architecture_figures.py` | Recomptage depuis les archives | 1 051 200 bougies, 122 lignes sans passé suffisant, 21 variables : exacts | PASS | Dates 2024 fausses, corrigées sur une [copie](architecture-finale-corrigee.png) |

## Machine Learning

| Exigence | Implémentation | Test exécuté | Preuve obtenue | Verdict | Correction faite |
|---|---|---|---|---|---|
| Découpage chronologique, sans fuite | `machine_learning/forecast` | Lecture des coupures ; test qui modifie le futur et vérifie que le passé ne bouge pas | 738 588 / 154 790 / 157 670 lignes ; variables passées inchangées | PASS | Test direct ajouté |
| Cible à +5 min, seuil 1 % | `machine_learning/forecast/contract.py` | `tests/verify_forecast_spark.py` | Cible = variation absolue sur 5 min ≥ 1 % | PASS | Remplace l’ancienne cible de volatilité |
| Métriques réelles | `models/volatility_risk/metrics.json`, `reference_evaluation.csv` | Test rejoué avec le modèle enregistré | 157 670 probabilités recalculées, 0 écart | PASS | – |
| Déséquilibre des classes | Poids équilibrés, seuil choisi sur la validation | Lecture du rapport, comparaison à une règle simple | F1 0,082 contre 0,029 ; PR-AUC équivalente (0,034) | PASS | – |
| Modèles enregistrés réellement utilisés | `models/`, `delivery/import_spark.py` | SHA-256, puis version inscrite dans chaque score en direct | `PipelineModel_167c436ba7dc` et versions `21v-…` dans les résultats | PASS | Chemin du modèle écrit en dur supprimé |
| Pertinence des variables | `diagnostics/variable_relevance.py` | Importance et AUC de chaque variable sur le test | [Tableau](risk_variable_relevance.csv) : la volatilité domine | PASS | Mesure ajoutée |

## Temps réel

| Exigence | Implémentation | Test exécuté | Preuve obtenue | Verdict | Correction faite |
|---|---|---|---|---|---|
| WebSocket Spot vers Kafka | `streaming/producer` | Seconde connexion indépendante, comparée à Kafka | 1 178 transactions sur 1 178, mêmes prix, quantités et heures | PASS | – |
| Kafka vers Bronze et Silver | `streaming/spark/03_run_phase6_pipeline.py` | Même suivi, dans les tables | 1 178 sur 1 178, une seule fois dans Silver | PASS | – |
| Bougies OHLCV d’une minute | Même pilote | Comparaison à l’API officielle | 46 bougies sur 46 identiques, volume acheteur compris | PASS | – |
| Variables et modèles en direct | Même pilote | Suivi d’une minute réelle | 21 variables finies, 3 détecteurs, 1 prévision par marché | PASS | – |
| Alertes Delta et Kafka | Même pilote | Attente d’une vraie anomalie | BTC, 21:22 : 12 464 transactions en une minute, signalée par les trois détecteurs ; même alerte dans Delta, Kafka et Superset | PASS | – |
| Watermark, minutes incomplètes, quarantaine | Même pilote | Première minute de collecte, partielle | 2 bougies mises à l’écart, aucune transaction trop tardive | PASS | – |
| Déduplication | Silver unique par marché et identifiant | Renvois après la coupure de Kafka | 75 doublons écartés, 0 dans Silver | PASS | – |
| Coupure de Kafka | Producteur | Kafka gelé 142 s, 21:24 à 21:26 | 4 703 transactions renvoyées, 0 perdue ; aucune prévision manquée, [contrôle](../evidence/version-finale/continuite-apres-coupure-kafka.json) | PASS | **Elles étaient perdues avant** : renvoi ajouté |
| Arrêt, reprise et rattrapage | `StopLive`, checkpoints, `gap_fill.py` | Arrêt 4 min 39 s, puis `Live` | 18 587 transactions récupérées ; 148 961 au total, 0 manquante, 0 doublon, [contrôle](../evidence/version-finale/continuite-apres-reprise.json) | PASS | Rattrapage indépendant par marché |
| Second arrêt et bilan final | Même chaîne | Arrêt à 21:54, reprise à 21:58 | 8 157 transactions récupérées ; bilan à 22:04 : 226 922 transactions, 0 manquante, 0 doublon, 98 bougies sur 98 identiques, [contrôle](../evidence/version-finale/continuite-finale.json) | PASS | Contrôle de santé de Kafka espacé : il occupait plus d’un cœur toutes les 30 s |
| Fraîcheur, contrôle d’acceptation | `tests/verify_live_acceptance.py` | Toutes les 60 s et après chaque publication | Première session : 19 contrôles sur 19 après le démarrage. Deuxième : 4 échecs pendant trois suites de tests Spark lancées à côté, puis rétablissement ; [`Verify`](../evidence/version-finale/verify.json) code 0 | PASS | – |

## Restitution et exploitation

| Exigence | Implémentation | Test exécuté | Preuve obtenue | Verdict | Correction faite |
|---|---|---|---|---|---|
| Superset | `monitoring/superset` | Valeurs comparées à Delta, écrans relus en direct | [Vue d’ensemble](../evidence/version-finale/superset-vue-ensemble.jpg), [analyse détaillée](../evidence/version-finale/superset-analyse-detaillee.jpg), [risque et alertes](../evidence/version-finale/superset-risque-alertes.jpg), [filtre sur ETH](../evidence/version-finale/superset-filtre-eth.jpg) | PASS | Cartes, chandeliers, filtres, scores et seuils ajoutés |
| Grafana technique | `monitoring/grafana`, `metrics_server.py` | Clôture lue dans Prometheus, écran relu pendant la coupure | [Capture](../evidence/version-finale/grafana-etat-coupure-kafka.jpg) : débit, renvois et retard visibles | PASS | Ressources, incidents et latence ajoutés |
| Dérive et performance | `monitoring/model_monitor.py` | `tests.test_model_monitoring`, puis direct | Calculs vérifiés ; valeurs affichées après 100 observations | PASS | – |
| Mémoire, processeur, disque | Limites Docker, regroupement des fichiers Delta | Mesure toutes les 60 s | Environ 3,6 Gio utilisés sur 7,8 ; 124 fichiers regroupés en 1 en 7,6 s | PASS | Regroupement et limites ajoutés |
| Installation et arrêt | `delivery.ps1` | `Install`, `Live`, `StopLive`, `Verify`, `Live` | Codes 0 ; installation 14 min, arrêt 40 s | PASS | Connecteur Kafka téléchargé dès l’installation |

## Une vraie transaction, pas à pas

ETH/USDT nº 4621387596, exécutée à 21:20:47 à 1 589,12 USDT ([rapport complet](../evidence/version-finale/trace-bout-en-bout.json)).

| Étape | Délai |
|---|---:|
| Kafka (partition 0, position 15 635) | moins d’une seconde |
| Bronze | 2,8 s |
| Silver | 14,1 s |
| Bougie Gold de sa minute | 2 min 31 s après la clôture |
| Prévision enregistrée | 2 min 40 s après la clôture |
| Score d’anomalie | 2 min 59 s après la clôture |
| Base de Superset | 3 min 03 s après la clôture |

Les deux premières minutes sont une attente volontaire des transactions en retard.

## Tests automatiques

| Suite | Où | Résultat |
|---|---|---|
| `tests` | Windows | 81 tests, OK (5 ignorés : Spark ou Linux requis) |
| `streaming/tests` | Windows | 28 tests, OK (3 ignorés) |
| `streaming/tests` | Conteneur Spark | 22 tests, OK (2 ignorés : bibliothèques du producteur) |
| Variables, quarantaine, suivi des modèles | Conteneur Spark | 10 tests, OK (1 ignoré) |
| Prévision, convergence, matérialisation | Conteneur Spark | 5 + 5 + 3 tests, OK, pendant la collecte |

## Refaire ces contrôles

Pendant `-Action Live` :

```powershell
.\.venv\Scripts\python.exe diagnostics\trace_end_to_end.py --output .delivery\evidence\trace.json
```

```powershell
docker exec -w /home/jovyan/work bmi-rc1-spark-1 python diagnostics/check_continuity.py --output .delivery/evidence/continuity.json
```
