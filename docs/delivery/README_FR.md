# Livraison · Binance Market Monitoring

> **Guide historique.** Il décrit les anciens lanceurs, étape par étape. Pour installer et lancer la version actuelle, suivre [DEMARRAGE.md](../../delivery/DEMARRAGE.md).

## Résumé vérifié

| Vérification | Résultat attesté |
| --- | --- |
| Direct Binance Spot WebSocket → Python → Kafka | 250 transactions consommées, BTCUSDT et ETHUSDT présents |
| Rejeu du 12 décembre 2026, UTC | 323 576 transactions Bronze et Silver, zéro doublon Silver, 144 bougies, 22 scores, 0 alerte |
| Comparaison avec les bougies officielles | 72 minutes par marché, aucune différence au-delà de la tolérance ; prix OHLC et décomptes exacts |
| Rejeu d’un autre intervalle réel le 16 août 2026, UTC | 42 914 transactions, 62 scores et 6 alertes ; les 6 identifiants Delta ont été retrouvés dans Kafka |
| Historique | 24 archives SHA-256 vérifiées, 1 051 200 bougies, 21 variables historiques, Delta réécrit et contrôlé |
| Gold unifié, instantané d’audit | 1 051 200 bougies historiques + 144 bougies de rejeu, provenance distincte ; aucune minute inventée |
| Prévision Spark Random Forest | 148 012 lignes d’apprentissage échantillonnées de façon déterministe ; 157 670 fenêtres de test |
| PR-AUC sur le test | 0,516 pour le Random Forest contre 0,475 pour la référence de volatilité récente |
| Seuil de classification | Fixé sur validation (0,25) ; précision 48,7 %, rappel 54,5 %, F1 0,514 sur le test |

L’alerte d’anomalie est un signal sur une bougie déjà observée. La prévision supervisée vise la volatilité réalisée dans les **cinq minutes suivantes**. Le niveau « volatilité élevée » est défini par le 90e percentile des cibles **d’entraînement**, séparément par marché. Le test est chronologique ; des fenêtres traversant les dates de séparation sont exclues. Les probabilités ne sont pas calibrées. Ce test ne démontre pas la rentabilité d’une stratégie ou la robustesse à tous les régimes.

## Preuves historiques

Les résultats archivés de rejeu ne constituent pas une validation en direct.

## Reproduire le projet sur Windows

Depuis la racine et après installation de Docker Desktop, Python et Java si nécessaire :

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-phase6.txt
python -m unittest discover -s streaming/tests -v
python -m unittest discover -s tests -p "test_*.py" -v
python ingestion/batch/download_historical.py
docker compose up -d kafka spark
docker compose exec spark python -m pip install -r /home/jovyan/work/requirements-ml.txt pyspark==4.0.0 delta-spark==4.0.0
```

Pour construire le Delta historique dans le conteneur :
```powershell
docker compose exec -T spark /usr/local/spark/bin/spark-submit --master "local[3]" --driver-memory 2g --packages io.delta:delta-spark_2.13:4.0.0 /home/jovyan/work/machine_learning/features/01_build_market_features.py
```

Dans des terminaux séparés, exécuter dans la racine :

```powershell
.\streaming\scripts\run_phase6_pipeline.ps1 -StartingOffsets earliest
```

```powershell
.\.venv\Scripts\Activate.ps1
python streaming/producer/binance_trade_producer.py
```

Le stockage et les checkpoints **V3** sont neufs ; conserver les répertoires V2 existants. En démarrant sans historique contigu, les modèles d’anomalie ont besoin d’au moins 62 bougies clôturées et consécutives par marché, puis du délai de watermark. Le mode `earliest` ne récupère que les événements encore conservés dans Kafka. Si les scores manquent, ne créer ni bougies ni alertes de remplacement.

Pour lancer la restitution directe dans Grafana (sans Streamlit), suivre [monitoring/README.md](../../monitoring/README.md). La vérification Spark `verify_phase6_pipeline.ps1` devient utile après la période de chauffe ; elle peut échouer avant le premier score. Le tableau Marché n'affiche que des mesures directes et masque les prévisions expirées.

## Ce qui n’est pas revendiqué

- Pas de déploiement de production ni de promesse de fonctionnement permanent.
- Les tests de bout en bout Spark/Gold, le contrôle des six alertes et les prévisions opérationnelles montrées dans le livrable utilisent des **rejeux réels**. Le test de réception depuis le WebSocket direct est séparé. Pas de preuve de prévision continue en direct sur une longue durée.
- Le lancement complet de Docker Compose sur le PC Windows d’Hind n’a pas été exécuté dans ce contrôle cloud. Kafka, Spark et le dashboard ont été vérifiés séparément dans l’environnement cloud.
- Aucun ordre d’achat ou de vente, aucune clé Binance, aucun résultat financier simulé.
- Les travaux scientifiques ouverts sur les Z-scores d’anomalie, la stabilité par régime et les modèles non supervisés restent documentés dans `docs/anomaly_detection/`.

## Restitution

Grafana et Prometheus fournissent deux tableaux provisionnés : Marché en direct et État du pipeline. Voir le guide du monitoring pour démarrer et vérifier les deux marchés. La présence du dashboard ne prouve pas que les prévisions du flux direct sont déjà prêtes.
