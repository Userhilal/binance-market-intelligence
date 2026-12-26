# Livraison · Binance Market Monitoring

## Résumé vérifié

| Vérification | Résultat attesté |
| --- | --- |
| Direct Binance Spot WebSocket → Python → Kafka | 250 transactions consommées, BTCUSDT et ETHUSDT présents |
| Rejeu du 12 décembre 2026, UTC | 323 576 transactions Bronze et Silver, zéro doublon Silver, 144 bougies, 22 scores, 0 alerte |
| Comparaison avec les bougies officielles | 72 minutes par marché, aucune différence au-delà de la tolérance ; prix OHLC et décomptes exacts |
| Rejeu d’un autre intervalle réel le 16 août 2026, UTC | 42 914 transactions, 62 scores et 6 alertes ; les 6 identifiants Delta ont été retrouvés dans Kafka |
| Historique | 24 archives SHA-256 vérifiées, 1 051 200 bougies, 21 variables historiques, Delta réécrit et contrôlé |
| Gold unifié, instantané d’audit | 1 051 200 bougies historiques + 144 bougies de rejeu, provenance distincte ; aucune minute inventée |
| Variables | 21 variables identiques entre l’historique et le direct (écart maximal inférieur à 10⁻¹²) |
| Classification du risque, Random Forest Spark MLlib | 157 670 fenêtres de test recalculées, aucune différence |

Les résultats de chaque modèle sont dans la [matrice de conformité](../CONFORMITE.md). Les deux rejeux du tableau ont été produits avec la version précédente des modèles.

L’alerte d’anomalie est un signal sur une bougie déjà observée. La classification du risque, indépendante, vise un mouvement du prix d’au moins 1 % dans les **cinq minutes suivantes**. Le test est chronologique ; les fenêtres qui traversent les dates de séparation sont exclues. Le score n’est pas une probabilité calibrée. Ce test ne démontre ni la rentabilité d’une stratégie ni la robustesse à tous les régimes.

## Preuves historiques

Les résultats archivés de rejeu ne constituent pas une validation en direct. Celle-ci a été faite le 26 décembre 2026 : voir [evidence/architecture-finale](../../evidence/architecture-finale/README.md) et, pour la version précédente, [evidence/live-2026-12-26](../../evidence/live-2026-12-26/README.md).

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

Les modèles sont livrés avec le projet. Pour reconstruire l’historique Delta et les réentraîner (environ 30 minutes) :

```powershell
.\run_training.ps1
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
- Le tableau ci-dessus et ses six alertes proviennent de **rejeux réels**. Le fonctionnement complet en direct a été vérifié séparément sur un PC Windows pendant quelques heures, pas sur une longue durée.
- Aucun ordre d’achat ou de vente, aucune clé Binance, aucun résultat financier simulé.
- Les travaux scientifiques ouverts sur les Z-scores d’anomalie, la stabilité par régime et les modèles non supervisés restent documentés dans `docs/anomaly_detection/`.

## Restitution

Superset présente les prix, volumes, anomalies et risques. Grafana et Prometheus fournissent trois tableaux : Marché en direct, Monitoring technique et Suivi des modèles. Voir le guide du monitoring pour démarrer et vérifier les deux marchés. La présence du dashboard ne prouve pas que les prévisions du flux direct sont déjà prêtes.
