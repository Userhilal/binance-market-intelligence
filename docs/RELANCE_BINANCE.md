# Relancer Binance après un redémarrage

## Relance normale

1. Brancher le chargeur et ouvrir Docker Desktop.
2. Depuis la racine du projet, dans PowerShell :

```powershell
powershell -ExecutionPolicy Bypass -File start_binance.ps1
```

Ajouter `-Superset` pour lancer aussi Superset. Le script attend chaque service, puis ouvre une fenêtre réduite par processus : producteur, Spark, rafraîchissement de Grafana. Fermer une de ces fenêtres arrête le processus correspondant. Le relancer est sans risque : ce qui tourne déjà n'est pas démarré une seconde fois.

| Interface | Adresse |
|---|---|
| Marché en direct | http://127.0.0.1:3000/d/binance-market |
| Monitoring technique | http://127.0.0.1:3000/d/binance-health |
| Suivi des modèles | http://127.0.0.1:3000/d/binance-models |
| Prometheus | http://127.0.0.1:9090 |
| Métriques | http://127.0.0.1:9188/metrics |
| Spark | http://127.0.0.1:4042 |
| JupyterLab | http://127.0.0.1:8889 (jeton : `docker logs binance-spark-1`) |
| Superset | http://127.0.0.1:8088 (compte `admin`, mot de passe dans `monitoring/superset/.env`) |

## Ce qui se passe après une interruption

- Le producteur redemande à Binance les vraies transactions manquées, jusqu'à 100 000 par marché, soit environ une heure et demie en période active. Au-delà, le trou reste visible : rien n'est inventé.
- Spark reprend au dernier checkpoint et Silver écarte les doublons.
- Après un trou, les scores et les prévisions attendent **62 bougies consécutives**, soit un peu plus d'une heure.

## Arrêter sans perdre de données

```powershell
powershell -ExecutionPolicy Bypass -File stop_binance.ps1
```

L'ordre compte : le producteur s'arrête d'abord, puis le script attend que toutes les transactions reçues soient dans Bronze, car Kafka ne les garde que 24 heures. Il arrête ensuite Spark, les interfaces et Kafka. Il ne supprime aucun conteneur ni volume. S'il signale des transactions en attente, laisser Spark les traiter et le relancer.

## À ne jamais faire

- `docker compose down -v`, `docker volume rm` ou `docker system prune --volumes` : ces commandes effacent des données.
- `docker compose down` ou `docker rm binance-spark-1` : les paquets Python installés dans ce conteneur seraient perdus. Pour redémarrer, utiliser `docker start`, comme le fait le script.
- Supprimer un dossier de `checkpoints` : Spark ne saurait plus où reprendre.

## Où sont les données

| Élément | Emplacement |
|---|---|
| Bronze, Silver, Gold, variables, prévisions et checkpoints Spark | volume `binance_lakehouse_data` |
| Messages et offsets Kafka | volume `binance_kafka_data` |
| Dépendances Java de Spark | volume `binance_spark_dependencies` |
| Modèles et référence de dérive | `models/` (fichiers versionnés) |
| Tableaux de bord Grafana | `monitoring/grafana/` (fichiers versionnés) |
| Historique Prometheus | conteneur `grafana-prometheus-1` et son volume anonyme |
| Tableau de bord et comptes Superset | volume `binance-superset_market_db` et `monitoring/superset/.env` |

Le fichier `.env` de Superset n'est pas dans Git. Sans lui, la base Superset n'est plus lisible.

## Compacter le disque virtuel de Docker

Après `stop_binance.ps1`, quitter Docker Desktop, puis lancer `wsl --shutdown`. Dans un PowerShell **administrateur** :

```powershell
diskpart
```

```text
select vdisk file="%LOCALAPPDATA%\Docker\wsl\disk\docker_data.vhdx"
attach vdisk readonly
compact vdisk
detach vdisk
exit
```

Remplacer `%LOCALAPPDATA%` par le chemin complet. Cette opération rend à Windows l'espace déjà libre dans le disque de Docker ; elle ne supprime rien. Garder le PC sur secteur jusqu'à la fin.

## Vérifier

```powershell
docker exec -w /home/jovyan/work binance-spark-1 python tests/verify_live_stream.py delta --output logs/live-check.json
```

```powershell
.venv\Scripts\python.exe tests\verify_live_stream.py kafka --output logs\live-check.json
```

Ce contrôle, en lecture seule, compare les bougies du jour (UTC) à celles de Binance et cherche chaque alerte dans Kafka. Il prend plusieurs minutes quand le PC est chargé.

En cas de problème, lire `logs/producer.log`, `logs/spark-pipeline.log` et `logs/watch.log`.

## Réentraîner les modèles

Les modèles livrés suffisent pour le direct. Pour tout reconstruire à partir des archives officielles (`ingestion/batch/download_historical.py`) :

1. Fermer les fenêtres `spark-pipeline` et `watch`, puis arrêter leurs deux processus dans le conteneur. Le producteur peut continuer : Kafka garde 24 heures de transactions.

```powershell
docker exec binance-spark-1 pkill -TERM -f "^/usr/lib/jvm/.*(live_refresh|03_run_phase6_pipeline)"
```

2. Lancer l'entraînement (comptez une demi-heure).

```powershell
powershell -ExecutionPolicy Bypass -File run_training.ps1
```

3. Relancer avec `start_binance.ps1`. Spark reprend au dernier checkpoint et rattrape son retard.

## Installation neuve ou conteneur Spark recréé

```powershell
docker compose up -d kafka spark
```

```powershell
docker compose exec spark python -m pip install -r /home/jovyan/work/requirements-ml.txt pyspark==4.0.0 delta-spark==4.0.0
```

```powershell
docker update --memory 5500m --memory-swap 7g --cpus 5 binance-spark-1
```

```powershell
docker compose -f monitoring/grafana/compose.yml up -d
```

La limite de 4 Go du fichier Compose ne suffit pas quand le flux et le rafraîchissement de Grafana tournent ensemble, d'où `docker update`. Docker conserve ce réglage au redémarrage du conteneur. Pour Superset, lancer une fois `setup_superset.ps1`, puis suivre `monitoring/superset/README.md`.
