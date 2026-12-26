# Tableau de bord Apache Superset

Le module produit un CSV local et peut créer un brouillon de dix graphiques dans une instance Superset existante. Le tableau de bord présente une colonne par marché et cinq lignes pour la clôture en USDT, le volume, les anomalies observées et la probabilité à cinq minutes.

## Exporter depuis la racine du projet

Choisir un instantané. Celui de la démonstration contient des intervalles distincts de rejeu en août et en décembre 2026.

```powershell
.\.venv\Scripts\python.exe monitoring/superset/market.py export evidence/dashboard-snapshot.json monitoring/superset/output/evidence.csv
.\.venv\Scripts\python.exe monitoring/superset/market.py export monitoring/snapshot.json monitoring/superset/output/market.csv
```

Chaque ligne représente une mesure par marché, minute UTC et origine. `historical_exchange` désigne les bougies archivées, `historical_replay` les transactions rejouées, `historical_holdout` les prédictions du test chronologique, `exchange_backfill` les bougies récupérées via API et `live_stream` le flux direct. Vérifier les dates `event_utc` et `export_utc` avant de présenter les résultats. Un instantané peut être ancien.

Pour les bougies et les anomalies, `event_utc` est l’ouverture de la minute observée. Pour le risque, il s’agit de la décision après clôture. `probability_5m` est la probabilité non calibrée et `risk_5m` sa classe binaire. La cible est indiquée dans `target_kind`. Une mesure absente reste absente. Aucune ligne de risque ne contient l’issue future.

## Créer les graphiques sur une instance locale

1. Dans Superset, [importer le CSV](https://superset.apache.org/user-docs/using-superset/exploring-data/) dans une base de démonstration autorisant les imports, sous un nouveau nom de table. Déclarer `event_utc` temporel en UTC et `value` numérique. Enregistrer le jeu de données puis relever son identifiant.
2. Utiliser un jeton d’accès de cette instance dans la variable de session `SUPERSET_ACCESS_TOKEN`. Le compte doit avoir accès au jeu de données et pouvoir créer des graphiques et tableaux de bord. Ne pas enregistrer le jeton dans le dépôt.
3. Remplacer 42 par l’identifiant du jeu de données dans la commande suivante.

```powershell
.\.venv\Scripts\python.exe monitoring/superset/market.py create --dataset 42 --port 8088
```

La commande utilise les [API Superset](https://superset.apache.org/docs/api/) sur `127.0.0.1` et affiche le lien du brouillon. Chaque exécution crée un nouveau tableau de bord. Si l’exécution s’interrompt, vérifier les objets déjà créés avant de relancer. Pour actualiser un tableau existant, rafraîchir les données de sa table sans ajouter à nouveau les lignes du précédent instantané.

Les graphiques utilisent `MAX(value)` à la minute, regroupé par `data_origin` et filtré par `symbol` et `measure`. Les mesures sont `close_usdt`, `base_volume`, `anomaly`, `probability_5m` et `risk_5m`. Sélectionner une période ou une origine pour examiner des fenêtres courtes. Les exports CSV et les requêtes de création ont été testés hors ligne. La création sur serveur dépend de la version et des autorisations de l’instance Superset.

## Version en direct (PostgreSQL)

Une seule fois, depuis la racine, avec le flux Binance et `Watch` actifs :

```powershell
powershell -ExecutionPolicy Bypass -File setup_superset.ps1
```

```powershell
powershell -ExecutionPolicy Bypass -File publish_superset.ps1
```

`setup_superset.ps1` génère des mots de passe locaux dans `monitoring/superset/.env`, jamais versionné. `publish_superset.ps1` reste ouvert et remplace le contenu de `market.observations` à chaque nouvel instantané, en une transaction. Créer ensuite la connexion en lecture seule, le jeu de données et les dix graphiques, dans un autre terminal :

```powershell
Get-Content monitoring/superset/.env | ForEach-Object { $k, $v = $_.Split('=', 2); Set-Item "env:$k" $v }; .venv/Scripts/python.exe monitoring/superset/market.py setup
```

La commande `setup` peut être relancée : elle réutilise ce qui existe. Les graphiques couvrent les 12 dernières heures. Ensuite, `start_binance.ps1 -Superset` suffit.
