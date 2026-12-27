# Surveillance : Superset et Grafana

Superset répond à « que fait le marché ? », Grafana à « la chaîne fonctionne-t-elle ? ». Les deux lisent les mêmes résultats Delta, publiés par `export_snapshot.py`. Une valeur absente ou trop ancienne reste absente : elle n’est jamais remplacée par un rejeu.

Tout démarre avec `delivery.ps1 -Action Live` ([guide](../delivery/DEMARRAGE.md)).

| Tableau | Adresse par défaut | Contenu |
|---|---|---|
| Superset, « Surveillance du marché » | http://127.0.0.1:19096/ | Prix, volumes, chandeliers, anomalies, scores, risque à cinq minutes ([détail](../docs/presentation/SUPERSET.md)) |
| Grafana, « État des données » | http://127.0.0.1:19095/d/binance-health | Santé générale, débit, retard Kafka, micro-batchs, latence, incidents, ressources |
| Grafana, « Marché en direct » | http://127.0.0.1:19095/d/binance-market | Même marché, vu par Prometheus |
| Grafana, « Suivi des modèles » | http://127.0.0.1:19095/d/binance-models | Scores, taux d’alerte, dérive, prévisions vérifiées après coup |

## Fichiers

| Fichier | Rôle |
|---|---|
| `export_snapshot.py` | Lit une version précise des tables Delta et publie bougies, scores, alertes et prévisions |
| `model_monitor.py` | Dérive des variables et performance réelle des prévisions, toutes les 5 minutes |
| `metrics_server.py` | Convertit les fichiers d’état en métriques Prometheus |
| `grafana/` | Configuration de Prometheus et tableaux Grafana (JSON versionnés) |
| `superset/` | Vues SQL, chargement PostgreSQL et construction du tableau Superset |

Les fichiers `*-health.json`, `resources.json` et `snapshot.json` sont des états locaux, réécrits en continu et non versionnés. Grafana est ouvert en lecture seule, sans mot de passe, mais seulement depuis ce PC (`127.0.0.1`).
