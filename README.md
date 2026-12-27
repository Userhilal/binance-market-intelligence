# Binance Market Intelligence

Analyse de la volatilité et détection d’anomalies en temps réel sur BTC/USDT et ETH/USDT.
Projet académique de **Hind HILAL** et **Asmae EL RHERARI**. Données publiques réelles de Binance uniquement, sans clé ni compte. Aucun conseil ni ordre de trading.

![Architecture](docs/architecture-finale-corrigee.png)

## Ce que fait le projet

- **Historique.** 24 archives mensuelles officielles, soit 1 051 200 bougies d’une minute (décembre 2025 → novembre 2026), contrôlées puis rangées dans Delta Lake : Bronze, Silver, Gold et Features.
- **Temps réel.** Les transactions arrivent par WebSocket, passent par Kafka, puis Spark Structured Streaming reconstruit les bougies et calcule les mêmes 21 variables.
- **Deux branches de Machine Learning indépendantes.**
  - Anomalies : Isolation Forest, MiniBatch K-Means et règle Z-score.
  - Risque : Random Forest Spark MLlib, probabilité d’un mouvement d’au moins 1 % à cinq minutes.
- **Restitution.** Superset montre le marché, Grafana suit la technique et les modèles.

## Démarrer

Prérequis : Windows, Python 3.12, Docker Desktop (3 processeurs et 7,5 Gio au moins). Détails, durées et arrêt : **[delivery/DEMARRAGE.md](delivery/DEMARRAGE.md)**, seul guide à suivre.

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Install
```

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Live
```

Superset : http://127.0.0.1:19096/ · Grafana : http://127.0.0.1:19095/

## Résultats sur la période de test

| Modèle | Précision | Rappel | F1 |
|---|---:|---:|---:|
| Isolation Forest, BTC / ETH | 55,7 % / 50,8 % | 56,8 % / 71,3 % | 0,562 / 0,593 |
| MiniBatch K-Means, BTC / ETH | 39,8 % / 37,5 % | 59,9 % / 70,2 % | 0,478 / 0,489 |
| Règle Z-score, BTC / ETH | 16,8 % / 16,2 % | 35,4 % / 46,6 % | 0,228 / 0,240 |
| Random Forest, risque ≥ 1 % à 5 min | 5,0 % | 23,0 % | 0,082 |

Les détecteurs sont comparés à une référence de marché, faute d’étiquettes humaines. Le risque est un événement très rare (0,25 % des minutes) : le modèle classe bien les minutes (ROC-AUC 0,877), mais la plupart de ses alertes sont fausses. Explications et limites : [docs/CONFORMITE.md](docs/CONFORMITE.md).

## Documentation

| Document | Contenu |
|---|---|
| [delivery/DEMARRAGE.md](delivery/DEMARRAGE.md) | Installer, lancer, arrêter, vérifier |
| [docs/DEMONSTRATION.md](docs/DEMONSTRATION.md) | Déroulé de la soutenance et questions probables |
| [docs/VALIDATION_FINALE.md](docs/VALIDATION_FINALE.md) | Matrice de validation : test, preuve, verdict de chaque composant |
| [docs/CONFORMITE.md](docs/CONFORMITE.md) | Écarts corrigés par rapport au schéma, résultats détaillés, limites |
| [evidence/version-finale](evidence/version-finale/) | Captures et rapports de l’exécution finale |
| [docs/validation_windows](docs/validation_windows/) | Rapports de validation du 19 au 21 décembre 2026 |
| [docs/delivery/ROADMAP_CONSOLIDATED.md](docs/delivery/ROADMAP_CONSOLIDATED.md) | Feuille de route, étapes 0 à 9 |
| [docs/archive](docs/archive/) | Anciens guides, pour l’historique seulement |

## Organisation du code

| Dossier | Rôle |
|---|---|
| `ingestion/batch` | Téléchargement et contrôle des archives, contexte REST |
| `streaming/producer`, `streaming/spark` | Collecte WebSocket vers Kafka, pipeline Spark temps réel |
| `machine_learning` | Contrat des 21 variables, détecteurs, modèle de risque |
| `models` | Modèles entraînés, contrôlés par empreinte SHA-256 |
| `monitoring` | Tableaux Superset et Grafana, dérive et performance |
| `delivery`, `delivery.ps1`, `compose.release.yml` | Installation et pilotage de l’ensemble |
| `tests`, `diagnostics` | Tests automatiques et contrôles sur données réelles |

Le rapport académique est remis séparément. Ne pas supprimer les volumes Docker : ils contiennent les données et les points de reprise.
