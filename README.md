# Binance Market Intelligence — version consolidée

Projet académique BTCUSDT / ETHUSDT, données publiques réelles Binance uniquement. Architecture Lambda : traitement historique, flux WebSocket/Kafka/Spark, Delta Lake, détection d'anomalies, classification supervisée du risque de volatilité, Grafana et Superset.

**Correctif du launcher Phase 6 (2026-12-15) inclus. Statut de cette livraison : corrections intégrées, vérification hors ligne réussie, acceptation live encore ouverte.** Aucune exécution Docker/Spark complète ni collecte directe nouvelle n'est revendiquée dans cette livraison. Le modèle d'anomalies doit être vérifié dans scikit-learn 1.7.1. Les anciennes preuves ne sont pas des mesures directes actuelles.

- [Guide Windows — ordre d'exécution, phase 0 à 9](docs/delivery/START_HERE.md)
- [Architecture et roadmap consolidées](docs/delivery/ROADMAP_CONSOLIDATED.md)
- [Exécution intégrée Phase 6.5–6.11](docs/delivery/PHASE6_EXECUTION.md)
- [Résultats de cette validation et limites](docs/delivery/CONSOLIDATION_REPORT.md)
- [Analyse des anomalies et limites scientifiques](docs/anomaly_detection/FINAL_PHASE4_PHASE5_ASSESSMENT.md)
- [Preuves archivées](evidence/README.md)

Ne pas supprimer les volumes Docker ou checkpoints existants. Ne pas réutiliser un ancien instantané comme live. Les anciens guides conservés dans l'archive sont historiques ; START_HERE.md est la procédure de référence. Les fichiers `monitoring/snapshot.json`, `monitoring/stream-health.json`, `monitoring/forecast-metrics.json` et `data/raw/recovery.jsonl` sont générés par les opérations réelles et ne sont pas préremplis par une démonstration.
