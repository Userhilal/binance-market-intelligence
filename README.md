> **Démarrer : [delivery/DEMARRAGE.md](delivery/DEMARRAGE.md)** (guide unique). Le rapport technique académique est remis séparément et n'est pas versionné. État : la PR #2 a été fusionnée dans `main` (`443e31d`) le 20 décembre ; les corrections du 21 décembre (dont la validation par clone neuf) y ont été fusionnées ensuite ; `main` est la version livrée. Une installation depuis un clone neuf a été validée sur le PC de développement le 21 décembre ; aucune autre machine n'a été testée. Preuves récentes : [validation par clone neuf](docs/validation_windows/20261221T030000Z-clean-clone/REPORT.md), [reprise de la pile historique](docs/validation_windows/20261221T040345Z-reference-resume/REPORT.md), [expérience du watermark](docs/validation_windows/20261221T020800Z-watermark/REPORT.md), [retard des prévisions](docs/validation_windows/20261221T005538Z/REPORT.md). Référence détaillée : [GUIDE.md](delivery/GUIDE.md) ; [usage continu](delivery/LOCAL_USAGE.md).

> Les anciens guides ci-dessous décrivent les étapes historiques ; seul [DEMARRAGE.md](delivery/DEMARRAGE.md) fait foi pour lancer le projet. Limites : [LIMITS.md](delivery/LIMITS.md).

# Binance Market Intelligence — version consolidée

**Version conforme au schéma d’architecture final (27 décembre 2026).** Un seul contrat de 21 variables, calculé de la même façon pour l’historique et le direct, alimente deux branches indépendantes : détection d’anomalies (Isolation Forest, MiniBatch K-Means, Z-score) et risque de mouvement d’au moins 1 % à +5 min (Random Forest Spark MLlib). Grafana suit la technique, les scores, la dérive et la performance réelle ; Superset montre le marché.

- [Matrice de conformité, résultats et limites](docs/CONFORMITE.md)
- [Preuves d’exécution](evidence/architecture-finale/README.md)
- Réentraîner depuis les archives officielles : `run_training.ps1`, collecte arrêtée

Projet académique BTCUSDT / ETHUSDT, données publiques réelles Binance uniquement. Architecture Lambda : traitement historique, flux WebSocket/Kafka/Spark, Delta Lake, détection d'anomalies, classification supervisée du risque de volatilité, Grafana et Superset.

**Validation Windows du 19 décembre 2026 : historique, batch, modèle RF return-1pct et rechargement vérifiés ; acquisition et traitements live exécutés ; Grafana et Superset ouverts sur la publication réelle. L’acceptation live complète reste conditionnée à la fraîcheur et aux prévisions prospectives.** Voir le [rapport daté](docs/validation_windows/20261219T201814Z/VALIDATION_REPORT.md) et ses limites, notamment les divergences des références d’anomalies.

- [Validation Windows Asmaa — session courante](docs/validation_windows/20261219T201814Z/VALIDATION_REPORT.md)
- [Guide Windows — ordre d'exécution, phase 0 à 9](docs/delivery/START_HERE.md)
- [Architecture et roadmap consolidées](docs/delivery/ROADMAP_CONSOLIDATED.md)
- [Exécution intégrée Phase 6.5–6.11](docs/delivery/PHASE6_EXECUTION.md)
- [Revue consolidée antérieure (référence)](docs/delivery/CONSOLIDATION_REPORT.md)
- [Analyse des anomalies et limites scientifiques](docs/anomaly_detection/FINAL_PHASE4_PHASE5_ASSESSMENT.md)
- [Preuves archivées](evidence/README.md)

Ne pas supprimer les volumes Docker ou checkpoints existants. Ne pas réutiliser un ancien instantané comme live. Les anciens guides conservés dans l'archive sont historiques ; START_HERE.md est la procédure de référence. Les fichiers `monitoring/snapshot.json`, `monitoring/stream-health.json`, `monitoring/forecast-metrics.json` et `data/raw/recovery.jsonl` sont générés par les opérations réelles et ne sont pas préremplis par une démonstration.

Décision de cible confirmée le 19 décembre 2026 : les lanceurs Phase 8 utilisent désormais `return-1pct` avec des sorties suffixées `return-1pct-v1`, puis `return-1pct-v2` depuis le modèle à 21 variables. `-Target realized-p90` reste une expérience explicite séparée. Les rapports archivés ne constituent pas une évaluation du nouveau modèle. Le clone Git exclut les archives de marché et les Parquet ; la collecte officielle doit être exécutée et contrôlée avant le batch.
