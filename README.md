> État actuel : la branche `asmaa/release-v1` a été publiée sur GitHub et fusionnée dans `main` par la PR #2 (commit de fusion `443e31d`). Des corrections locales postérieures (commande Verify, contrôle de fraîcheur périodique, libération Spark, noms des métriques) ne sont pas encore publiées. Le transfert à Hind n'est pas encore effectué. Procédure de référence : [GUIDE.md](delivery/GUIDE.md). Usage : [utilisation locale continue, arrêt et reprise](delivery/LOCAL_USAGE.md). Dernières preuves : [retard des prévisions, 21 décembre](docs/validation_windows/20261221T005538Z/REPORT.md) (objectif de fraîcheur encore manqué) ; [vérification ciblée du 20 décembre au soir](docs/validation_windows/20261220T225307Z/REPORT.md) ; historique : [live 19:28–20:27](docs/validation_windows/20261220T190000Z/LIVE_1928_2027.md), [présentation Superset](docs/presentation/SUPERSET.md). La validation sur une autre machine reste à faire.

> Candidate finale Windows : consulter [la procédure unique RC1](delivery/GUIDE.md), [la checklist Hind](delivery/HIND_CHECKLIST.md) et [les limites explicites](delivery/LIMITS.md). Les anciens guides ci-dessous décrivent les étapes historiques.

# Binance Market Intelligence — version consolidée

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

Décision de cible confirmée le 19 décembre 2026 : les lanceurs Phase 8 utilisent désormais `return-1pct` avec des sorties suffixées `return-1pct-v1`. `-Target realized-p90` reste une expérience explicite séparée. Les rapports archivés ne constituent pas une évaluation du nouveau modèle. Le clone Git exclut les archives de marché et les Parquet ; la collecte officielle doit être exécutée et contrôlée avant le batch.
