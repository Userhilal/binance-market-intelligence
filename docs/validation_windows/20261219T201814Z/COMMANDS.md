# Commandes et résultats de la session

Ce registre présente les commandes utiles réellement lancées. Les sorties relues associées sont dans ce dossier. Les probes exploratoires précédant la création du dossier (Git, Python et Docker) ont leurs résultats consolidés dans environment.json et les inventaires. Les commandes proposées dans RUNBOOK.md ne sont pas toutes des commandes exécutées : ne pas les confondre avec ce registre.

| Commande | Résultat actuel | Preuve |
|---|---|---|
| git status --short ; branch ; remote -v ; log -5 ; config user.name/user.email | Clone propre initialement ; main, origin Userhilal ; un commit 209dc91 ; identité locale vérifiée | environment.json et rapport |
| git switch -c validation/asmaa-windows | Exit 0, branche créée | Branche actuelle |
| py -0p ; py -3.12 --version | Python 3.12.10 disponible ; 3.14 par défaut explicitement écarté | environment.json |
| docker version/context/info/compose ls/ps/volume ls | Accès sandbox refusé initialement, puis accès autorisé réussi ; desktop-linux, 7,76 Gio, 3 CPU | environment.json, inventaires |
| docker compose config --quiet | Exit 0 | Vérification courante |
| pip install -r requirements-phase6.txt -r requirements-ml.txt | Premier essai timeout files.pythonhosted.org ; deuxième essai réussi, exit 0 | pip-install.txt |
| pip check ; pip freeze | Aucun conflit ; versions enregistrées | pip-check.txt, host-freeze.txt |
| unittest discover -s tests -v | 34 tests, exit 0 après corrections (2 tests RF et 5 tests Grafana ajoutés) | tests-main-final.txt |
| unittest discover -s streaming/tests -v | 17 tests, exit 0 après correction du wrapper | tests-streaming-final.txt |
| tests/verify_launcher_interpolation.ps1 | Réussite après correction de portée du mock ; aucune exécution Docker par ce test | powershell-interpolation.txt |
| tests/verify_target_paths.ps1 | Réussite ; aucun entraînement exécuté par ce test | target-paths.txt |
| Parseur PowerShell de tous les ps1 ; AST Python | 0 erreur PowerShell ; 101 sources Python analysées au premier relevé | Rapport ; refaire pour sources ajoutées |
| HEAD des 24 ZIP Binance Vision | 24 réponses exploitées, 49 486 032 octets ZIP | historical-size-estimate.json |
| ingestion/batch/download_historical.py | Exit 0, 24 SHA-256 vérifiés et CSV extraits | historical-download.txt |
| tests/audit_historical.py | Exit 0, 525 600 minutes par paire, PASS | historical-audit.txt/json |
| tests/verify_history.py --models | Exit 1, BTCUSDT 2026-10 minibatch_kmeans alert rate | history-model-verification.txt |
| diagnostics/audit_bundle_drift.py --output ... | Exit 0 du diagnostic ; 7 groupes sur 8 divergent des références, ce n’est pas une acceptation modèle | bundle-drift.json |
| Probe HTTP Binance et WebSocket direct borné | HTTP 200 ; première lecture PowerShell e/E échouée, seconde : 12 événements réels | binance-http.json, websocket-access*.json |
| docker compose up -d kafka spark | Exit 1 après téléchargement : Spark demande 4 CPU pour 3 disponibles | compose-cpu-blocker.txt |
| docker compose up -d kafka ; create_phase6_topics.ps1 | Exit 0 ; topics idempotents créés | kafka-start.txt, kafka-topics.txt |
| producteur Python --max-messages 200 --log-every 50 | Exit 0 ; 200 livrés, 0 échec, 0 restant après flush | producer-200.txt |
| Consumer Kafka assigné aux offsets initiaux, sans auto-commit | 200 relus : ETH 143 / BTC 57 ; 0 doublon de clé, 0 erreur | kafka-readback.json |
| setup_project.ps1 après correction CPU | Exit 0 ; CLEAN_RUNTIME_OK et setup terminé | setup-runtime.txt |
| validate_archive(evidence/models/volatility-rf) | Exit 1 attendu : arbres Parquet absents ; aucune destination publiée | rf-incomplete-rejection.txt |
| docker compose exec ... scripts/verify_runtime_spark.py | Exit 0 ; versions exactes driver + deux tâches workers, bundles chargés et ordre 17 entrées vérifié | spark-runtime-probe.txt |

Les états définitifs des traitements Spark, de l’entraînement et de la démonstration figurent dans VALIDATION_REPORT.md. Aucun push ni merge n’est autorisé ou effectué. Aucun volume, topic ou checkpoint n’a été supprimé.


## Exécutions Spark, RF et restitution

| Commande exécutée | Résultat / code | Preuve |
|---|---|---|
| Wrapper Spark → machine_learning/features/01_build_market_features.py, BINANCE_FEATURE_REPORT_DIR dirigé vers la session | Exit 0 ; 1051200 lignes ; 21 variables ; qualité/persistance PASS | spark-historical-batch.txt ; spark-feature-reports |
| Wrapper Spark → streaming/scripts/phase6_runtime_probe.py, fenêtre historique réelle de 180 minutes par paire | Exit 0 ; 119 lignes scorables par paire ; différence maximale 0 | spark-historical-parity.txt/json |
| Wrapper Spark → tests/verify_convergence_spark.py | Exit 0 ; 4 tests après correctif vwap | spark-convergence-tests-final.txt |
| Wrapper Spark → tests/verify_forecast_spark.py | Exit 0 ; 3 tests d'horizon, seuil inclusif et causalité | spark-forecast-tests.txt |
| run_phase789.ps1 -Step Train -Target return-1pct | Exit 0 ; nouveau modèle complet ; ressources contrôlées avant fit | rf-return-1pct-training.txt ; rf-pre-fit-audit.json ; rf-return-1pct-metrics.json |
| run_phase789.ps1 -Step VerifyHoldout -Target return-1pct | Exit 0 ; PipelineModel.load, 157670 lignes ; zéro désaccord | rf-holdout-reload-verification.txt ; rf-holdout-verification.json |
| Publication complète analytics/lakehouse/04_publish_unified_candles.py sur les tables présentes et copie datée du recovery officiel | Exit 0 ; 1053600 bougies ; lacunes conservées ; zéro désaccord REST | convergence-full-execution.txt ; convergence-full-audit.json |
| docker compose -f monitoring/grafana/compose.yml up -d | Services démarrés ; Prometheus/exporteur sondés et UI ouverte | DASHBOARDS.md ; captures |
| setup_superset.ps1 | Build/initialisation réussis ; secrets locaux ignorés | superset-setup.txt ; bootstrap JSON |
| .venv/Scripts/python.exe monitoring/superset/bootstrap_market.py --report <rapport daté> | Relances idempotentes ; mêmes IDs ; 8 graphiques | superset-bootstrap*.json ; superset-after-db-restart.json |
| docker compose … restart market-db (uniquement le projet binance-superset) | Healthy ensuite ; métadonnées et 4006 lignes conservées ; aucun volume supprimé | postgres-rows-after-restart.txt ; superset-after-db-restart.json |
| Parseur Superset get_since_until('Last hour') | Exit 1 ; From date cannot be larger than to date, reproduisant l'erreur UI | DASHBOARDS.md |
| Parseur Superset get_since_until('Last 1 hour') | Exit 0 mais borne à minuit, inadaptée au live | DASHBOARDS.md |
| Bootstrap avec intervalle DATEADD(DATETIME('now'), -1, HOUR) : DATETIME('now') | Exit 0 ; cours/volumes rendus après correction | superset-time-range-fixed.json/txt ; captures réelles |
| run_phase789.ps1 -Step Refresh -Target return-1pct -PublishSuperset (cycle 1) | Exit 0 ; 1002 bougies exportées ; 4006 mesures SQL ; 0 prévision admissible | live-cycle-01.txt |
| Même commande, cycle 2 | Exit 0 ; 1032 bougies ; 4096 mesures SQL ; ledger/outcomes 0 | live-cycle-02.txt ; rapport live-outcomes |
| verify_live.ps1 -CheckSuperset | Exit 1 au premier gate ; pas de fraîcheur bougies/scores, ni prévision ni résultat apparié, pour les deux paires | live-acceptance-gate.txt ; contrôle SQL/API séparé, non exécuté par ce gate court-circuité |

## Observations et reprise Phase 6

Les fichiers live-02/03/04/05 sont des exécutions distinctes, pas un seul flux continu garanti. Les transactions proviennent toujours du WebSocket réel ; aucune transaction Binance Vision n'a été rejouée.

| Commande | Résultat constaté | Preuve |
|---|---|---|
| run_phase6_pipeline.ps1, premier lancement Windows | Échec CRLF dans Bash ; pas de requêtes démarrées | live-01-pipeline.txt |
| Lanceur réel après normalisation LF | Trois requêtes puis échec vwap manquant dans le contexte REST ; source Kafka préservée | live-02-pipeline.txt ; live-02-failed-health.json |
| Producteur --duration-seconds 600 --log-every 2000 | Exit 0 ; 22385 livrés, 0 échec, 0 restant | live-02-producer.txt |
| Reprise après correction vwap, mêmes checkpoints | Query IDs conservés, nouveaux run IDs ; scores et absence d'alertes observés, retard élevé | live-03-pipeline.txt ; live-03-observations.jsonl |
| Producteur --duration-seconds 1200 --log-every 2000 | Exit 0 ; 54456 livrés, 0 échec, 0 restant | live-03-producer.txt |
| request_phase6_stop.py --allow-legacy-termination | Interruption explicite de l'ancien driver sans protocole ; ne constitue pas un arrêt gracieux | live-03-legacy-stop.txt ; checkpoints conservés |
| run_phase6_pipeline.ps1 -RunSeconds 1200 | Reprise avec protocole d'arrêt normal ; Bronze/Silver avancent ; Gold trop lent | live-04-pipeline.txt ; live-04-observations.jsonl |
| Producteur --duration-seconds 1200 --log-every 2000 | Exit 0 ; 31960 livrés, 0 échec, 0 restant | live-04-producer.txt |
| stop_phase6_pipeline.ps1 | Exit 0 ; arrêt normal en 43,579 s ; état arrêté des trois requêtes | live-04-clean-stop.txt ; live-04-stopped-health.json |
| Signal QUIT non destructif au seul JVM Spark identifié | Trace ponctuelle : compilation C2/C1 importante, pas de preuve causale seule | live-04-thread-diagnostic.json ; log brut local conservé |
| tests/verify_batch_materialization_spark.py avant/après correctif | Avant : 16 évaluations pour 8 lignes, test échoué. Après : 8 évaluations, test réussi | batch-materialization-before.txt ; batch-materialization-after.txt |
| run_phase6_pipeline.ps1 -RunSeconds 900 -DisableSqlCodegen | Essai optionnel, même checkpoint et règles ; trois query IDs conservés et nouveaux run IDs | live-05-pipeline.txt ; LIVE_VALIDATION.md pour bilan |
| stop_phase6_pipeline.ps1 pendant cette expérience | Exit 0 ; arrêt normal en 81,208 s ; état arrêté confirmé ; aucun force-kill | live-05-clean-stop.txt ; live-05-stopped-health.json |

Les exécutions finales de rattrapage et vérification, si présentes, sont décrites dans LIVE_VALIDATION.md avec leurs codes. Les journaux *.raw.log sont conservés localement mais exclus de Git. Les textes de commande ci-dessus résument parfois les options de chemins : les rapports structurés conservent les destinations, versions et identités utilisées.

Le test de matérialisation a aussi été exécuté sur une vraie agrégation Structured Streaming avec watermark, checkpoint de fixture et availableNow : 2 tests réussis dans batch-materialization-stateful.txt, en 269,051 s, exit 0. Le total Spark de la session est donc 9 tests (4 convergence + 3 cible/causalité + 2 matérialisation). Ces tests ne prouvent pas un SLA live.

`diagnostics/summarize_validation_metrics.py docs/validation_windows/20261219T201814Z` agrège les JSONL réellement enregistrés : micro-batchs dédupliqués par requête/run/batch, maxima Docker échantillonnés et compteurs de livraison des producteurs. Les moyennes producteur couvrent le temps journalisé de la borne jusqu’au flush, pas uniquement les secondes de socket connecté. Les numInputRows Spark ne sont jamais additionnés comme nombre de transactions uniques.


## Clôture réellement exécutée

| Commande | Résultat / code | Preuve |
|---|---|---|
| Producteur --duration-seconds 600 --log-every 2000 (dernière observation) | Exit 0 ; 13700 livrés, 0 échec/restant | live-05-producer.txt |
| run_phase789.ps1 -Step Recover puis run_phase6_pipeline.ps1 -AvailableNow | Exit 0 à 22:54:36 UTC ; sources live acquises drainées ; 1 alerte naturelle | live-drain-recovery.txt ; live-06-drain.txt ; live-06-drained-health.json |
| streaming/scripts/verify_phase6_pipeline.ps1 | Exit 0 à 22:59:55 ; 122701 trades ; 108 bougies/scores ; 0 doublon ; REST PASS ; 1 ID alerte Kafka | phase6-final-verification.txt |
| Consumer Kafka read-only alert topic | Premier probe : assertion de fin sur partition vide. Relance : 1 record/1 ID, offsets complets, aucun commit | kafka-alert-first-probe.txt ; kafka-alert-readback.json |
| run_phase789.ps1 -Step Refresh -Target return-1pct -PublishSuperset, cycle 3 après vérification | Exit 0 à 23:05:09 ; 1108 bougies exportées, 4324 mesures SQL, forecasts/outcomes 0 | live-cycle-03.txt ; convergence-final-recent.json ; snapshot-final-summary.json |
| diagnostic audit_bundle_drift.py --output .../bundle-overlap-current.json | Exit 0 de l'inférence ; taux/quantiles/recouvrements/stabilité calculés, 7/8 divergences confirmées | bundle-overlap-current.json |
| Requêtes Prometheus via l'exporteur, PostgreSQL par origine et privilèges du lecteur | Exit 0 ; up=1, séries des trois requêtes ; SELECT seul autorisé | prometheus-current-queries.json ; postgres-final-publication-and-role.txt |
| Rechargement navigateur Superset/Grafana après publication | Cours/volumes visibles, deux risques sans résultats ; captures réelles | DASHBOARDS.md ; captures finales |

Le refus initial de revue automatique sur le batch a été levé après preuve des destinations absentes ; aucun contournement. Aucun push/merge, suppression de volume/topic/checkpoint ou arrêt de projet tiers.
