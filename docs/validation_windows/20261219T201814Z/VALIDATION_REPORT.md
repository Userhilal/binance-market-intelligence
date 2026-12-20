# Validation Windows — Binance Market Intelligence

Session UTC du 19 décembre 2026, démarrée dans `C:\IA-DEV\binance-market-intelligence` sur la branche `validation/asmaa-windows`, base `209dc91a6afe655ef4a505e2a0518e3089e077c2`. Le clone initial était propre. Identité Git existante vérifiée : ASMAA EL RHERARI, adresse noreply déjà configurée (environment.json). Aucun AGENTS.md trouvé dans le dépôt et ses parents examinés ; aucun import depuis binance-market-anomaly. Aucun push ni merge.

L'historique, le batch, la convergence et le nouveau RF ont été réellement exécutés. Des trades WebSocket ont traversé Kafka et les traitements Delta jusqu'aux scores des deux paires. PostgreSQL, Superset, Prometheus et Grafana fonctionnent ; les interfaces ont été ouvertes et les publications réelles vérifiées. **Cela ne constitue pas encore l'acceptation live complète** : les retards observés et l'absence de prévisions prospectives admissibles doivent rester visibles. Lire LIVE_VALIDATION.md pour le bilan opérationnel final, et RF_EVALUATION.md pour le modèle.

## Architecture → implémentation → preuve → état

| Composant | Fichiers | État constaté | Preuve actuelle | Travail restant |
|---|---|---|---|---|
| Git et contribution | .git, CONTRIBUTIONS.md | Branche dédiée ; identité vérifiée ; commits locaux ciblés | environment.json ; git log de la branche | Relecture par le binôme ; aucun push/merge autorisé |
| Python Windows | setup_project.ps1, requirements-*.txt | Python 3.12.10 explicite, .venv ; pip check réussi | host-freeze.txt, pip-check.txt | Réutiliser le venv, ne pas utiliser implicitement 3.14 |
| Docker | docker-compose.yml | Engine 29.6.1, Compose 5.2.0, desktop-linux ; Kafka/Spark opérationnels | environment.json ; inventaires et observations | Respecter 7,76 Gio et 3 CPU ; entraînement séparé du live |
| Runtime ML | requirements-runtime.txt, scripts/verify_runtime_spark.py | numpy 2.2.6, pandas 2.2.3, scipy 1.15.3, sklearn 1.7.1, joblib 1.5.1 ; Spark/Delta 4.0 | spark-runtime-probe.txt/json : driver et deux tâches workers | Préserver le runtime ; diagnostic/staging si futur échec |
| Binance Vision | ingestion/batch/download_historical.py | 24 archives officielles SHA-256 vérifiées ; 525600 minutes par paire | historical-download.txt, historical-audit.json | Aucun traitement 2024 revendiqué |
| Batch Delta | machine_learning/features/01_build_market_features.py | Bronze/Silver et 21 variables : 1051200 lignes, qualité et persistance PASS | spark-historical-batch.txt ; spark-feature-reports/ | Ne pas réécrire les sources ou rapports de référence sans inventaire |
| IF/K-Means/Z-scores | models/anomaly_detection, streaming/common | Bundles chargés et ordre des 17 entrées vérifié ; parité historique/live exacte sur la fenêtre contrôlée | spark-historical-parity.json : 119 lignes scorables par paire, écart max 0 | Divergence des taux mensuels archivés non résolue : bundle-drift.json |
| Acquisition | streaming/producer/binance_trade_producer.py | WebSocket BTC/ETH et livraison Kafka réels ; arrêt borné avec flush | producer-200.txt, kafka-readback.json ; logs live datés | Aucun ordre de trading ; surveiller erreurs/reconnexions |
| Streaming V3 | streaming/spark/03_run_phase6_pipeline.py ; lanceurs | Trois requêtes, Delta Bronze/Silver, bougies, scores, quarantaine et checkpoints persistants | LIVE_VALIDATION.md ; fichiers live-* | Latence et gate prospectif à apprécier sur les résultats finaux |
| Convergence Lambda | analytics/lakehouse/04_publish_unified_candles.py | Module absent complété ; sources versionnées, priorités déterministes, REST distingué, lacunes conservées | 4 tests Spark ; convergence-full-audit.json | Les trous entre historique et live ne sont pas comblés artificiellement |
| RF archivé p90 | scripts/restore_archived_rf.py | Métadonnées seules, arbres absents ; restauration explicitement refusée avant publication | rf-incomplete-rejection.txt ; 2 tests de sécurité | Une archive complète de confiance serait nécessaire pour cette expérience |
| RF return-1pct | machine_learning/forecast, run_phase789.ps1 | Nouvel entraînement Spark MLlib ; chargement et holdout complet vérifiés ; sorties séparées | RF_EVALUATION.md, rf-holdout-verification.json | Positifs rares, précision faible ; aucune supériorité globale revendiquée |
| Prometheus/Grafana | monitoring/metrics_server.py, monitoring/grafana | Exports manquants corrigés ; mesures du heartbeat et publication actuelle ; UI ouverte | 10 tests métriques ; captures ; DASHBOARDS.md | Disponibilité ne signifie pas fraîcheur ; mesures absentes omises |
| PostgreSQL/Superset | monitoring/superset, bootstrap_market.py | Rôle lecture seule vérifié, dataset et 8 graphiques réutilisables ; données et métadonnées persistantes après restart PG | postgres-rows-after-restart.txt ; bootstrap JSON ; captures | Panneaux de risque vides tant que prévisions admissibles absentes |

## Données et contrôles scientifiques

Période réelle : 1 décembre 2025 à 30 novembre 2026 UTC ; 1051200 minutes pour les deux paires. Les 24 ZIP pèsent 49486032 octets ; les CSV 161856262 octets. Le téléchargement annuel a suivi l'inventaire, les HEAD de taille, le contrôle disque et l'estimation des ressources. Le schéma académique mentionnant 2024 doit être corrigé dans le récit, pas par modification des dates des observations.

Le batch fournit 21 variables. Les détecteurs consomment les 17 entrées ordonnées du contrat partagé ; leurs modèles/scaler sont chargés uniquement depuis les deux Joblib suivis dans le commit de base et dont les SHA sont conservés. Le RF utilise 10 variables distinctes : log_return, abs_return, past_rv_5m, past_rv_15m, past_rv_60m, volume_change, trade_count_change, taker_buy_ratio, hour_sin, hour_cos. Aucune variable future n'entre dans ce vecteur.

Les 61 premières observations par paire sont exclues des détecteurs : il faut un précédent pour le rendement et 60 rendements antérieurs complets pour les fenêtres, d'où 122 exclusions au total. Ce contrat est différent de la chauffe RF. Les valeurs atypiques plausibles n'ont pas été supprimées. La préparation et la séparation chronologique du code des détecteurs ont été inspectées ; la calibration utilise une partie temporelle de train. La concordance exacte entre les bundles livrés et leurs rapports archivés n'est toutefois pas certifiée.

L'audit indépendant des bundles ne reproduit pas 7 groupes mensuels sur 8. Exemple : K-Means BTC octobre donne 134 alertes contre 124 archivées ; le score le plus proche du seuil en diffère d'environ 0,00226, pas 1e-7. Le test `tests/verify_history.py --models` échoue réellement et cet échec est conservé. La cause n'est pas établie. La parité Spark/live à écart 0 sur une fenêtre ne résout pas cette divergence de références. Seuils, modèles et rapports ont été préservés.

Sans labels d'anomalies fiables, aucune accuracy, précision, rappel, F1 ou ROC-AUC de détection n'est revendiquée. Le RF constitue une tâche supervisée différente, évaluée sur ses propres labels, UID et holdout ; voir RF_EVALUATION.md. Les performances realized-p90 ne lui sont pas attribuées.

La convergence complète a produit 1053600 bougies : par paire 525600 historiques, 1199 REST de réparation et 1 live à l'instant du snapshot. Deux chevauchements REST/live, zéro désaccord ; 26018 minutes manquantes par paire conservées. Ce snapshot ne prouve pas une heure de live ni toute l'acceptation Phase 7. Les cycles récents ultérieurs ont leurs propres audits et versions.

## Corrections démontrées et preuves

| Problème | Modification ciblée | Vérification |
|---|---|---|
| Python 3.11 indisponible | Création 3.12, validation du venv, dépendances hôte et runtime explicites | Setup terminé, pip check et probe driver/workers |
| Spark demandait 4 CPU pour 3 disponibles | Limite 2 CPU, cohérente avec local[2] | Démarrage réussi, limite effective inspectée |
| Healthcheck image expirant à 1 seconde | Override avec timeout 10 secondes | Spark healthy observé ; aucune confusion avec consommation réelle |
| Kafka localhost tentait ::1 | Exemple et nouveau .env local sur 127.0.0.1 | Producteur et relecture réels réussis |
| Phase 6 bypassait le wrapper | Wrapper commun, arguments métier/V3 conservés | 17 tests streaming, mock PowerShell, exécution réelle |
| CRLF du here-string cassait Bash | Suppression des CR dans les deux commandes Bash Windows | Premier échec conservé ; relance réelle réussie |
| Module de convergence absent | Implémentation selon contrats et vérificateurs | 4 tests Spark, convergence réelle auditée |
| REST ne fournissait pas vwap attendu | Canonical dérive quote_volume/base_volume | Échec réel conservé, test de schéma et reprise |
| Delta invalidait le cache du batch stateful | Matérialisation détachée avant écritures Gold | Test de 8 lignes : 16 évaluations avant, 8 après |
| Ctrl+C du client Docker ne prouvait pas l'arrêt Linux | Protocole de signal simple, commande ciblée d'arrêt, garde contre heartbeat précédent | Arrêt normal en 43,579 s, trois requêtes arrêtées ; checkpoints conservés |
| Ancienne restauration RF acceptait des métadonnées | Arbres exigés, PipelineModel.load source et staging, destinations existantes refusées | 2 tests de sécurité et refus réel de l'archive incomplète |
| Contrat RF ambigu | Confirmation return-1pct, chemins séparés et audits pré-fit | 3 tests Spark cible/causalité, mock de chemins, rechargement holdout complet |
| Panneaux sans métriques exportées | Mesures issues du heartbeat et résultats effectivement observés | 5 nouveaux tests échouaient avant, puis 10 tests métriques passent |
| Graphiques Superset en erreur temporelle | Intervalle mobile explicite relatif à now | Erreur UI observée, parseur installé sondé, rendu réel ensuite |

Une option `-DisableSqlCodegen` a été ajoutée pour un essai local réversible après une trace JVM montrant 188477 ms CPU dans C2 et 58860 ms dans C1 sur environ 656 secondes. Ce relevé ponctuel n'est pas une preuve causale d'optimisation ; les mesures avant/après et la décision de conservation figurent dans LIVE_VALIDATION.md. Les règles de calcul, watermark et seuils n'ont pas été modifiés.

## Tests et catégories de preuves

34 tests principaux et 17 tests streaming réussis dans Python 3.12. Dix tests métriques sont inclus dans les 34, pas à additionner. Deux probes PowerShell avec Docker simulé passent ; ils ne sont pas du live. Spark/Delta : 4 tests de convergence, 3 tests de cible/causalité et 2 tests de matérialisation, sur fixtures synthétiques isolées jamais publiées dans les dashboards. Analyse syntaxique : 122 sources Python analysées lors du relevé ; zéro erreur de parse PowerShell.

Les contrôles historiques actuels, le holdout RF rechargé et les observations live sont distincts. Aucun rejeu historique de transactions n'a été exécuté ni présenté comme live. Les REST de chauffe/réparation portent exchange_backfill ; seuls les vrais trades permettent la provenance live_stream. Zéro alerte peut être normal ; il n'y a alors aucune preuve de livraison d'une alerte effectivement déclenchée. Aucune garantie exactly-once globale ou de haute disponibilité n'est déduite des reprises locales.

## Sécurité, volumes et limites

Aucun volume, topic, checkpoint, jeu de données, modèle ou rapport préexistant supprimé. Les deux volumes anonymes examinés appartenaient aux logs Mosquitto d'autres projets ; aucun ancien volume Binance trouvé. Aucun autre projet arrêté. Les chemins batch exacts ont été prouvés absents avant leur première création. Les rapports archivés sont préservés, les nouveaux rapports datés. Les logs complets restent locaux sous *.raw.log ignorés ; les extraits destinés à Git sont relus et ne contiennent pas de secrets.

La revue automatique avait initialement refusé le batch, faute de preuve sur les destinations partagées. Les contrôles en lecture seule ont ensuite montré ces trois chemins et le dossier de rapports absents ; la relance a été autorisée. Voir approval-review.txt et batch-targets-before.json. Aucun contournement de cette restriction.

Docker dispose de 7,76 Gio et 3 CPU, pas des 24 Go de l'hôte. Les fichiers d'observations contiennent la consommation réelle échantillonnée ; les limites déclarées ne constituent pas un pic mesuré. Les requêtes ont parfois dépassé largement leur trigger de cinq secondes. Les performances et le gate live ne doivent donc pas être déclarés conformes par extrapolation des tests.

## Livraison et reprise

- COMMANDS.md : commandes exécutées, codes et preuves.
- LIVE_VALIDATION.md : observations live, arrêt/reprise, limites opérationnelles finales.
- RUNBOOK.md : lancement, arrêt, reprise et cycles de publication sans concurrence de writers.
- DEMO.md : scénario reproductible, absence d'alertes/risques traitée honnêtement.
- RF_EVALUATION.md : rareté, métriques, baseline et sauvegarde locale du modèle complet.
- DASHBOARDS.md : services, persistance et captures réellement prises.
- CONTRIBUTIONS.md : attribution Asmaa et assistance des outils.
- ACADEMIC_SYNTHESIS.md et PPT_OUTLINE.md : matière prête à relire pour rapport/PPT.

La lecture de ces documents permet au binôme de reprendre à partir des tables, modèles, checkpoints et preuves actuels, sans reconstruire un environnement vide. L'acceptation complète reste subordonnée aux contrôles live explicitement indiqués comme réussis ; aucun écran archivé ne doit remplacer une mesure manquante.


## Résultat final de clôture

Phase 6 vérifiée après rattrapage : 122701 trades valides en Bronze/Silver, 54 bougies et 54 scores par paire, zéro doublon Silver/Gold, 16 bougies conservées en quarantaine, concordance REST des 108 bougies et une alerte Delta effectivement retrouvée dans Kafka. Le vérificateur termine exit 0 à 22:59:55 UTC. Cette preuve ne remplace pas le gate live de fraîcheur/forecast, resté en échec. Les producteurs sont arrêtés après flush ; les volumes et checkpoints sont conservés.

La dernière publication réussie contient 4324 mesures SQL, dont 324 live_stream ; le reste est marqué REST ou holdout actuel. Zéro forecast prospectif et zéro issue appariée : aucune validation prospective complète revendiquée. L'alerte naturelle de 22:01 est calculée en rattrapage, pas en faible latence. Voir LIVE_VALIDATION.md, snapshot-final-summary.json et les captures finales.

L'audit complémentaire bundle-overlap-current.json calcule réellement taux, quantiles, recouvrements des trois détecteurs et stabilité des Z-scores sur les données disponibles. Il confirme encore 7 groupes de références divergents sur 8 ; aucune métrique supervisée d'anomalies n'est ajoutée. Les nouveaux diagnostics sont en inférence seulement, sans ajustement des modèles ou seuils.

Tests finaux : 34 principaux + 17 streaming + 9 Spark sur fixtures ; deux probes PowerShell simulés ; 122 sources Python et 21 scripts PowerShell sans erreur syntaxique. Le test historique de reproduction des bundles reste en échec et le gate live complet reste non passé. L'option codegen demeure expérimentale, sans gain de fraîcheur validé.
