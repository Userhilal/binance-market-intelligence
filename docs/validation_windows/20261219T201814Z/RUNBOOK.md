# Lancement, arrêt et reprise Windows

Racine de cette session : `C:\IA-DEV\binance-market-intelligence`. Branche : `validation/asmaa-windows`. Utiliser exclusivement `.venv\Scripts\python.exe` côté Windows (Python 3.12.10). L’image Spark possède son propre Python 3.13.5 ; les versions ML sont contrôlées séparément pour driver et workers.

## Préparation et données

```powershell
Set-Location C:\IA-DEV\binance-market-intelligence
git status --short
docker info --format 'Memory={{.MemTotal}} CPUs={{.NCPU}}'
.\setup_project.ps1
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m unittest discover -s streaming/tests -v
```

Le setup conserve les `.env`, topics et volumes. Un runtime existant est validé ; s’il échoue, ne pas supprimer son répertoire : conserver l’erreur et préparer un nouveau répertoire staging. Ne pas lancer plusieurs setup simultanément.

Les 24 archives ont été collectées et auditées dans cette session. La commande `run_phase123.ps1` retélécharge seulement les archives absentes ou invalides, mais le job batch peut réécrire les tables/rapports de travail : vérifier leurs chemins et préserver les rapports existants avant relance. Pour une validation nouvelle sans toucher aux rapports archivés, passer `BINANCE_FEATURE_REPORT_DIR` vers un sous-dossier de session via `docker compose run -e`.

```powershell
docker compose exec -T spark bash scripts/spark_batch.sh scripts/verify_runtime_spark.py
docker compose exec -T spark bash scripts/spark_batch.sh tests/verify_convergence_spark.py
docker compose exec -T spark bash scripts/spark_batch.sh tests/verify_forecast_spark.py
```

Ces deux derniers scripts utilisent uniquement des fixtures synthétiques de test. Elles ne sont ni publiées ni présentées comme données de marché.

## Entraînement séparé du live

Après audit des archives, construction et contrôle de `silver/market_features`, puis contrôle des effectifs positifs et ressources :

```powershell
.\run_phase789.ps1 -Step Train -Target return-1pct
.\run_phase789.ps1 -Step VerifyHoldout -Target return-1pct
```

Ne pas lancer cet entraînement avec streaming ou dashboards. Le modèle, le holdout et les métriques portent `return-1pct-v1`. Un artefact existant fait échouer Train : vérifier le modèle existant ou choisir explicitement de nouveaux chemins datés dans le job Python, sans `--overwrite-existing`. `-Target realized-p90` conserve l’expérience précédente ; le RF archivé incomplet ne permet aucune restauration.

Le seuil métier reste 0,01. Le seuil de probabilité est sélectionné sur validation, pas sur test. La bougie t se clôt à t+1, la bougie cible t+5 à t+6 : cinq minutes réelles après la décision nominale. Le délai réel de calcul réduit le temps restant.

## Observation bornée Phase 6

```powershell
.\run_phase6_all.ps1 -StartingOffsets earliest -MaxOffsetsPerTrigger 10000
```

Le probe de parité historique doit passer ; son échec ne doit pas être ignoré. Le contexte REST est officiel, clôturé et distinct des trades live. Observer environ dix minutes, puis relever les requêtes, offsets, fraîcheur, micro-batchs, tables et ressources. Une alerte n’est pas garantie.

Arrêter d’abord le producteur par Ctrl+C et attendre son flush, ensuite, dans un autre terminal, exécuter `.\streaming\scripts\stop_phase6_pipeline.ps1`. Cette commande cible uniquement le driver Phase 6 du conteneur du projet ; elle ne supprime aucun checkpoint. Le Ctrl+C de la commande Docker ne garantit pas à lui seul l’arrêt du driver Linux. Le lanceur exécute le vérificateur final. Conserver les topics, tables et checkpoints. Ne pas interrompre un autre projet.

Pour une reprise, relancer la même commande avec les mêmes chemins V3. Les checkpoints existants priment sur `earliest`. Contrôler le dernier batch avant arrêt et le premier batch après reprise ; comparer unicité Silver/Gold et offsets. Ne pas prétendre à un exactly-once global sans preuve.

## Restitution après validation des traitements

```powershell
docker compose -f monitoring/grafana/compose.yml up -d
.\setup_superset.ps1
.\.venv\Scripts\python.exe monitoring/superset/bootstrap_market.py --report monitoring/superset/output/bootstrap-local.json
.\run_phase789.ps1 -Step Refresh -Target return-1pct -PublishSuperset
.\verify_live.ps1 -CheckSuperset
```

Mesurer la mémoire avant d’ajouter chaque service. Superset lit PostgreSQL alimenté par publication, pas un dossier Delta. Ses secrets locaux restent dans `monitoring/superset/.env`. Le bootstrap crée un dataset et huit graphiques distincts réutilisables ; voir DASHBOARDS.md. Vérifier leurs dates/provenances après chaque publication. Aucun snapshot archivé ne doit être copié dans le runtime.

Après arrêt des processus du projet, `docker compose stop spark kafka` conserve les volumes. Arrêter Grafana/Superset uniquement si ces services ont été démarrés pour cette démonstration et ne sont pas utilisés par le binôme.

Pour une observation automatiquement bornée, après succès des probes et sans entraînement en cours, lancer dans deux terminaux :

```powershell
.\.venv\Scripts\python.exe streaming/producer/binance_trade_producer.py --duration-seconds 600
.\streaming\scripts\run_phase6_pipeline.ps1 -RunSeconds 660 -MaxOffsetsPerTrigger 10000
```

La durée producteur commence après son précontrôle Kafka ; celle de Spark commence après le démarrage des requêtes. Le décalage de démarrage peut réduire le recouvrement : conserver les heures effectives et adapter la borne suivante selon les mesures. La fin de la borne arrête proprement les requêtes et conserve leurs checkpoints. Exécuter ensuite le vérificateur final ; cette option ne garantit pas dix minutes de bougies complètes ni une alerte.

`Watch` conserve le verrou Phase 789 pendant toute la boucle. Ne pas lancer Recover, Refresh ou verify_live en parallèle : ce dernier appelle Recover. Utiliser des cycles Refresh finis, attendre leur sortie, puis vérifier entre les cycles. Une boucle Watch n’est pas une promesse de cycle de 30 secondes.

Le RF complet de cette session existe déjà : le vérifier avec VerifyHoldout plutôt que le réentraîner. Voir RF_EVALUATION.md. Les délais de traitement peuvent rendre toute prévision à cinq minutes indisponible ; ne pas contourner ce contrôle.


## Rattrapage des acquisitions conservées

Après arrêt/flush du producteur et confirmation d'arrêt normal du driver :

```powershell
.\run_phase789.ps1 -Step Recover
.\streaming\scripts\run_phase6_pipeline.ps1 -AvailableNow
.\streaming\scripts\verify_phase6_pipeline.ps1
```

AvailableNow existe dans le pipeline Spark ; le lanceur Windows l'expose désormais. Il draine séquentiellement Kafka → Bronze, Bronze → Silver puis Silver → Gold avec les checkpoints existants. C'est du traitement différé de trades précédemment captés via WebSocket, pas un rejeu historique Vision ni une preuve de fraîcheur live. Le heartbeat porte `draining` puis `stopped`. Le watermark demeure à deux minutes : les dernières minutes retenues par ce watermark ne sont pas forcées à la clôture en avançant artificiellement l'horloge.

La commande d'arrêt accepte `-WaitSeconds 180` (borne configurable, aucun force-kill). Elle refuse le heartbeat d'un driver précédent et ne signale qu'un unique driver Phase 6 identifié dans le conteneur du projet. Si la borne expire, conserver l'erreur et diagnostiquer ; ne pas supprimer les checkpoints.

L'option expérimentale `-DisableSqlCodegen` est réversible et désactivée par défaut. L'essai daté n'a pas validé le rétablissement de la fraîcheur Gold ; ne pas la présenter comme optimisation résolue. La durée des micro-batchs dépasse parfois largement le trigger ; allonger silencieusement le délai métier de prévision ou antidater des prédictions est interdit.

Le parent interactif run_phase6_all.ps1 a été inspecté et ses composants ont été exécutés séparément. Il n'a pas été lancé de bout en bout comme une unique commande pendant cette session. Il propage désormais les erreurs du streaming et demande l'arrêt du driver avant la vérification finale.
