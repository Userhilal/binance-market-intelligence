> Validation réellement exécutée sur Windows : [rapport et reprise](../validation_windows/20261219T201814Z/VALIDATION_REPORT.md). Avec 7,76 Gio/3 CPU, exécuter entraînement et gros batch séparément du streaming et des dashboards.

> **Guide historique.** Il décrit les anciens lanceurs, étape par étape. Pour installer et lancer la version actuelle, suivre [DEMARRAGE.md](../../delivery/DEMARRAGE.md).

# Démarrage Windows — référence de la livraison consolidée

Exécuter depuis la racine du dépôt, avec Docker Desktop Linux démarré, PowerShell et Python 3.12 pour cette machine. Un venv existant 3.11/3.12 est vérifié ; ne pas utiliser implicitement le Python 3.14 par défaut. Il faut Internet pour Docker/Maven/pip et les API publiques Binance. Le traitement historique et le worker live utilisent des conteneurs Spark distincts mais partagent le volume lakehouse. Vérifier les ressources disponibles ; avec 7,76 Gio/3 CPU, terminer les gros batchs, l’entraînement et le contrôle holdout avant de démarrer le streaming et les dashboards. Ne jamais exécuter `docker compose down -v` pour une reprise. Sauvegarder les données et modèles locaux avant de remplacer un projet existant. Cette livraison possède de nouveaux chemins RF v1 ; elle ne supprime pas les anciens volumes.

## Phase 0 : cadrage
Lire ROADMAP_CONSOLIDATED.md. Date réelle : 2025-12-01 à 2026-11-30 UTC, deux paires Spot. Décision confirmée par Asmaa le 19 décembre 2026 : cible `return-1pct` (mouvement absolu >= 1 % à cinq minutes). `realized-p90` est conservée séparément avec `-Target realized-p90`. Voir la validation Windows courante.

## Phase 1 : environnement
```powershell
.\setup_project.ps1
.\.venv\Scripts\python.exe -m unittest discover -s tests -p 'test_*.py' -v
.\.venv\Scripts\python.exe -m unittest discover -s streaming/tests -v
```
L'installation crée `.env` uniquement s'il n'existe pas. Le clone Git ne contient pas les archives officielles ; `run_phase123.ps1` les télécharge et les vérifie. Ne pas partager les secrets locaux. L'installation des dépendances Spark dans le volume `runtime/python-locked` est nécessaire aux conteneurs éphémères et au streaming. Version scikit-learn exacte 1.7.1.

## Phases 1–3 : historique, qualité, variables

Sur cette machine, les archives et tables existent déjà. Ne relancer le batch ci-dessous qu’après inventaire des destinations et choix de rapports/chemins préservant les références ; voir le guide daté.
```powershell
.\run_phase123.ps1
.\.venv\Scripts\python.exe tests/verify_history.py
```
La collecte réutilise les archives si elles sont valides. Les 24 paires ZIP/CSV sont contrôlées et les 1 051 200 minutes sont matérialisées en Bronze, Silver et `silver/market_features` avec 21 variables. Le script échoue si les contrôles échouent. Le clone ne contient pas les anciens Parquet ; les tables Docker complètes sont construites sur le volume `lakehouse_data`. Inventorier les tables existantes avant de relancer le batch.

## Phases 4–5 : anomalies
```powershell
.\run_phase4_phase5.ps1
```
Cette commande **vérifie** les modèles originaux sur les données réelles ; elle ne les remplace pas. Sur la validation courante, le contrôle mensuel des bundles échoue réellement sur 7 groupes sur 8 ; voir bundle-overlap-current.json dans le dossier daté. Ne pas réentraîner ou changer les seuils pour masquer cet écart. En cas d'échec sous la bonne version, arrêter et diagnostiquer la divergence. Après sauvegarde, le réentraînement volontaire est ` .\run_phase4_phase5.ps1 -Retrain `. Les 61 premières observations par paire n'ont pas le contexte de chauffe requis. Les 17 entrées modèles sont un sous-ensemble des 21 variables, avec transformation signée du Z-score 60 min. Pas de vérité terrain d'anomalies, donc pas de prétendue accuracy.

## Phase 8 : prévision supervisée
Étape batch à terminer **avant la Phase 6 et les dashboards**, malgré sa numérotation métier. Le modèle return-1pct complet existe sur cette machine : préférer VerifyHoldout à un nouvel entraînement. Train refuse d’écraser ses sorties ; ne l’utiliser que sur des destinations nouvelles contrôlées.
```powershell
# Nouvelle installation uniquement, après validation des données et ressources :
# .\run_phase789.ps1 -Step Train -Target return-1pct
.\run_phase789.ps1 -Step VerifyHoldout -Target return-1pct
```
Entraînement sur historique exclusivement, cible return-1pct fixe à 1 %, sans modifier le seuil métier, validation chronologique, puis holdout indépendant. Ce nouveau modèle actif et ses prédictions sont sauvegardés avec UID. `RestoreModel -Target realized-p90` vérifie les arbres et charge réellement le modèle avant publication. L’archive Git actuelle est incomplète : la restauration échoue explicitement et ne publie aucun modèle actif. Ne pas exécuter les deux options sur le même chemin actif. Aucun retrain automatique ni remplacement silencieux.

## Phase 6 : streaming
Lancer la phase intégrée complète depuis PowerShell :
```powershell
.\run_phase6_all.ps1 -StartingOffsets earliest
```
Cette commande vérifie l'environnement, les tests et la parité modèle/features, récupère des bougies officielles clôturées, réutilise ou démarre le producteur WebSocket, puis exécute Kafka → Bronze → Silver → Gold → ML → alertes. Pour arrêter : `Ctrl+C` dans la fenêtre du producteur et attendre son flush, puis exécuter `.\streaming\scripts\stop_phase6_pipeline.ps1` depuis un autre terminal. Le Ctrl+C du client Docker seul ne prouve pas l’arrêt du driver Linux. La vérification finale s’exécute ensuite automatiquement. Le parent interactif n’a pas été lancé d’un seul tenant pendant cette session : ses composants ont été exécutés séparément, selon le guide daté. Guide détaillé : `PHASE6_EXECUTION.md`.

Les trades live arrivent sur les topics live uniquement. Le traitement persiste Bronze, Silver, Gold V3 et les scores. La quarantaine conserve les messages invalides. Le backfill des bougies clôturées peut fournir du contexte de chauffe mais ne devient jamais un trade ou une alerte live. En cas de redémarrage, garder les checkpoints et les topics ; `earliest` n'a d'effet qu'à la création du checkpoint.

## Phase 7 : convergence
Lorsque les tables stream ont été initialisées :
```powershell
.\run_phase789.ps1 -Step Converge
```
La convergence complète conserve historique et direct, résout les clés minute/paires selon la provenance, et isole les désaccords avec les bougies officielles. Le job de refresh emploie une vue récente bornée séparée pour ne pas reconstruire un million de lignes à chaque cycle. Relancer explicitement `Converge` pour actualiser la table complète (hors `Watch`, qui détient le verrou).

## Phase 9 : monitoring et restitution
Démarrer Grafana :
```powershell
docker compose -f monitoring/grafana/compose.yml up -d
```
Superset, si les ressources Docker le permettent :
```powershell
.\setup_superset.ps1
```
Une fois Superset initialisé (http://127.0.0.1:8088), ses secrets restent dans `monitoring/superset/.env` et ne doivent pas être affichés ou partagés. Le bootstrap local réutilise ses objets : base PostgreSQL avec market_reader, dataset market.observations, huit graphiques et dashboard distinct. Il ne publie aucune donnée de remplacement.

```powershell
.\.venv\Scripts\python.exe monitoring/superset/bootstrap_market.py --report monitoring/superset/output/bootstrap-local.json
```

La persistance, les droits SELECT seuls, la publication SQL et le rendu réel ont été vérifiés dans la session datée. Superset lit PostgreSQL, pas directement Delta.

Dans un terminal C, une fois modèle actif, stream et dashboard prêts :
```powershell
.\run_phase789.ps1 -Step Refresh -Target return-1pct -PublishSuperset
```
Omettre `-PublishSuperset` si seul Grafana est démarré. Chaque Refresh rafraîchit le backfill officiel, la convergence récente, les prédictions et les résultats effectivement observés, puis écrit un instantané atomique, exporte le CSV et publie optionnellement en PostgreSQL. Pour une boucle sans autre writer, `-Step Watch` est disponible : il détient le verrou pendant toute la boucle. Ne pas lancer Recover, Refresh ou verify_live en parallèle de Watch. Utiliser des cycles Refresh finis et vérifier entre les cycles. La pause Watch de 30 secondes s’ajoute à la durée réelle du cycle, sans garantie de fraîcheur. Grafana : http://127.0.0.1:3000/d/binance-market et `/d/binance-health`. Le forecast n'est montré que si calculé et enregistré avant la fin de la cible. Aucun substitut artificiel. Le retard de publication réduit le temps restant de prévision ; une cible à cinq minutes ne signifie pas cinq minutes de lead time à partir de la réception du résultat.

## Gate final
Pendant que le producteur et Spark fonctionnent, **entre deux cycles Refresh terminés**, sans Watch actif et sans verrou Phase 789 détenu :
```powershell
.\verify_live.ps1 -CheckSuperset
```
Sans Superset, omettre le switch. Vérifier également le rapport `monitoring/holdout-verification-return-1pct-v1.json` produit par VerifyHoldout, les courbes dans les deux interfaces et la cohérence de leurs horodatages. Le gate exige des bougies, scores, prédictions non expirées et issues effectivement observées pour les deux paires ; si elles manquent, il échoue. L'absence d'alertes est possible lorsque le marché ne franchit aucun seuil ; la publication d'une alerte réelle doit être vérifiée lorsqu'un tel cas survient, jamais forcée. Le test de lecture Kafka compare les alertes Delta aux messages encore retenus dans Kafka : la rétention de 24 h peut limiter un audit de longue durée. Les rapports historiques et le rejeu ne sont pas une acceptation live. La session datée a réellement validé les couches persistées après rattrapage et leur parité REST/Kafka. Le gate live de fraîcheur/forecast reste en échec : ne pas annoncer une acceptation live complète. Consulter LIVE_VALIDATION.md pour les chiffres, l’arrêt/reprise et les limitations.
