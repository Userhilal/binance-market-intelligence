# Démarrage Windows — référence de la livraison consolidée

Exécuter depuis le dossier extrait, avec Docker Desktop démarré, PowerShell et Python 3.11/3.12 de préférence. Il faut Internet pour Docker/Maven/pip et les API publiques Binance. Le traitement historique et le worker live utilisent des conteneurs Spark distincts mais partagent le volume lakehouse. Vérifier les ressources disponibles (la RAM allouée à Docker doit pouvoir faire tourner Spark streaming et le job batch, puis Grafana/Superset). Ne jamais exécuter `docker compose down -v` pour une reprise. Sauvegarder les données et modèles locaux avant de remplacer un projet existant. Cette livraison possède de nouveaux chemins RF v1 ; elle ne supprime pas les anciens volumes.

## Phase 0 : cadrage
Lire ROADMAP_CONSOLIDATED.md. Date réelle : 2025-12-01 à 2026-11-30 UTC, deux paires Spot. Cible principale `realized-p90`, pas le mouvement de 1 % du schéma initial.

## Phase 1 : environnement
```powershell
.\setup_project.ps1
.\.venv\Scripts\python.exe -m unittest discover -s tests -p 'test_*.py' -v
.\.venv\Scripts\python.exe -m unittest discover -s streaming/tests -v
```
L'installation crée `.env` uniquement s'il n'existe pas. Le ZIP contient les fichiers sources officiels. Ne pas partager les secrets locaux. L'installation des dépendances Spark dans le volume `runtime/python` est nécessaire aux conteneurs éphémères et au streaming. Version scikit-learn exacte 1.7.1.

## Phases 1–3 : historique, qualité, variables
```powershell
.\run_phase123.ps1
.\.venv\Scripts\python.exe tests/verify_history.py
```
La collecte réutilise les archives si elles sont valides. Les 24 paires ZIP/CSV sont contrôlées et les 1 051 200 minutes sont matérialisées en Bronze, Silver et `silver/market_features` avec 21 variables. Le script échoue si les contrôles échouent. Les données fournies contiennent l'ancien Delta `data/silver/returns_volatility` ; les tables Docker complètes sont reconstruites sur le volume `lakehouse_data`.

## Phases 4–5 : anomalies
```powershell
.\run_phase4_phase5.ps1
```
Cette commande **vérifie** les modèles originaux sur les données réelles ; elle ne les remplace pas. En cas d'échec sous la bonne version, arrêter et diagnostiquer la divergence. Après sauvegarde, le réentraînement volontaire est ` .\run_phase4_phase5.ps1 -Retrain `. Les 61 premières observations par paire n'ont pas le contexte de chauffe requis. Les 17 entrées modèles sont un sous-ensemble des 21 variables, avec transformation signée du Z-score 60 min. Pas de vérité terrain d'anomalies, donc pas de prétendue accuracy.

## Phase 6 : streaming
Lancer la phase intégrée complète depuis PowerShell :
```powershell
.\run_phase6_all.ps1 -StartingOffsets earliest
```
Cette commande vérifie l'environnement, les tests et la parité modèle/features, récupère des bougies officielles clôturées, réutilise ou démarre le producteur WebSocket, puis exécute Kafka → Bronze → Silver → Gold → ML → alertes. Pour arrêter : `Ctrl+C` dans la fenêtre du producteur, puis `Ctrl+C` dans la fenêtre Spark ; la vérification finale s'exécute ensuite automatiquement. Guide détaillé : `PHASE6_EXECUTION.md`.

Les trades live arrivent sur les topics live uniquement. Le traitement persiste Bronze, Silver, Gold V3 et les scores. La quarantaine conserve les messages invalides. Le backfill des bougies clôturées peut fournir du contexte de chauffe mais ne devient jamais un trade ou une alerte live. En cas de redémarrage, garder les checkpoints et les topics ; `earliest` n'a d'effet qu'à la création du checkpoint.

## Phase 7 : convergence
Lorsque les tables stream ont été initialisées :
```powershell
.\run_phase789.ps1 -Step Converge
```
La convergence complète conserve historique et direct, résout les clés minute/paires selon la provenance, et isole les désaccords avec les bougies officielles. Le job de refresh emploie une vue récente bornée séparée pour ne pas reconstruire un million de lignes à chaque cycle. Relancer explicitement `Converge` pour actualiser la table complète (hors `Watch`, qui détient le verrou).

## Phase 8 : prévision supervisée
Terminal C, avant `Watch` :
```powershell
.\run_phase789.ps1 -Step Train
.\run_phase789.ps1 -Step VerifyHoldout
```
Entraînement sur historique exclusivement, label p90 déterminé sur le train, validation chronologique, puis holdout indépendant. Ce nouveau modèle actif et ses prédictions sont sauvegardés avec UID. `RestoreModel` restaure à titre alternatif le modèle Spark archivé, en précisant que son rapport ancien ne contenait pas son UID ; il ne remplace pas un nouveau train + holdout vérifié. Ne pas exécuter les deux options sur le même chemin actif. Aucun retrain automatique ni remplacement silencieux.

## Phase 9 : monitoring et restitution
Démarrer Grafana :
```powershell
docker compose -f monitoring/grafana/compose.yml up -d
```
Superset, si les ressources Docker le permettent :
```powershell
.\setup_superset.ps1
```
Une fois Superset initialisé (http://127.0.0.1:8088), le compte admin et son mot de passe sont dans `monitoring/superset/.env`. Ajouter une base de données PostgreSQL en lecture seule avec la connexion `postgresql+psycopg2://market_reader:<MARKET_READER_PASSWORD>@market-db:5432/binance` (remplacer le mot de passe local). Créer le dataset `market.observations`, vérifier `event_utc` temporel et `value` numérique. Le script `market.py create --dataset ID` peut créer les graphiques via un jeton d'accès Superset local (voir monitoring/superset/README.md). La connexion et la création du dashboard sont une configuration initiale à vérifier dans l'interface réelle.

Dans un terminal C, une fois modèle actif, stream et dashboard prêts :
```powershell
.\run_phase789.ps1 -Step Watch -PublishSuperset
```
Omettre `-PublishSuperset` si seul Grafana est démarré. `Watch` rafraîchit le backfill officiel, la convergence récente, les prédictions et les résultats effectivement observés, puis écrit un instantané atomique, exporte le CSV et publie optionnellement en PostgreSQL. Une pause de 30 secondes est ajoutée après chaque cycle, **pas une promesse de cycle de 30 secondes**. Grafana : http://127.0.0.1:3000/d/binance-market et `/d/binance-health`. Le forecast n'est montré que si calculé et enregistré avant la fin de la cible. Aucun substitut artificiel. Le retard de publication réduit le temps restant de prévision ; une cible à cinq minutes ne signifie pas cinq minutes de lead time à partir de la réception du résultat.

## Gate final
Pendant que le producteur, Spark et Watch fonctionnent, depuis un autre terminal :
```powershell
.\verify_live.ps1 -CheckSuperset
```
Sans Superset, omettre le switch. Vérifier également le rapport `monitoring/holdout-verification.json` produit par VerifyHoldout, les courbes dans les deux interfaces et la cohérence de leurs horodatages. Le gate exige des bougies, scores, prédictions non expirées et issues effectivement observées pour les deux paires ; si elles manquent, il échoue. L'absence d'alertes est possible lorsque le marché ne franchit aucun seuil ; la publication d'une alerte réelle doit être vérifiée lorsqu'un tel cas survient, jamais forcée. Le test de lecture Kafka compare les alertes Delta aux messages encore retenus dans Kafka : la rétention de 24 h peut limiter un audit de longue durée. Les rapports historiques et le rejeu ne sont pas une acceptation live. Il reste à exécuter ces étapes sur la machine Windows avant de déclarer la livraison end-to-end validée.
