# Candidate de livraison RC1 — référence détaillée

> Pour démarrer, suivre [DEMARRAGE.md](DEMARRAGE.md), le guide unique. Ce document détaille chaque action.

État Git constaté le 20 décembre 2026 : PR #2 (`asmaa/release-v1`) publiée puis fusionnée dans `main` (commit de fusion `443e31d`), **avant** la validation de Hind, qui reste à faire. Des corrections locales postérieures ne sont pas encore publiées. Ce guide est la **procédure de référence** ; les autres guides du dépôt sont historiques. Pas d’étiquette finale avant l’acceptation de Hind. Voir [limites](LIMITS.md), [checklist](HIND_CHECKLIST.md), [preuves du live corrigé](../docs/validation_windows/20261220T190000Z/REPORT.md) et [usage continu](LOCAL_USAGE.md).

## Prérequis

Windows avec PowerShell 5.1 ou ultérieur, Git, Python **3.12** via `py -3.12`, Docker Desktop Linux x86_64 avec Compose. Profil disponible pour les essais : PC 24 Go, Docker **7,76 Gio et 3 CPU** (le conteneur Spark peut utiliser les 3 CPU). Ce profil est une configuration d’essai, pas une garantie de latence. Prévoir 20 Go de disque libres et conserver de la mémoire pour Windows. Aucun entraînement n’est nécessaire. Ne pas lancer d’entraînement pendant le streaming et les dashboards.

Versions : Spark/PySpark **4.0.0**, Delta **4.0.0**, Kafka Spark Scala **2.13 / 4.0.0**, Kafka **4.0.0**. Images figées par digest dans `compose.release.yml`, dépendances Python exactes dans `delivery/locks/`. Python du driver/workers : 3.13.5 fourni par l’image ; Python Windows : 3.12. Aucun recours implicite au Python 3.14.

Internet : GitHub (clone), registres Docker Hub et quay.io (images), PyPI et files.pythonhosted.org (paquets), Maven Central et repos.spark-packages.org (JAR Spark), `wss://stream.binance.com:443` (trades), `https://data-api.binance.vision/api/v3` (bougies REST clôturées). Pas de compte Binance ni de clé API. Le package évite un nouveau téléchargement annuel sur Binance Vision. Respecter les restrictions réseau, ne pas désactiver TLS.

## Clone et intégrité

Cloner la branche et le commit annoncés au moment du transfert (voir la checklist), puis se placer dans le clone. Le package **réel** est versionné dans `delivery/artifacts/bmi-rc1-data-models.zip` (68 351 541 octets) :

```powershell
Get-FileHash .\delivery\artifacts\bmi-rc1-data-models.zip -Algorithm SHA256
```

SHA-256 attendu : `e6b2673efdbecfc92174cc70990f0b21ab86b47eecad49cbc2ac79787cd4653f`.

Le manifeste `delivery/package-manifest.json` donne également le SHA de chaque fichier. L’installation vérifie le ZIP, ses membres, les archives officielles et les bundles avant tout chargement Joblib. Ne pas utiliser un package provenant d’une source non approuvée.

**Depuis la version à 21 variables, seules les 24 archives du package sont utilisées.** Les modèles viennent du dépôt (`models/`), vérifiés par `models/manifest.json` ; Install recalcule le jeu de test avec le RF `return-1pct-v2` et le compare au rapport d’entraînement. Les modèles du package (17 et 10 variables) restent conservés, non chargés.

Contenu : 24 archives mensuelles BTCUSDT/ETHUSDT décembre 2025–novembre 2026 et CHECKSUM officiels, deux bundles d’anomalies, RF complet `return-1pct-v1`, holdout Delta complet et rapport associé. Aucun trade live, checkpoint, snapshot de dashboard ou secret n’est importé.

## Installation, lancement et démonstration

Une seule entrée, depuis la racine du clone :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Install
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Start
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Demo -Seconds 600
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Verify
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Stop
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Resume -Seconds 600
```

Package livré et reconstruction : le ZIP contient les données historiques et les modèles livrés ; il est vérifié par son SHA-256 et n’est jamais régénéré. Install **reconstruit localement** les tables Delta à partir de ce ZIP ; la collecte live, Consolidate et la récupération REST n’ajoutent que des minutes récentes, avec leur provenance. Aucune de ces étapes ne réentraîne un modèle.

Install crée `.venv` en Python 3.12, installe les versions verrouillées, génère `.delivery/.env` avec des secrets aléatoires, vérifie le package, reconstruit les couches historiques et vérifie le RF par `PipelineModel.load` et rejeu du holdout complet. Cela prend plusieurs minutes ; consulter `.delivery/evidence/` pour les commandes, sorties et codes. Aucun réentraînement. Install arrête ensuite ses services.

Start initialise PostgreSQL/Superset persistants et démarre les sept services isolés. Grafana : **http://127.0.0.1:19095/** ; Superset : **http://127.0.0.1:19096/**. Superset : utilisateur `admin`, mot de passe local `SUPERSET_ADMIN_PASSWORD` dans `.delivery/.env`, à lire localement sans le transmettre. La connexion métier utilise `market_reader` en lecture seule ; Superset lit PostgreSQL alimenté par publication, pas directement Delta.

Ports liés à 127.0.0.1 : Kafka 19092, notebook 19093, Spark UI 19094 (port configuré, accès Windows non validé dans cette session), Grafana 19095, Superset 19096. Si conflit, choisir **à la première installation seulement** `-ProjectName bmi-rc1-hind -PortBase 21090`, donnant les ports 21092…21096. Les actions suivantes réutilisent automatiquement ce choix.

Demo observe les vrais trades des deux paires pendant la durée bornée, conserve Kafka et les checkpoints, arrête normalement le driver puis draine les événements reçus et vérifie les tables. REST sert de contexte/réparation avec provenance distincte. Aucun seuil n’est modifié pour provoquer une alerte. La durée concerne la collecte WebSocket ; démarrage, drain, comparaison officielle et restitution prennent du temps supplémentaire. Dix minutes ne garantissent ni alerte ni acceptation complète des prévisions. Les dashboards sont vides avant la première publication réelle.

Codes : **0** action réussie ; **1** blocage d’exécution à diagnostiquer ; **2** démonstration traitée mais **gate live non satisfait**. Verify contrôle le package et les données persistées, puis juge la **session la plus récente**, Demo ou Live : il affiche son mode, sa date, son dossier de preuves et son résultat, et l’écrit dans `.delivery/evidence/verify-latest.json`. Une ancienne réussite n’est jamais réutilisée ; sans aucune session enregistrée, le code est 2. Verify ne prouve pas qu’un live tourne : il ne peut pas s’exécuter pendant Live. Ne pas présenter le code 2 comme une conformité complète. Le gate est évalué avec les trois requêtes actives ; une vérification après arrêt ne prouve pas la fraîcheur live.

### Collecte continue (usage principal)

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Live
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action StopLive
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Consolidate
```

Live collecte sans limite de durée avec une seule application Spark ; garder la fenêtre ouverte. Les premières bougies et prévisions apparaissent après 5 à 10 minutes. Pendant Live, le contrôle d’acceptation s’exécute après chaque publication (`gate-N.json`) **et** toutes les 60 s même sans nouvelle publication (`check-N.json`) : un arrêt des publications devient visible. Un échec ne stoppe jamais la collecte. `checks-summary.json` compte réussites et échecs avec leurs causes, en distinguant le démarrage (avant la première réussite) du régime établi. StopLive, depuis une autre fenêtre, s’arrête en moins d’une minute ; il reprend aussi une session dont la fenêtre a été fermée brutalement (état « INTERROMPUE »). Consolidate lance la convergence canonique différée, jamais pendant Live.
Superset : tableau de bord **Binance Market Intelligence — Surveillance du marché**. Après un lancement, **fermer** les anciens onglets Superset puis rouvrir le lien : un onglet ouvert avant la configuration garde l’ancienne mise en page et peut réenregistrer les anciennes couleurs. La synthèse en haut est recalculée à chaque actualisation (colonne « Vérifié à »). La série « encore valide » ne montre que les prévisions dont l’échéance n’est pas passée à cet instant ; « historique émis » les conserve toutes. Présentation détaillée et retour arrière : [SUPERSET.md](../docs/presentation/SUPERSET.md). Toute la configuration des dashboards vient de `monitoring/superset/bootstrap_market.py`, `status.sql` et `monitoring/grafana/dashboards/*.json`.

Stop n’arrête que le projet RC1. Aucun volume n’est supprimé. Resume redémarre le même projet et rejoue une observation en conservant les checkpoints. Ne pas employer les anciens lanceurs en parallèle : ils ciblent d’autres projets Compose. Ne pas supprimer `.delivery/.env` tant que les volumes existent : il contient les accès persistants. En cas d’échec, préserver les preuves et données puis relever le premier message `RELEASE_BLOCKED`. Ne pas relancer une reconstruction sur des tables partielles sans diagnostic.

## Reproduction sur clone propre

Le contrôleur n’utilise que le clone, son package et ses volumes nommés `<projet>_*`. Le rapport d’environnement et la configuration expurgée sont dans `.delivery/evidence/`. Pour une validation séparée, utiliser un autre clone et un nouveau nom `bmi-rc1-validation-...`, avec une autre base de ports. Ne pas réutiliser un namespace existant sans son état local. Les anciens projets et leurs volumes restent intacts.

Conserver pour Hind : commit `git rev-parse HEAD`, résultats Install/Start/Demo/Verify/Stop/Resume, fichiers `demo-latest.json`, `live-latest.json` et `verify-latest.json`, erreurs, nombres par paire et provenance, durée observée, état du gate et captures prises réellement. Relire les journaux avant partage : ne pas transmettre `.env`, mots de passe, cookies ou journaux d’authentification.

## Résultats de la candidate

Preuves historiques et récentes : les rapports datés de `docs/validation_windows/` sont conservés tels quels, échecs compris ; le plus récent fait foi, les précédents montrent l’historique.

Sur le PC d’Asmaa (20 décembre 2026, Live corrigé) : gate live réussi 50 fois sur 57 entre 19:28 et 20:27 UTC (83 sur 92 depuis le lancement jusqu’à 21:03), sans échec après la première réussite ; bougies publiées environ 3 minutes après leur clôture ; toutes les prévisions enregistrées avant leur échéance. Détails : [rapport](../docs/validation_windows/20261220T190000Z/REPORT.md). Limite constatée ensuite : ce gate n’était exécuté qu’au moment des publications. Recalculée entre deux publications sur la même session (19:38–21:56 UTC), la dernière bougie a dépassé 5 minutes pendant 1 494 s sur 8 273 (environ 18 %). D’où le contrôle périodique décrit plus haut. Live suivant, avec ce contrôle (23:01–23:40) : 31 contrôles après publication sur 31 réussis, mais seulement 15 contrôles périodiques sur 38 ; bougie publiée environ 260 s après sa clôture ; aucune accumulation Spark après correction. Les tableaux de bord affichent donc souvent EN RETARD ([rapport du 20 décembre](../docs/validation_windows/20261220T225307Z/REPORT.md)). Après correction du ledger et passage du driver à 3 cœurs (21 décembre, 01:12–01:47), il n'y a toujours pas de prévision valide pendant 42 % du temps : le watermark de 2 min et le CPU disponible sont les limites démontrées ([rapport le plus récent](../docs/validation_windows/20261221T005538Z/REPORT.md)). Ce résultat n’est pas encore reproduit sur une autre machine. Le [bilan du clone propre](../docs/validation_windows/20261219T235903Z/VALIDATION_REPORT.md), antérieur aux corrections, échouait sur le gate.

La reprise locale de cette session a été testée pendant 180 s, avec conservation des trois identités de requêtes, nouveaux run_id et audit sans doublon. Le scénario Hind garde 600 s. La rétention Kafka configurée est de 24 h, avec 1 Gio par partition ; une reprise après expiration de cette rétention n’est pas validée ici. Aucun checkpoint ne doit être effacé pour masquer une perte d’offset.
