# Binance Market Intelligence — rapport technique

Version livrée : branche `main` du dépôt GitHub (fusion de `asmaa/release-v1`). Le code est celui du commit `429a623`, validé depuis un clone neuf (§ 9.3) ; les commits suivants ne modifient que la documentation. Heures en UTC. Tous les chiffres renvoient à une preuve du dépôt. Les figures sont générées par `docs/rapport_figures/make_figures.py` à partir de ces preuves. Les résultats archivés (antérieurs à la version finale) sont signalés comme tels.

## Sommaire

1. [Objectif fonctionnel, périmètre et version livrée](#1-objectif-fonctionnel-périmètre-et-version-livrée)
2. [Architecture implémentée et flux](#2-architecture-implémentée-et-flux)
3. [Environnement, services Docker et configuration reproductible](#3-environnement-services-docker-et-configuration-reproductible)
4. [Données : sources, périodes, volumes, schémas et contrôles](#4-données--sources-périodes-volumes-schémas-et-contrôles)
5. [Bronze, Silver et Gold](#5-bronze-silver-et-gold)
6. [Détection d'anomalies](#6-détection-danomalies)
7. [Random Forest Spark MLlib](#7-random-forest-spark-mllib)
8. [Publication, Superset et Grafana](#8-publication-superset-et-grafana)
9. [Tests, validation d'installation et mesures du live](#9-tests-validation-dinstallation-et-mesures-du-live)
10. [Problèmes corrigés, défauts restants et bilan](#10-problèmes-corrigés-défauts-restants-et-bilan)
11. [Procédure courte de reproduction](#11-procédure-courte-de-reproduction)

---

## 1. Objectif fonctionnel, périmètre et version livrée

Le système suit en continu deux paires Binance Spot, **BTCUSDT** et **ETHUSDT**, à partir des trades publics. Il produit :

- des bougies d'une minute ;
- des scores et des alertes d'anomalie ;
- une estimation du risque d'un mouvement absolu de **1 % ou plus dans les cinq minutes** (cible `return-1pct`) ;
- des tableaux de bord Superset et Grafana.

Aucun ordre de trading n'est émis, et aucune clé API n'est nécessaire.

Périmètre livré :

- **Historique** : 1er décembre 2025 – 30 novembre 2026, bougies 1 minute officielles, dans un package versionné (`delivery/artifacts/bmi-rc1-data-models.zip`, SHA-256 `e6b2673e…4653f`, `delivery/artifacts/SHA256SUMS`).
- **Modèles livrés, non réentraînés** :
  - deux bundles d'anomalies, un par paire (`models/anomaly_detection/*.joblib`) ;
  - un pipeline Spark MLlib `PipelineModel_07478c8b4a6e` (`delivery/package-manifest.json`).
- **Live** : un contrôleur Windows (`delivery/manage.py`, lancé par `delivery.ps1`) pilote le producteur WebSocket, une seule application Spark, la publication PostgreSQL et les contrôles d'acceptation.

Hors périmètre : la disponibilité en production, l'exactly-once de bout en bout (les alertes Kafka sont « au moins une fois ») et toute performance garantie sur une autre machine (non vérifiée, § 10).

## 2. Architecture implémentée et flux

```
Binance WebSocket (trades publics)          Binance REST (bougies clôturées)
          │                                            │
  producteur hôte (Python 3.12)              recover_minutes.py (60 s, borné à 90 s)
          │                                            │
  Kafka topic binance.trades.realtime.v1      data/raw/recovery.jsonl (contexte)
          │                                            │
  ┌───────┴──────── Spark 4.0 Structured Streaming, une seule application, local[3] ─────────┐
  │ Bronze (Delta, brut + validité) → Silver (Delta, trades uniques) → Gold (foreachBatch) :  │
  │   bougies 1 min clôturées (watermark 2 min) → contrôle de continuité → contexte REST       │
  │   → prévision RF (ledger Delta) → features + IF / K-Means / règle → scores, alertes       │
  │   → alertes Kafka binance.anomalies.realtime.v1 → instantané monitoring/snapshot.json     │
  └───────────────────────────────────────────────────────────────────────────────────────────┘
          │                                                     │
  contrôleur : export CSV → PostgreSQL market.observations    binance-exporter → Prometheus
          │  (TRUNCATE + \copy, transaction)                    │
       Superset 4.1 (vue market.live_status calculée à now())  Grafana
```

![Figure 1 — Architecture implémentée (schéma tiré de la section 2 et du code ; pas une mesure).](rapport_figures/fig1-architecture.png)

Trois choix structurent l'implémentation :

- **Une seule application Spark en live.** Bronze, Silver et Gold sont trois requêtes d'un même driver (`streaming/spark/03_run_phase6_pipeline.py`). La prévision et l'instantané sont calculés dans le lot Gold (`--forecast-inline`, `--inline-snapshot`). La convergence canonique est différée à l'action `Consolidate`, jamais exécutée pendant le live.
- **Le contexte REST est séparé du live.** Les minutes manquantes du contexte sont lues dans `recovery.jsonl` avec `data_origin = exchange_backfill`. Elles ne sont jamais enregistrées comme bougies issues de trades, ni émises comme alertes live.
- **Les tableaux de bord lisent PostgreSQL, pas Delta.** Le contrôleur remplace atomiquement `market.observations` à chaque nouvel instantané (`monitoring/superset/publish.sql`). La vue `market.live_status` calcule les âges au moment de l'affichage (`monitoring/superset/status.sql`).

## 3. Environnement, services Docker et configuration reproductible

| Service | Image (figée par digest, `compose.release.yml`) | Rôle |
|---|---|---|
| kafka | apache/kafka 4.0.0 | topics de trades et d'alertes, 2 partitions, rétention 24 h |
| spark | quay.io/jupyter/pyspark-notebook (Spark/PySpark 4.0.0, Delta 4.0.0) | driver de streaming et jobs batch ; 3 CPU, 4 Gio |
| market-db | postgres | données publiées pour Superset |
| superset | Superset 4.1.2 | tableau de bord « Surveillance du marché » et historique |
| binance-exporter | python | métriques Prometheus à partir de l'instantané |
| prometheus, grafana | — | tableaux de bord « Binance · Marché en direct » et « Binance · État des données » |

Configuration reproductible :

- **Projet Compose isolé** par un nom (`bmi-rc1-…`) et une base de ports. Les ports sont liés à 127.0.0.1 (base + 2 à + 6 : Kafka, notebook, interface Spark, Grafana, Superset).
- **Création à l'installation** de `.delivery/.env` avec des secrets aléatoires, de `state.json` et de `producer.env`. Ces fichiers ne sont pas versionnés.
- **Refus explicites à l'installation** : port occupé, Docker non Linux ou doté de moins de 3 CPU / 7,5 Gio, volumes existants sans état local, espace de noms non conforme (`configure()`). Le lanceur refuse un Python autre que 3.12 et toute action lancée avant Install (`delivery.ps1`).
- **Dépendances verrouillées** : `delivery/locks/` pour l'hôte et un runtime Python verrouillé dans le volume Spark.
- **Spark** (`scripts/spark_batch.sh`) : `local[3]` pour le driver de streaming et `local[2]` pour les jobs batch ; mémoire du driver 1 536 Mo ; `spark.sql.shuffle.partitions = 4`.

## 4. Données : sources, périodes, volumes, schémas et contrôles

| Source | Période | Volume vérifié | Preuve |
|---|---|---|---|
| Bougies 1 min officielles Binance (archives mensuelles avec CHECKSUM) | 2025-12-01 → 2026-11-30 | 525 600 lignes par paire, attendu 525 600, statut PASS | `docs/audit_historical_2025-12_2026-11.json`, `delivery/package-manifest.json` |
| Trades WebSocket live | sessions des 20–21 déc. 2026 | 1 486 492 trades sur 8 h (17:56–01:48) | sortie de `diagnostics/measure_event_lateness.py` (§ 5.3) |
| Bougies REST clôturées (contexte) | 1 200 dernières minutes, rafraîchies chaque minute | — | `ingestion/batch/recover_minutes.py` |

Contrôles :

- **Package** : il est vérifié fichier par fichier, taille et SHA-256 (`delivery/assets.py`, manifeste), puis les couches historiques sont reconstruites. Les modèles d'anomalie suivis par Git doivent être identiques à ceux du package, sinon l'installation s'arrête.
- **Trades** : le producteur valide le schéma ; Silver exige un prix, une quantité et une quantité cotée strictement positifs, en `DECIMAL(38,18)`, ainsi qu'un `trade_id` et un horodatage présents. Les lignes invalides partent dans une table de quarantaine.
- **Bougies** : la continuité des `trade_id` est contrôlée dans chaque minute et entre minutes voisines. Une minute douteuse est mise en quarantaine, jamais complétée.

## 5. Bronze, Silver et Gold

### 5.1 Transformations

- **Bronze** : les messages Kafka sont stockés bruts, avec topic, partition, offset, horodatage Kafka et indicateur de validité.
- **Silver** (`_process_silver_batch`) :
  - typage décimal et côté preneur ;
  - déduplication par `(symbol, trade_id)` : `row_number` dans le lot, puis anti-jointure avec les clés déjà présentes, bornée à la plage de `trade_id` du lot pour que Delta ignore les anciens fichiers ;
  - table en **ajout seul**, parce que Gold la lit comme source de streaming Delta ;
  - écriture d'un seul fichier par lot.
- **Gold** (`_process_gold_batch`) :
  - le lot est figé par `localCheckpoint`, puis les bougies 1 minute clôturées sont agrégées (OHLC, volumes, nombre de trades, part acheteuse, VWAP) ;
  - viennent ensuite le contrôle de couverture, l'écriture Delta unique par `(symbol, open_time)`, le contexte REST, la prévision RF, les 17 features d'anomalie, les scores et les alertes ;
  - l'instantané est produit en dernier ; l'évaluation des prévisions échues s'exécute après lui.

### 5.2 Événements tardifs

Les bougies sont fenêtrées sur l'heure du trade, avec un **watermark de 2 minutes** (`--watermark-delay`, valeur par défaut, non modifiée). Une minute n'est émise qu'une fois le watermark dépassé.

Mesure du 21 décembre : sur 1 486 492 trades, aucun n'est arrivé plus de 35 ms après le maximum déjà vu. Le p99,9 de ce retard est de 0 s (`diagnostics/measure_event_lateness.py`).

### 5.3 Checkpoints et reprise

- Chaque requête a son propre checkpoint (`lakehouse/checkpoints/binance_{trades,silver,gold}_realtime_v3`).
- **StopLive** demande au producteur de vider sa file, publie une dernière fois, puis arrête le driver par signal. L'arrêt est confirmé par le heartbeat.
- **À la reprise**, les trois requêtes conservent leur `query_id` et obtiennent de nouveaux `run_id` : mesure du 20 décembre, `20261220T225307Z/started-health.json`.
- **Après un arrêt brutal du contrôleur**, `reconcile()` termine proprement ce qui reste et marque la session `interrupted`.
- **Les `localCheckpoint` de lot sont libérés explicitement** par le RDD du plan (`release_checkpoint`). En effet, `DataFrame.unpersist()` ne les libère pas sous Spark 4.0 : micro-test, § 10.

## 6. Détection d'anomalies

- **Features** : 17 features calculées sur la bougie et ses fenêtres de 5, 15 et 60 minutes (`streaming/common/phase6_contract.py`) :
  - rendement logarithmique et sa valeur absolue ;
  - variations de volume et de nombre de trades ;
  - part acheteuse ;
  - heure encodée en sinus et cosinus ;
  - volatilités sur 5, 15 et 60 minutes ;
  - z-scores de rendement (60 min), de volume (5, 15, 60 min) et de nombre de trades (5, 15, 60 min).

  Neuf de ces features passent par `sign(x)·log1p(|x|)`, dans l'ordre exact de l'entraînement. Le scoring exige 62 bougies consécutives valides.
- **Détecteurs** (scikit-learn, bundles `joblib` livrés), avec des seuils au quantile 0,995 du jeu de calibration (`docs/anomaly_detection/model_thresholds.json`) :
  - Isolation Forest : seuil 0,6312 pour BTC, 0,6261 pour ETH ;
  - MiniBatch K-Means : distance 2,9302 pour BTC, 2,9034 pour ETH ;
  - règle : |z| ≥ 4 (`config/anomaly_detection.json`).
- **Alerte** : c'est l'union explicable des trois détecteurs (`combine_alerts`), avec les sources nommées. Ce n'est pas une probabilité.
- **Exemple tracé**, alerte ETH du 20/12 à 19:51 (`docs/validation_windows/20261220T190000Z/LIVE_1928_2027.md`) :
  - source RULE, `rule_score` = 2 ;
  - z de volume 8,49 sur 15 min et 4,05 sur 60 min ; z de trades 8,40 et 4,02 ; z du prix sur 60 min 1,93 en valeur absolue ;
  - Isolation Forest 0,575, sous son seuil ; K-Means 1,380, sous le sien ;
  - message Kafka : partition 0, offset 16, scoré à 19:55:08.
- **Limite** : il n'existe pas de labels fiables, donc ni accuracy ni F1 d'anomalie. La politique de seuils révisée (`final_detection_policy.json`) est restée à l'état de proposition et n'est pas appliquée.

## 7. Random Forest Spark MLlib

- **Cible exacte** : `abs(close[t+5 min] / close[t] − 1) ≥ 0,01`, par paire. Les six bougies t…t+5 doivent être consécutives et clôturées. La décision a lieu à la clôture de t, et l'échéance cinq minutes plus tard.
- **Features** (10, `machine_learning/forecast/volatility.py`) :
  - `log_return`, `abs_return` ;
  - `past_rv_5m`, `past_rv_15m`, `past_rv_60m` ;
  - `volume_change`, `trade_count_change`, `taker_buy_ratio` ;
  - `hour_sin`, `hour_cos`.
- **Découpage chronologique** :
  - entraînement jusqu'au 14 août 2026 à 12:00 ;
  - validation jusqu'au 7 octobre 2026 à 06:00 ;
  - test ensuite ;
  - les échéances de label ne franchissent pas ces bornes.
- **Effectifs** :

| Jeu | BTC (lignes / positifs) | ETH (lignes / positifs) |
|---|---|---|
| Entraînement | 369 295 / 354 | 369 295 / 1 218 |
| Validation | 77 395 / 54 | 77 395 / 136 |
| Test | 78 835 / 92 | 78 835 / 295 |

- **Protocole** :
  - `VectorAssembler` puis `RandomForestClassifier`, 40 arbres, profondeur 7, seed 42 ;
  - fit sur un échantillon déterministe de 148 012 lignes, dont 292 positives ;
  - seuil de probabilité choisi sur la validation ; le seuil métier de 1 % est fixé et non appris.
- **Baseline** : la volatilité récente, avec des niveaux calculés sur l'entraînement.

Résultats archivés du 19 décembre (test de 157 670 observations dont 387 positives ; `docs/validation_windows/20261219T201814Z/RF_EVALUATION.md`) :

| Mesure | RF | Baseline |
|---|---|---|
| Précision | 0,05128 | 0,01481 |
| Rappel | 0,20672 | 0,58656 |
| F1 | 0,08218 | 0,02888 |
| Aire sous la courbe PR (Spark `areaUnderPR`) | **0,02690** | **0,03361** |
| ROC-AUC | 0,87194 | 0,84639 |

![Figure 2 — RF et baseline sur le test archivé du 19/12 (source : docs/validation_windows/20261219T201814Z/RF_EVALUATION.md). Résultat archivé, antérieur à la version finale.](rapport_figures/fig6-rf-baseline.png)

**Le RF n'est pas supérieur au baseline pour le classement** : son aire sous la courbe PR est plus faible. Seul son F1 au seuil retenu est meilleur.

Sur une période indépendante (1er–19 décembre 2026, 601 positifs), avec une autre définition de métrique (précision moyenne de scikit-learn), le RF obtient 0,071 contre 0,104 pour la volatilité récente. Ces deux définitions ne se comparent pas entre elles (`docs/experiments/METRICS.md`).

Le modèle relu par `PipelineModel.load` et rejoué sur le holdout complet donne 0 désaccord sur 157 670 lignes. Ce rejeu est refait à chaque installation (§ 9.3).

**En live**, les prévisions sont écrites dans un ledger Delta en ajout seul :

- `recorded_at_utc` est posé **après** le commit d'insertion, sans antidatage ;
- seules les prévisions dont l'échéance n'est pas passée sont affichées ;
- le modèle est chargé une fois puis réutilisé (étape `model_ready` : 0 s) ;
- l'inférence prend 1 à 1,5 s par lot (`FORECAST_STAGE_TIMING`).

## 8. Publication, Superset et Grafana

- **Publication** : à chaque nouvel instantané, le contrôleur exporte un CSV (`monitoring/superset/market.py`), remplace `market.observations` dans une transaction et rejoue `status.sql`. Il rejoue aussi ce dernier toutes les 60 s, même sans nouvel instantané. La publication prend 3 s en médiane (§ 9.4).
- **Superset**, tableau de bord « Binance Market Intelligence — Surveillance du marché », actualisé toutes les 30 s :
  - une ligne de synthèse par paire, avec l'état, la dernière bougie, son âge, la publication, la prévision à 5 min et les sources ;
  - prix, volumes, anomalies et risque.

  La série « encore valide » filtre les prévisions avec `event_utc + 5 min > now()` au moment de la requête ; la série « historique émis » les garde toutes. Les états sont :
  - 🟢 ACTUELLE ;
  - 🟠 EN RETARD, quand la bougie a plus de 6 min ;
  - ⚪ SANS SIGNAL, quand le heartbeat a plus de 3 min.
- **Grafana** : « État des données » (état de la collecte, dernière publication) et « Marché en direct », via binance-exporter et Prometheus.
- **Vérification du 20/12 à 22:48** : Superset affichait exactement `market.live_status` et la publication 40 (bougie 22:42, âge 6,5 min, EN RETARD, aucune prévision valide). Grafana montrait « En retard / heartbeat absent » et la même publication (22:47:30). Prometheus indiquait un producteur actif (`docs/validation_windows/20261220T225307Z/REPORT.md`).
- **Captures réelles** :
  - Superset, archivée : `docs/presentation/superset-v1-final.jpg`, export du 20/12 à 20:49, état EN RETARD, sans prévision valide ;
  - Grafana, version finale : capture du clone neuf, 21/12 à 03:31, « Données actuelles ».

![Figure 3 — Superset, capture archivée du 20/12 à 20:49 (docs/presentation/superset-v1-final.jpg). État EN RETARD, aucune prévision valide : antérieure à la version finale.](presentation/superset-v1-final.jpg)

![Figure 4 — Grafana sur le clone neuf, 21/12 à 03:31:13 (docs/validation_windows/20261221T030000Z-clean-clone/grafana-clone-20261221T0331Z.jpg). Version finale.](validation_windows/20261221T030000Z-clean-clone/grafana-clone-20261221T0331Z.jpg)

## 9. Tests, validation d'installation et mesures du live

### 9.1 Tests automatisés (exécutés le 21/12 sur le candidat)

- **Conteneur Spark (clone `429a623`)** : provenance live 3/3, contrats et `release_checkpoint` : OK.
- **Hôte** : 10 modules (contrôle du live, Verify, fraîcheur, libération Spark, présentation et marché Superset, livraison, artefacts, restauration, métriques Grafana) : OK, 2 tests ignorés faute de PySpark sur l'hôte.
- **Producteur** : OK.
- **Conteneur Spark** : contrats Phase 6, orchestrateur, sink, événement de trade et `release_checkpoint` : OK.
- **Tests Spark synthétiques** : prévision 5/5, matérialisation des lots 3/3.

### 9.2 Contrôle d'acceptation du live

`tests/verify_live_acceptance.py` échoue de façon fermée. Il exige pour chaque paire :

- un instantané de moins de 300 s et un heartbeat de moins de 90 s ;
- trois requêtes actives ;
- une bougie et un score clôturés depuis moins de 300 s ;
- une prévision non expirée et cohérente avec le modèle ;
- un résultat observé de moins de 1 200 s.

Il est exécuté après chaque publication (`gate-N.json`) **et** toutes les 60 s même sans publication (`check-N.json`). Les échecs du démarrage et du régime établi sont comptés séparément (`checks-summary.json`).

### 9.3 Validation depuis un clone neuf (21 décembre, ce PC uniquement)

Le clone `git clone --no-hardlinks` de `aaeb999` puis `429a623` a été fait dans un dossier neuf, sans `.delivery`, `.env`, `.venv` ni fichier non suivi. Il utilisait un projet Docker distinct (`bmi-rc1-clone-20261221`, ports 21092–21096). La pile de référence était arrêtée pendant ce temps : un seul Spark tournait à la fois. Les images Docker étaient déjà en cache sur ce PC. Preuves : `docs/validation_windows/20261221T030000Z-clean-clone/`.

| Étape | Résultat observé |
|---|---|
| Empreinte du package | identique à `SHA256SUMS` |
| Start avant Install | refus explicite « Run Install first », aucun fichier créé |
| Install avec un port occupé (base 20090) | refus explicite « Port 20092 is occupied », aucun volume créé |
| Install (base 21090) | code 0 en 608 s ; `.env` et secrets générés ; `INSTALL_VERIFIED` ; rejeu du holdout : 157 670 lignes, 0 désaccord |
| Start | code 0 en 134 s ; Superset et Grafana répondent (HTTP 200) |
| Premier Live (`aaeb999`) | première publication avec prévision environ 8 min après la commande, premier résultat observé à 14 min ; mais **contrôle jamais réussi** : défaut bloquant, voir § 10 |
| StopLive | 19 s, données conservées |
| Reprise Live (`429a623`) | mêmes trois `query_id`, nouveaux `run_id` ; premier contrôle réussi environ 7 min après la commande |
| Régime établi 03:28–03:58 (30 min) | 31 publications (intervalle médian 60 s) ; âge à la publication 180 s en médiane, 212 s au max ; préavis 130 s en médiane ; **aucune absence de prévision valide détectée lors des contrôles** ; 61 contrôles sur 61 réussis, et le contrôle final aussi |
| Résultats observés | 64 prévisions arrivées à échéance (32 par paire), toutes sans mouvement de 1 % : précision et rappel non mesurables |
| Superset (vue `market.live_status`) | 🟢 ACTUELLE pour BTC et ETH à 03:31 |
| Grafana | « Données actuelles », publication de 03:31:13 (capture `grafana-clone-20261221T0331Z.jpg`) |
| StopLive, Verify, Stop | 19 s ; Verify code 0 (session réussie) ; Stop en 14 s, volumes conservés |

![Figure 5 — Contrôles d'acceptation : clone neuf (resume-checks-summary.json) et reprise de la pile de référence (dossier 20261221T040345Z-reference-resume).](rapport_figures/fig5-controles.png)

Ces chiffres de fraîcheur concernent des tables neuves et peu volumineuses. La pile de référence, plus ancienne, mesure 255 s et 42 % du temps sans prévision valide le 21/12 vers 01:30 (§ 9.4). Lors de sa reprise, elle met 42 min à redevenir fraîche (§ 10). Le système ne doit donc pas être présenté comme toujours frais.

### 9.4 Mesures du live (version finale, watermark 2 min)

Session du 21/12, régime établi 01:12:14–01:47:42, dashboard ouvert (`docs/validation_windows/20261221T005538Z/`) ; BTC et ETH ont des valeurs identiques, car elles sont publiées par le même lot :

| Mesure | Valeur |
|---|---|
| Publications ; intervalle médian / max | 32 ; 66 / 93 s |
| Âge des bougies à la publication (médiane / p95 / max) | 255 / 288 / 295 s |
| Âge entre publications, aux contrôles périodiques (médiane / max) | 300 / 360 s |
| Préavis des prévisions à l'enregistrement (médiane) | 72 s |
| Sans prévision valide, à la seconde | 892 s sur 2 128 (42 %), 28 périodes, la plus longue 64 s |
| Contrôles après publication | 31 / 31 réussis |
| Contrôles périodiques | 17 réussis, 18 échoués (bougie, score ou prévision de plus de 300 s) |
| CPU Spark (médiane / p90, sur 300 %) | 229 / 282 % ; mémoire 3,4 / 4 Gio |
| RDD checkpoint persistés | 0 à 4, sans accumulation |

Décomposition médiane de l'âge (255 s) :

- watermark : 120 s ;
- du watermark au lot Gold émetteur : 77 s ;
- calcul Gold : 54 s ;
- publication : 3 s.

Source : `latency-decomposition.json`.

![Figure 6 — Fraîcheur en régime établi pour quatre fenêtres du 21/12 (fichiers validation-summary des dossiers 20261221T005538Z, 20261221T040345Z-reference-resume, 20261221T030000Z-clean-clone et 20261221T020800Z-watermark). L'expérience à 30 s est isolée et n'est pas la configuration livrée.](rapport_figures/fig2-fraicheur.png)

![Figure 7 — Décomposition médiane de l'âge à la publication (latency-decomposition.json et wm30s-latency-decomposition.json).](rapport_figures/fig3-decomposition.png)

**Expérience isolée, watermark de 30 s** (`docs/validation_windows/20261221T020800Z-watermark/REPORT.md`) :

- Sur les mêmes 140 522 trades, rejoués avec 2 min : 0 trade écarté, OHLC et nombre de trades identiques, alertes identiques, écarts flottants au plus de 5·10⁻¹³ en relatif.
- En live, sur 15 min de régime établi : âge 96 s, aucune absence de prévision valide détectée lors des contrôles.
- Conclusion bornée : le changement **n'est pas appliqué**.

### 9.5 Arrêt et reprise mesurés

StopLive a pris 35, 34, 52, 27 et 36 s lors des cinq arrêts du 20/12 à 21:57 au 21/12 à 02:06. Données et checkpoints ont été conservés, et chaque reprise a retrouvé les mêmes `query_id`.

## 10. Problèmes corrigés, défauts restants et bilan

Corrigés et vérifiés (commits `c6790ce`, `768792d`, `aaeb999`, `429a623`) :

- **Verify** jugeait une ancienne démonstration. Il juge désormais la session la plus récente et indique son mode, sa date et son résultat (8 tests).
- **Le contrôle d'acceptation** ne tournait qu'après une publication. Il est désormais aussi périodique : avant cette correction, la bougie avait plus de 5 minutes pendant 18 % du temps entre deux publications, sans être détectée.
- **Les `localCheckpoint`** s'accumulaient : 2 → 77 RDD en 45 min. Ils restent maintenant entre 0 et 4.
- **Le ledger RF** était relu en entier à chaque lot. Ses lectures sont désormais bornées, et le driver de streaming a été porté à `local[3]`. Effet combiné : le temps sans prévision valide passe de 54 % à 42 %.
- **Les métriques PR** portaient le même nom pour deux définitions différentes. Elles sont maintenant nommées précisément.
- **Installation neuve (`429a623`)** : le live exigeait l'audit `monitoring/convergence-recent.json`, un fichier ignoré par Git que seule l'action Consolidate écrit. La copie installée passait le contrôle grâce à un fichier périmé (20/12 à 17:32) ; un clone neuf ne pouvait jamais le passer. Le driver écrit désormais sa propre provenance (`live-provenance.json`, `replay_enabled` vrai pour un driver de rejeu). Le contrôle est inchangé (3 tests).

Défauts encore présents :

- **Fraîcheur des prévisions** : aucune prévision n'est valide pendant 42 % du temps. Pour une validité continue, il faudrait publier chaque bougie en 240 s au plus ; la mesure donne 255 s, dont 120 s de watermark, avec un CPU proche de la saturation. Le watermark de 30 s supprime ce défaut sur 15 minutes, mais il n'est pas validé dans la durée.
- **Reprise de la pile de référence (21/12, `429a623`, watermark 2 min)**, après deux heures d'arrêt, en trois phases (`docs/validation_windows/20261221T040345Z-reference-resume/REPORT.md`) :
  - **démarrage non conforme, 04:03–04:45** : 74 contrôles, dont 1 seul réussi, celui de 04:45 ; bougies de 300 à 355 s à la publication jusqu'à 04:40 ; tableau de bord « EN RETARD » ;
  - **régime établi, 04:46–06:41** : 225 contrôles réussis sur 231 ; âge à la publication de 232 s en médiane et 273 s au max ; 3,3 % du temps sans prévision valide ;
  - **veille du PC, 06:41–09:08** : le live est interrompu et le contrôle final de 09:12 échoue.

  La pile de référence n'est donc pas démontrée conforme dans la durée. Aucune optimisation n'a été lancée.

  ![Figure 8 — Âge de la bougie à chaque contrôle lors de la reprise de la référence ; vert = contrôle réussi, rouge = échec (extrait docs/rapport_figures/fig4-reprise-reference-data.json des contrôles de .delivery/evidence/20261221T040345Z).](rapport_figures/fig4-reprise-reference.png)
- **Durée et machine** : aucune validation sur une autre machine, ni sur plusieurs heures de live ; images Docker déjà en cache lors de l'essai du clone.
- **Fraîcheur qui se dégrade avec le volume** : âge à la publication de 180 s sur des tables neuves, contre 255 s sur la pile de référence.
- **Garanties de livraison** : alertes Kafka au moins une fois (dédoublonnage par `alert_id`), sans exactly-once de bout en bout.
- **Modèles** : RF moins bon que le baseline en aire sous la courbe PR ; pas d'évaluation supervisée des anomalies.

## 11. Procédure courte de reproduction

Voir [`delivery/DEMARRAGE.md`](../delivery/DEMARRAGE.md). En bref, depuis le clone :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Install
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Start
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Live
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action StopLive
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Stop
```
