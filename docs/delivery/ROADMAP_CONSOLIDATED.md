# Roadmap et architecture consolidées

## Phase 0 — Project framing
Marchés Spot BTCUSDT et ETHUSDT, 1 minute, 12 mois réels (1 déc. 2025 – 30 nov. 2026). Anomalies de prix, de volume, et de fréquence des transactions. Deux objectifs séparés : détection de comportements observés inhabituels ; classification du risque futur. Architecture Lambda Python/Kafka/Spark/Delta, scikit-learn et Spark MLlib, Grafana/Prometheus et Superset.

## Phase 1 — Historical ingestion
24 archives mensuelles ZIP/CSV avec SHA-256 et 1 051 200 minutes. Docker Compose et script de préparation. Les archives sont exclues du clone Git ; la collecte officielle les télécharge et vérifie leurs SHA-256. Les tables Docker sont construites à partir de ces sources locales vérifiées.

## Phase 2 — Data quality
Contrôle du schéma, valeurs, doublons, prix OHLC, volumes, temps et cohérence des minutes. Les rapports existants des 12 contrôles sont conservés ; l'audit indépendant a vérifié les sources. `run_phase123.ps1` recrée les couches Delta avec validation.

## Phase 3 — Feature engineering
21 variables d'analyse et de contrôle, fenêtres 5/15/60 min, retours, activité, volume, pression, heure. Les entrées sont causales. Depuis la version du 27 décembre 2026, un seul contrat (`machine_learning/features/contract.py`) et un seul calcul servent l'historique, le direct et les deux branches de modèles : détecteurs d'anomalies et Random Forest reçoivent les mêmes 21 variables. Les scores Gold incluent leurs entrées ; le Silver historique conserve les variables.

## Phase 4 — Anomaly detection preparation
61 minutes de chauffe par paire (122 exclusions, et non données brutes corrompues), 1 051 078 lignes préparées. Les Z-scores courts de retour (5 et 15 min) font partie des 21 entrées ; leur écart-type est borné à 1e-6 pour éviter une division par presque zéro. Les Z-scores sont transformés en signed-log1p pour les détecteurs d'anomalies seulement. La stabilité scientifique reste une question ouverte sous d'autres régimes.

## Phase 5 — Anomaly ML
Isolation Forest principal, MiniBatch K-Means complémentaire, règles pour interprétation. Calibration chronologique et comparaison des taux/recoupements/dérive. Aucun label réel d'anomalie, donc pas de métriques supervisées inventées. Les bundles originaux sont fournis et leur version est verrouillée à scikit-learn 1.7.1. Vérification complète des bundles sous cette version encore requise.

## Phase 6 — Real-time ingestion
Public WebSocket Binance Spot `@trade` → Kafka → Bronze Delta → validation/dédoublonnage Silver → OHLCV Gold après watermark → features et score. Quarantaine des trades invalides et des bougies douteuses. Les checkpoints restent persistants. Les bougies REST officielles permettent de combler le contexte sans prétendre reconstituer les transactions manquantes. Rejeu distinct et désactivé dans le chemin live.

## Phase 7 — Lambda convergence
Couches Bronze/Silver/Gold historiques, tables stream, Gold canonique complet + vue récente bornée. Clé `(symbol, open_time UTC)`, priorité à l'historique officiel, concordance des bougies live avec le backfill disponible, origine maintenue et lacunes non inventées. Audit de provenance, conflits et minutes manquantes. Le Gold complet est actualisé explicitement, le recent Gold par Watch.

## Phase 8 — Volatility classification
Cible approuvée par Asmaa le 19 décembre 2026 : mouvement absolu du close à cinq minutes >= 1 %, avec cinq minutes consécutives par symbole (return-1pct). Les sorties du modèle à 21 variables portent return-1pct-v2 ; celles du modèle précédent (10 variables, return-1pct-v1) restent conservées. L’expérience archivée realized-p90 (volatilité réalisée future dépassant le p90 du train par symbole) reste distincte, sur choix explicite ; ses métriques ne sont pas transférées au nouveau modèle. Les résultats d'évaluation historiques archivés du RF sont conservés, pas réattribués à un nouveau modèle. Le seuil de décision est choisi sur validation. Pas de label futur dans l'inférence. La dernière bougie cible s'ouvre à t+5 (t ouverture de la bougie observée), se clôture à t+6 : cinq minutes après décision nominale à t+1. L'horodatage de calcul et de persistance sont distincts de la décision nominale ; seul un résultat enregistré avant fin de cible est éligible. Ledger de prédictions et table d'issues réelles séparés ; la comparaison exige les cinq minutes consécutives observées et une clôture initiale concordante. Le délai de calcul réduit le lead time effectif. La preuve live reste à produire.

## Phase 9 — Monitoring et gouvernance
Grafana lit Prometheus : fraîcheur, prix, anomalies, risque, latence réelle de calcul, requêtes Spark, débit, durée batch, watermark, issues observées. Superset lit un snapshot PostgreSQL atomique issu du vrai CSV opérationnel, via un compte lecture seule. Les anciens snapshots ne sont pas présents dans le chemin runtime. Aucun remplacement de données absentes. `verify_live.ps1` vérifie les composants disponibles ; le dashboard Superset est configuré une fois et doit être validé dans l'interface. Les rapports historiques, l'archive des preuves et les journaux de validation de cette consolidation restent distincts.

```mermaid
flowchart LR
    A[Binance Vision archives OHLCV] --> B[Bronze historique Delta]
    B --> C[Contrôles qualité et Silver]
    C --> D[21 variables historiques]
    D --> E[Préparation / train / validation / test]
    E --> F[IF et K-Means 21 entrées]
    E --> G[RF Spark MLlib 21 entrées]
    W[Binance Spot WebSocket trades] --> K[Kafka]
    K --> R[Bronze Delta]
    R --> S[Silver validé et dédoublonné]
    R --> Q[Quarantaine]
    S --> T[Gold OHLCV clôturé]
    T --> M[Scoring anomalies]
    F --> M
    C --> U[Gold canonique et vue récente]
    T --> U
    REST[Binance REST bougies clôturées] --> U
    REST --> M
    U --> N[Prévision RF causale]
    G --> N
    N --> L[Ledger horodaté]
    L --> O[Issues réelles après clôture]
    U --> P[Snapshot atomique]
    M --> P
    N --> P
    O --> P
    P --> V[Prometheus et Grafana]
    P --> H[CSV / PostgreSQL / Superset]
```
