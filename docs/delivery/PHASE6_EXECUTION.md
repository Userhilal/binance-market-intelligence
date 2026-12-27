> **Guide historique.** Il décrit les anciens lanceurs, étape par étape. Pour installer et lancer la version actuelle, suivre [DEMARRAGE.md](../../delivery/DEMARRAGE.md).

> Mise à jour Windows du 19 décembre 2026 : suivre le [guide daté de lancement/arrêt/reprise](../validation_windows/20261219T201814Z/RUNBOOK.md). Le Ctrl+C du client Docker ne garantit pas l’arrêt du driver Linux : utiliser `streaming/scripts/stop_phase6_pipeline.ps1` depuis un autre terminal après le flush du producteur. Les garanties observées figurent dans le rapport daté ; le présent guide ne remplace pas un gate live réussi.

# Phase 6.5–6.11 — exécution intégrée et critères d'acceptation

## Commande unique

Depuis la racine du projet, dans PowerShell :

```powershell
.\run_phase6_all.ps1 -StartingOffsets earliest
```

Le script orchestre les contrôles, le démarrage et la vérification finale. Il ne supprime ni les tables Delta, ni les topics Kafka, ni les checkpoints existants.

## Ce que la commande exécute

1. Démarre Kafka et Spark si nécessaire.
2. Vérifie les topics `binance.trades.realtime.v1` et `binance.anomalies.realtime.v1`.
3. Exécute les  tests unitaires Phase 6 et compile les scripts Python.
4. Lance le probe Spark qui vérifie le chargement des modèles Phase 5 et la parité exacte du contrat de variables avec les features historiques.
5. Récupère 1 200 minutes de bougies clôturées depuis l'API publique Binance Spot. Ces bougies servent uniquement de contexte de chauffe et de référence de vérification ; elles ne sont pas publiées comme trades live ni comme alertes.
6. Réutilise le producteur WebSocket existant du projet ou en ouvre un dans une deuxième fenêtre PowerShell.
7. Démarre le pipeline intégré V3 : Kafka → Bronze → Silver → Gold 1m → 21 entrées ML → Isolation Forest / MiniBatch K-Means / règles → alertes Delta et Kafka.
8. Après l'arrêt propre des deux fenêtres, rafraîchit les bougies officielles et vérifie les couches Delta, les scores des deux marchés, l'union des alertes, le transport Kafka et la concordance des bougies live avec Binance REST.

## Comment arrêter proprement

Laisse le pipeline tourner jusqu'à voir des lignes de ce type pour les deux marchés :

```text
Gold micro-batch=... | feature rows scored=... | anomaly alerts=...
```

Ensuite :

1. Dans la fenêtre du producteur Binance, appuie sur `Ctrl+C` et attends le message de flush/arrêt.
2. Dans la fenêtre Spark principale, appuie sur `Ctrl+C`.
3. Le script attend que le producteur soit arrêté, puis lance automatiquement la vérification finale.

Si tu dois arrêter la fenêtre principale de force, exécute ensuite :

```powershell
.\streaming\scripts\verify_phase6_pipeline.ps1
```

## Correspondance des étapes

| Étape | Traitement | Preuve attendue |
|---|---|---|
| 6.5 | Kafka → Delta Bronze V3 | offsets Kafka et lignes Bronze valides |
| 6.6 | Bronze → Silver | événements validés, types Decimal, clés `(symbol, trade_id)` sans doublons |
| 6.7 | Silver → Gold | bougies 1 minute clôturées, contrôle de continuité des trade IDs, quarantaine des minutes douteuses |
| 6.8 | Feature engineering | mêmes 21 entrées ML, même ordre et mêmes transformations que Phase 5 |
| 6.9 | Inférence | scores Isolation Forest, MiniBatch K-Means et règles pour BTCUSDT et ETHUSDT |
| 6.10 | Alertes | union des détecteurs persistée en Delta et publiée sur le topic Kafka d'alertes |
| 6.11 | Vérification finale | unicité, provenance, valeurs finies, union exacte des alertes, Kafka et parité OHLCV avec les bougies officielles |

## Chemins V3 utilisés

- Bronze : `/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3`
- Silver : `/home/jovyan/lakehouse/silver/binance_trades_realtime_v3`
- Gold candles : `/home/jovyan/lakehouse/gold/binance_candles_1m_v3`
- Gold scores : `/home/jovyan/lakehouse/gold/binance_anomaly_scores_v3`
- Gold alerts : `/home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3`
- Checkpoints : `/home/jovyan/lakehouse/checkpoints/*_v3`

Les anciennes tables et checkpoints V2 sont conservés. Les scripts `run_phase6_bronze.ps1` et `verify_phase6_bronze.ps1` sont des outils Bronze-only V2 ; ne les utilise pas pour exécuter le pipeline complet.

## Critères de réussite et limites

Les marqueurs de réussite comprennent :

- `PHASE6_RUNTIME_INTEGRATION_PASSED`
- `PHASE6_PIPELINE_STARTED`
- `PHASE6_BRONZE_SILVER_GOLD_ML_VERIFICATION_PASSED`
- `Official Binance REST candle parity: PASS`
- `PHASE6_END_TO_END_VERIFICATION_PASSED`

Une absence d'alertes peut être légitime si aucun marché ne franchit les seuils. Le système ne fabrique pas d'événement pour forcer une alerte. Dans ce cas, la vérification confirme que le topic est lisible et que le nombre d'alertes Delta correspond exactement à l'union des détecteurs ; elle précise que la livraison d'une alerte n'a pas été exercée pendant cette session.

`earliest` ne s'applique qu'à la création d'un checkpoint. Si un checkpoint V3 existe déjà, Spark reprend ses offsets enregistrés. Ne supprime pas les checkpoints pour forcer une reprise : cela pourrait provoquer une relecture ou des doublons dans Bronze.

La réussite des tests statiques et du probe n'est pas une preuve d'exécution live. Phase 6 ne doit être déclarée terminée qu'après le passage du gate final sur la machine Windows avec des trades WebSocket réels.
