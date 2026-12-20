# Validation opérationnelle — acquisition, reprise et rattrapage

Le vérificateur Phase 6 a terminé à **22:59:55 UTC le 19 décembre 2026, exit 0**, avec `PHASE6_END_TO_END_VERIFICATION_PASSED`. Il contrôle les tables réellement persistées après un rattrapage borné. Le gate live de fraîcheur/forecast est une autre vérification : il n'a pas passé.

## Acquisition réelle, sans rejeu historique

| Exécution | Livrés Kafka | Échecs / restant au flush | Temps journalisé borne → flush | Moyenne livrée sur ce temps |
|---|---:|---|---:|---:|
| Probe producteur borné à 200 messages | 200 | 0 / 0 | non comparable aux durées | non calculée |
| live-02, borne 600 s | 22385 | 0 / 0 | 609 s | 36,76/s |
| live-03, borne 1200 s | 54456 | 0 / 0 | 1207 s | 45,12/s |
| live-04, borne 1200 s | 31960 | 0 / 0 | 1209 s | 26,44/s |
| live-05, borne 600 s | 13700 | 0 / 0 | 611 s | 22,42/s |

Total des livraisons de ces cinq producteurs : **122701**. Les durées incluent connexion/flush, pas seulement le temps de socket connecté. Les producteurs ont été exécutés successivement ; les passages entre observations comportent des lacunes. Le probe WebSocket direct de 12 événements est distinct et exclu de ce total. Le probe Kafka de 200 messages vérifie zéro doublon de clé métier `(symbol,trade_id)` ; les clés Kafka de partitionnement par symbole sont naturellement répétées.

Aucune transaction Vision n'a été rejouée. Les 2400 bougies REST officielles rafraîchies avant rattrapage servent au contexte/réparation ; elles ne sont pas inventées ni comptées comme trades WebSocket. Les sources REST restent exchange_backfill. Les flux actuels sont BTCUSDT et ETHUSDT Spot.

## Résultats persistés et contrôles indépendants

| Couche / contrôle | BTCUSDT | ETHUSDT | Total / état |
|---|---:|---:|---|
| Bronze, trades valides | 79837 | 42864 | 122701 ; 0 rejet de parsing/champs |
| Silver, clés métier uniques | 79837 | 42864 | 122701 ; 0 doublon |
| Gold, bougies clôturées acceptées | 54 | 54 | 108 ; 0 doublon `(symbol,open_time)` |
| Gold, scores IF/K-Means/règles | 54 | 54 | 108 ; features/scores finis et provenance contrôlée |
| Bougies isolées pour couverture non confirmée | 8 | 8 | 16 conservées en quarantaine |
| Concordance officielle REST des bougies acceptées | 54 | 54 | PASS OHLCV, trade_count, taker-buy volume/ratio |
| Alertes Delta | 1 | 0 | Union des détecteurs et clé contrôlées |
| Transport d'alerte Kafka | 1 | 0 | Un ID Delta retrouvé, payload/key valides |

Les quarantaines concernent la couverture des minutes lors d'acquisitions partielles/interruptions ; elles ne sont pas une suppression de pics de marché. Les dernières minutes retenues par le watermark ne sont pas forcées à sortir. Le dernier événement du flux est à 22:40:19.536 UTC ; le watermark final est 22:38:19.536 UTC ; la dernière bougie acceptée est ouverte à 22:37 et clôturée à 22:38. Le watermark de deux minutes n'a pas été modifié.

L'alerte `BTCUSDT_202612192201` concerne la minute 22:01, provient des règles, sévérité HIGH. Son payload porte scored_at_utc=22:53:34.449Z ; elle a été produite pendant le rattrapage. Ce décalage interdit de la présenter comme une alerte de faible latence. Aucun seuil n'a été ajusté pour la produire. La lecture indépendante Kafka retrouve un seul message et un seul ID, sans auto-commit. Le premier probe supplémentaire gérait mal une partition vide ; sa relance contrôle les bornes réelles [0,1) et [0,0). Le vérificateur Spark confirme indépendamment le même transport.

## Arrêt et reprise, garanties observées

Les trois query IDs restent identiques à travers les reprises :

- Kafka → Bronze : d9201456-300d-487d-9821-a92e630e6e1f.
- Bronze → Silver : 56c6aef1-7059-4d4a-8424-33b8cd2a5402.
- Silver → Gold/ML : fdfd5558-eee1-4243-a665-62a42ab426b5.

Les run IDs changent : voir les health JSON et live-measurements-summary.json. Aucun checkpoint Structured Streaming persistant n'a été supprimé. Deux arrêts normaux sont confirmés, en 43,579 puis 81,208 secondes, avec les trois active=false et code 0. L'ancien driver sans protocole a subi une interruption explicitement qualifiée legacy ; ce cas n'est pas présenté comme gracieux.

En reprise, un batch Silver de 989 candidats puis un autre de 1672 candidats ont inséré zéro ligne déjà présente. Le dernier rattrapage a ensuite inséré 7418 nouveaux trades. L'audit global retrouve zéro doublon Silver/Gold. Cela démontre les comportements observés de reprise et d'idempotence, pas un exactly-once global ni une haute disponibilité. Le transport Kafka des alertes n'est pas une transaction atomique commune à tous les sinks.

Le rattrapage availableNow, terminé à 22:54:36 UTC, a drainé les sources séquentiellement avec les mêmes chemins/checkpoints. Son heartbeat porte draining puis stopped. Il s'agit de traitement différé d'acquisition WebSocket réelle, pas de rejeu historique Vision et pas d'une preuve de fraîcheur live. Le parent interactif run_phase6_all.ps1 n'a pas été exécuté d'un seul tenant : ses composants ont été exécutés séparément.

## Fraîcheur et prévision : limite non masquée

Le gate `verify_live.ps1 -CheckSuperset` a échoué pendant que les trois requêtes étaient actives, avant l'arrêt volontaire : pour chaque paire, absence de bougie/score de trades frais, de prévision réellement prospective et d'issue appariée. Les huit messages exacts figurent dans live-acceptance-gate.txt. Le snapshot et le heartbeat existaient ; leur seule présence n'a donc pas été considérée comme une réussite.

Les trois cycles Refresh réussis chargent le modèle RF actuel mais conservent zéro prévision admissible et zéro issue appariée. Le ledger vide ne constitue pas un test prospectif réussi. Les calculs et enregistrements doivent précéder leur échéance ; aucune prédiction n'a été antidatée et aucune échéance allongée. Le holdout RF rechargé est une preuve historique indépendante, pas une preuve de prévision live.

Le trigger est de cinq secondes, mais les batchs le dépassent. Exemples réellement persistés à la fin du drain : Bronze 27323 ms, Silver 50826 ms, dernier batch Gold 175562 ms. Un batch Gold sans nouveau numInputRows peut libérer des fenêtres par watermark et produire des scores. Les numInputRows Spark peuvent aussi compter plusieurs relectures dans foreachBatch ; ils ne sont pas additionnés comme transactions uniques. Les percentiles du résumé portent uniquement sur les batchs observés par l'échantillonneur, qui peut manquer des transitions rapides.

Une trace ponctuelle montre du temps CPU dans les compilateurs SQL/JVM. L'essai optionnel sans codegen n'a pas rétabli la fraîcheur Gold et n'est pas un benchmark contrôlé : backlogs et concurrence différaient. L'option reste désactivée par défaut. Le retard doit faire l'objet d'une validation de performance distincte, notamment des coûts de planification et de l'orchestration de jobs froids ; la cause n'est pas attribuée exclusivement à la RAM ou aux CPU.

Les observations échantillonnées donnent environ 5,34 Gio au maximum pour la somme des conteneurs du projet, pas un pic réel de VM. Docker dispose de 7,76 Gio/3 CPU. Windows avait 4,646 Gio libres lors du relevé de 22:52:12 UTC. Aucun OOM n'était présent dans le compteur cgroup sondé. L'entraînement n'a pas été exécuté en même temps que le streaming et les dashboards. Les limites Compose ne sont pas des mesures de consommation.

## Publication finale et état de livraison

Snapshot réel généré à 23:04:53 UTC ; troisième publication SQL terminée à 23:05:09 UTC, exit 0. 1108 bougies exportées (108 de trades, 1000 REST), 108 scores, 1 alerte, 1000 prédictions du holdout actuel, 0 forecasts et 0 outcomes. Les 4324 mesures PostgreSQL comprennent 324 live_stream, 2000 exchange_backfill et 2000 historical_holdout. Ce total n'est pas un nombre de trades live. Les résultats historiques et REST sont explicitement étiquetés ; aucun snapshot archivé n'a rempli la restitution.

Les interfaces Superset/Grafana ont été ouvertes et revérifiées. Les cours/volumes sont visibles ; les deux panneaux de risque restent sans résultat. PostgreSQL et les métadonnées Superset ont survécu à un redémarrage contrôlé ; le rôle lecteur a SELECT=true et INSERT/UPDATE/DELETE=false. Superset lit cette publication PostgreSQL, pas directement le dossier Delta.

À la livraison, les producteurs et requêtes d'observation sont volontairement arrêtés ; Kafka, Spark notebook et les services de restitution restent disponibles avec leurs volumes. Pour une nouvelle démonstration, suivre RUNBOOK.md et observer des mesures nouvelles. Ne pas présenter les captures datées comme un flux encore actif.

Les composants Phase 6 persistés ont donc une validation réelle réussie ; l'acceptation live complète et le critère de 60 minutes continues ne sont pas acquis (54 bougies acceptées par paire, avec interruptions). La divergence des références mensuelles des bundles et les faibles performances RF restent aussi des limites scientifiques. Aucun accès externe manquant ne bloque la reprise ; aucune intervention destructive n'est indispensable. La prochaine étape technique est une observation de performance contrôlée avec un nouveau gate de fraîcheur/prospective, sans réentraîner le modèle existant ni changer la cible de 1 %.
