# Vérification ciblée et live de validation — 20 décembre 2026 (soir)

PC d'Asmaa, pile `bmi-rc1-validation-20261220`, branche `asmaa/release-v1`. Corrections locales, ni poussées ni fusionnées. Heures UTC.

## Constats vérifiés

| Point | Constat | Preuve |
|---|---|---|
| 1. Verify | **Confirmé.** Verify lisait seulement `demo-latest.json`. Le 20/12 à 21:57, il aurait affiché le Demo échoué de 12:39, alors qu'un Live venait de s'arrêter proprement. | Lecture des fichiers réels ; 8 tests `tests/test_verify_session.py` |
| 2. Fraîcheur | **Confirmé.** Le contrôle ne tournait qu'après une publication. Sur la session 19:38–21:56, la dernière bougie a eu plus de 5 min pendant 1 494 s sur 8 273 entre deux publications, alors que ce contrôle réussissait presque toujours. | `between-publications-before-fix.txt` |
| 3. Spark | **Confirmé et mesuré.** `DataFrame.unpersist()` ne libère pas un `localCheckpoint` sous Spark 4.0 : micro-test, le nombre de RDD persistés reste à 1. Les RDD du pipeline et du scoring s'accumulaient : 2 → 77 en 45 min, ≤ 3,7 Mo, libérés seulement au passage du ramasse-miettes JVM. | `spark-storage-before-fix.jsonl` |
| 4. Métriques RF | **Confirmé.** Le rapport de l'expérience appelait `pr_auc` la précision moyenne de scikit-learn ; l'entraînement utilise l'aire Spark `areaUnderPR`. | [METRICS.md](../../experiments/METRICS.md) |
| 5. Documentation | **Confirmé.** Le README disait « pas encore publiée » ; le guide et la checklist interdisaient une fusion déjà faite. | `git` : `main` = `443e31d`, fusion de la PR #2 |

## Corrections

1. Verify juge la session la plus récente, Demo ou Live. Il affiche son mode, sa date, son dossier et son résultat, et les écrit dans `verify-latest.json`. Un Live ne réussit que si le dernier contrôle en fonctionnement et le contrôle à l'arrêt réussissent. Sans preuve, le code est 2. Le contrôle des données persistées est rapporté à part et ne dit rien du live actuel.
2. Un contrôle d'acceptation tourne aussi toutes les 60 s, indépendamment des publications (`check-N.json`). Les critères sont inchangés, seuil de 5 min compris. Un échec n'arrête pas la collecte. `checks-summary.json` distingue démarrage et régime établi et garde toutes les causes. Un échec de publication ne saute plus ce contrôle.
3. `release_checkpoint()` libère le RDD du plan après la dernière utilisation, dans les `finally` et `ExitStack` existants, avec repli sur `unpersist()`. Les valeurs, le ledger et les horodatages sont inchangés : `verify_batch_materialization_spark.py` 3/3, contrats du pipeline 5/5.
4. Les métriques sont nommées précisément ; le fichier daté de l'expérience est conservé tel quel.
5. Le README, le guide, la checklist et les limites sont alignés sur l'état Git réel.

## Live de validation après corrections (session `20261220T225307Z`)

Régime établi à partir du premier contrôle réussi, à 23:01:38. Fenêtre mesurée : 23:01:38–23:40. BTC et ETH ont des valeurs identiques, car les deux marchés sont publiés par le même lot.

| Mesure (BTC = ETH) | Valeur |
|---|---|
| Publications | 31 ; intervalle médian 70 s, p95 93 s, max 113 s |
| Âge de bougie à la publication | médiane 262 s, p95 290 s, max 296 s |
| Âge de bougie aux contrôles périodiques | médiane 310 s, p95 334 s, max 369 s ; > 300 s à 23 contrôles sur 38 |
| Préavis des prévisions à leur enregistrement | médiane 56 s, p95 87 s, max 102 s |
| Contrôles périodiques sans prévision valide | 23 sur 38 |
| Contrôles après publication | 31 réussis, 0 échoué (+1 réussi au démarrage) |
| Contrôles périodiques | 15 réussis, 23 échoués : bougie non fraîche, score non frais, prévision expirée ; 1 résultat à échéance trop ancien |
| RDD persistés (Spark UI, 45 échantillons) | 0 à 4 de type checkpoint (total 7–15), ≤ 3,5 Mo, sans accumulation ; contre 2 → 77 avant |

Arrêt propre : StopLive en 34–35 s, à 21:57 et 22:49. Reprise : à 22:53, les trois requêtes ont repris avec les mêmes `query_id`, donc les mêmes checkpoints, et de nouveaux `run_id` ; premier contrôle réussi à 23:01:38.

Interfaces, comparées à 22:48 sur la session précédente : Superset affichait exactement `market.live_status` et la publication 40 (bougie 22:42, âge 6,5 min, EN RETARD, aucune prévision valide). Grafana montrait « En retard / heartbeat absent » et la même publication, 22:47:30. Prometheus indiquait un producteur actif et un instantané de 74 s : le retard venait de l'âge des bougies.

## Ce qui reste

- **Cause démontrée** : une bougie arrive à la publication environ 260 s après sa clôture. Comme les publications sont espacées de 60 à 110 s, elle dépasse 300 s entre deux publications dans environ 60 % des contrôles périodiques. Une prévision vaut jusqu'à 300 s après la clôture : elle n'est valide que quelques dizaines de secondes. La libération Spark a supprimé l'accumulation sans réduire ce retard. Le retard n'est donc pas dû aux ressources persistées.
- **Incertain** : pourquoi l'âge à la publication est passé de 224 s (médiane 19:38–21:56) à 253–262 s ce soir. Les durées des étapes Gold n'augmentent pas d'une tranche de 10 min à l'autre, mais elles occupent environ 90 % de chaque tranche.
- **Correction minimale à poursuivre** : réduire le budget de latence. Il se compose du watermark de 2 min, puis d'un cycle Gold d'environ 60 s, dont la prévision RF (20–30 s par lot) et la couverture. Le watermark n'a pas été modifié : le changer demande une décision explicite.
- Non vérifié : une autre machine, une durée de plusieurs heures, et la reprise après expiration de la rétention Kafka.
