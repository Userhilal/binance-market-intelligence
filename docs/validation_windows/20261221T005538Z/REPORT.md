# Retard des prévisions : localisation et correction ciblée — 21 décembre 2026

PC d'Asmaa, pile `bmi-rc1-validation-20261220`, branche `asmaa/release-v1`. Corrections locales, ni poussées ni fusionnées. Heures UTC. **Le live n'est pas stabilisé : l'objectif de fraîcheur reste manqué.**

## 1. Où part le temps (session précédente, 23:01–23:40, 85 bougies)

Chaque bougie publiée est suivie depuis sa clôture jusqu'à sa publication dans PostgreSQL (`diagnostics/decompose_candle_latency.py`). Les valeurs sont des médianes.

| Segment | Nature | Médiane |
|---|---|---|
| Watermark | attente imposée | 120 s |
| De la fin du watermark au début du lot Gold émetteur | Kafka → Bronze → Silver, puis lot Gold suivant | 88 s |
| Lot Gold émetteur | calcul | 51 s |
| Export CSV et publication PostgreSQL | publication | 3 s |
| **Âge à la publication** | | **260 s** |

Détails mesurés :
- **Amont** : Gold voit les trades 109 s en médiane après leur exécution. Lots Silver : 23,5 s en médiane (max 53 s) ; lots Bronze : 10,5 s (max 55 s). Source : `health-samples-before.jsonl`.
- **Lot Gold** : la branche prévision prend environ 26 s. L'inférence RF n'en représente que 1 à 1,5 s, et le modèle est réutilisé entre les lots (chargement 0 s). Le reste vient du ledger Delta : MERGE, UPDATE `recorded_at`, relecture complète d'une table de 629 petits fichiers, puis l'instantané. Les autres étapes : couverture 6 s, écriture des bougies 6 s, anomalies 6 s. L'évaluation des échéances prend 18 s, après publication, mais retarde le lot suivant.
- **Effet double** : le watermark n'avance qu'à la fin d'un lot Gold, et la bougie sort au lot suivant. Le cycle Gold compte donc deux fois.
- **CPU** : Spark tournait en `local[2]` (2 emplacements de tâche) à 200 % de CPU en médiane, alors que son conteneur a droit à 3 CPU.
- **Dashboards** : ils ne sont pas en cause (3 s).

## 2. Corrections

1. Le MERGE et la relecture du ledger sont bornés sur `open_time`, ce qui permet à Delta d'ignorer les anciens fichiers grâce à ses statistiques. Le résultat est identique, car toute prévision non expirée a `open_time` > enregistrement − 6 min. Les tests Spark synthétiques passent (5/5). Ledger réel après le live : 778 lignes, 0 clé en double.
2. Le driver de streaming passe en `local[3]`, pour utiliser les 3 CPU déjà attribués au conteneur. Les jobs batch restent en `local[2]`.

Le watermark, la cible, les modèles, les seuils, les contrôles et les horodatages ne sont pas modifiés.

## 3. Résultat (session `20261221T005538Z`, régime établi 01:12:14–01:47:42, dashboard Superset ouvert)

BTC et ETH ont des valeurs identiques : les deux paires sont publiées par le même lot.

| Mesure | Avant (23:01–23:40) | Après (01:12–01:47) |
|---|---|---|
| Publications ; intervalle médian / p95 / max | 31 ; 70 / 93 / 113 s | 32 ; 66 / 86 / 93 s |
| Âge des bougies à la publication (médiane / p95 / max) | 262 / 290 / 296 s | 255 / 288 / 295 s |
| Âge aux contrôles périodiques (médiane / p95 / max) | 310 / 334 / 369 s | 300 / 330 / 360 s |
| Préavis à l'enregistrement (médiane / p95 / max) | 56 / 87 / 102 s | 72 / 104 / 116 s |
| Sans prévision valide, à la seconde | 1 178 s sur 2 186 (54 %), 30 périodes, la plus longue 80 s | 892 s sur 2 128 (42 %), 28 périodes, la plus longue 64 s |
| Contrôles après publication | 31 réussis / 0 échec | 31 réussis / 0 échec |
| Contrôles périodiques | 15 réussis / 23 échecs | 17 réussis / 18 échecs |
| RDD persistés (checkpoint ; total) | 0–4 ; 7–15 | 0–4 ; 10–14, sans accumulation |
| CPU Spark (médiane / p90) | 200 % / 266 % | 229 % / 282 % sur 300 % |

Résolution : les périodes sans prévision valide sont calculées à la seconde à partir des horodatages de publication. Il faut y ajouter jusqu'à 30 s d'actualisation du dashboard. Les contrôles périodiques, un par minute, ne donnent qu'un comptage. Les causes d'échec sont toujours les mêmes : bougie de plus de 5 min, score de plus de 5 min, prévision expirée.

Les périodes commencent à chaque minute pleine (01:13:00, 01:14:00, …). C'est attendu : la prévision d'une bougie expire 300 s après sa clôture, et la suivante n'est publiée que 255 s en médiane après la sienne.

## 4. Contrainte démontrée

Pour qu'une prévision reste toujours valide, il faut publier chaque bougie en **240 s au plus** : 300 s moins la minute entre deux bougies, avant même toute gigue.

- La mesure donne 255 s en médiane : 120 s de watermark plus environ 135 s de traitement.
- Spark utilise déjà 229 % de CPU en médiane et 282 % au p90, sur 300 %, avec 3,4 Gio de mémoire sur 4. Le traitement est donc proche de la limite du PC.
- Le seul terme qui soit une attente et non du calcul est le watermark : 47 % de l'âge.

## 5. Le watermark : compromis et expérience préparée

**Ce qu'il protège** : un trade dont l'horodatage est antérieur de plus de 120 s au maximum déjà vu est ignoré. Si on réduit cette marge, les bougies sortent plus tôt, mais des trades tardifs pourraient être exclus d'une bougie.

**Mesure** (`diagnostics/measure_event_lateness.py`, en lecture seule, live arrêté) : sur 8 h (17:56–01:48), 1 486 492 trades. **Aucun** n'est arrivé plus de 35 ms après le maximum des lots Silver précédents (p99,9 : 0 s ; max : 0,035 s). Le WebSocket Binance livre dans l'ordre.

Non mesuré : une reconnexion avec arriéré Kafka, un incident réseau chez Binance, ou un déséquilibre entre partitions. Si un trade était exclu, le contrôle de continuité des `trade_id` rejetterait la bougie : elle serait mise en quarantaine, pas faussée en silence.

**Effet attendu**, à vérifier : un watermark de 30 s gagnerait environ 90 s, pour un âge d'environ 165 s, nettement sous les 240 s.

**Expérience préparée, non lancée** : `diagnostics/watermark_experiment.py run --delay "30 seconds"`. Elle a son propre topic Kafka d'entrée et d'alertes, ses propres tables et checkpoints sous `lakehouse/experiments/wm-30s/`, et son propre producteur, avec ses fichiers de santé et d'arrêt. Elle n'utilise ni prévision RF (les chemins du ledger sont fixes) ni instantané des tableaux de bord. Elle refuse de démarrer si Live tourne.

Témoin mesuré avec le même script (`measure --control`) : une bougie du live est commitée dans Gold 235 s après sa clôture (médiane ; p95 407 s ; 78 bougies, 01:12–01:47).

## Non vérifié

- L'expérience de watermark elle-même. Elle demande d'arrêter le live environ 45 min et une décision sur le délai.
- Une durée de plusieurs heures, une autre machine.
- L'effet séparé de chacune des deux corrections : elles ont été appliquées ensemble, et seules les durées par étape permettent de les distinguer.
