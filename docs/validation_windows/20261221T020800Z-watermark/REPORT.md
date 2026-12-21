# Expérience isolée : watermark de 30 s contre 2 min — 21 décembre 2026

Conclusion **bornée** : 15 minutes de régime établi seulement, sur une seule machine. **La configuration active reste le watermark de 2 min.**

## Protocole

1. Le live de référence a été arrêté par StopLive en 36 s, données et checkpoints conservés. Une seule application Spark a tourné à la fois.
2. **Live isolé à 30 s** : `diagnostics/watermark_experiment.py live --delay "30 seconds" --seconds 1500`, de 02:08 à 02:38 UTC.
   - Isolation : son propre topic Kafka, ses propres tables Bronze/Silver/Gold, ledger, résultats et checkpoints sous `lakehouse/experiments/wm-30s/`, son propre instantané et ses propres fichiers de santé.
   - Conservé : les modèles, la cible return-1pct, les seuils et les contrôles d'acceptation.
3. **Rejeu des mêmes trades à 2 min** : le topic enregistré à l'étape 2 est relu avec `--available-now`, sans prévision, dans `lakehouse/experiments/replay-wm-2m-of-wm-30s/`.
4. **Comparaison** : la vérité Silver (trades par minute) est confrontée aux bougies Gold de chaque exécution, puis les bougies et les scores sont comparés clé par clé.

## Résultats sur les mêmes trades (140 522 trades, 48 minutes-paires)

| Mesure | 30 s | 2 min (rejeu) |
|---|---|---|
| Trades écartés des bougies | 0 | 0 |
| Bougies incomplètes | 0 | 0 |
| Bougies manquantes | 0 | 4 (les 2 dernières minutes par paire, jamais clôturées faute de trades postérieurs : effet de fin de rejeu, pas une perte) |
| Open / high / low / close / nombre de trades | identiques sur les 44 bougies communes | |
| Volumes, VWAP, scores dérivés | écart relatif max 5·10⁻¹³ (ordre de sommation des flottants) | |
| Score Isolation Forest, score de règle, 4 indicateurs d'alerte | identiques | |

Au départ, on ne pouvait mesurer de trades tardifs que par l'effet du watermark sur les bougies : il y en a 0. Sur 8 h de live (1 486 492 trades), aucun trade n'est arrivé plus de 35 ms après le maximum déjà vu (`diagnostics/measure_event_lateness.py`).

## Délai et validité (périodes différentes : à lire avec prudence)

| Mesure (BTC = ETH) | Référence 2 min, 01:12–01:47 | Expérience 30 s, 02:17–02:33 |
|---|---|---|
| Âge à la publication (médiane / max) | 255 / 295 s | 96 / 102 s |
| Intervalle entre publications (médiane / max) | 66 / 93 s | 57 / 87 s |
| Préavis à l'enregistrement (médiane) | 72 s | 217 s |
| Sans prévision valide, à la seconde | 892 s sur 2 128 (42 %), 28 périodes | aucune absence détectée lors des contrôles (0 s sur 894) |
| Contrôles périodiques réussis | 17 / 35 | 16 / 16 |
| Contrôles après publication réussis | 31 / 31 | 16 / 16 |
| Calcul du lot Gold (médiane) | 54 s | 24 s |
| CPU Spark (médiane / p90) | 229 / 282 % | 138 / 238 % |
| Mémoire Spark | 3,4 Gio | de 2,1 à 3,2 Gio |
| RDD checkpoint persistés | 0–4 | 0–4 |

Pour distinguer les effets :
- **Le watermark seul** retire 90 s d'attente imposée (120 → 30 s).
- **Le reste du gain** vient de tables neuves et petites (calcul Gold de 24 s au lieu de 54 s), d'une autre période et de l'absence de publication PostgreSQL dans l'expérience (environ 3 s dans la référence).
- **Le ledger borné et `local[3]`** étaient actifs dans les deux exécutions. Leur effet propre a été mesuré auparavant : 54 % → 42 % de temps sans prévision valide ([rapport](../20261221T005538Z/REPORT.md)).

## Compromis et décision

Un watermark plus court publie plus tôt. En contrepartie, tout trade arrivé plus de 30 s après le maximum déjà vu serait exclu de sa bougie. Il n'en a été observé aucun, mais une reconnexion avec arriéré n'a pas été testée. Si cela arrivait, le contrôle de continuité des `trade_id` mettrait la bougie en quarantaine, sans la fausser.

Le changement n'est pas appliqué au live : 15 minutes ne démontrent pas une stabilité continue, et les checkpoints existants ont été créés avec 2 min. Pour l'appliquer plus tard, il faudrait de nouveaux checkpoints Gold et une observation de plusieurs heures.

Données de l'expérience conservées : `lakehouse/experiments/` et `.delivery/experiments/` (non versionnés).
