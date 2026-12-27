# Limites connues

Version du 27 décembre 2026 (21 variables, modèles `return-1pct-v2`). Les résultats positifs sont dans [VALIDATION_FINALE.md](../docs/VALIDATION_FINALE.md) ; cette page ne liste que ce qui reste limité.

## Modèles

- **Risque à cinq minutes : beaucoup de fausses alertes.** Sur le test, 387 minutes positives sur 157 670. Précision 5,0 %, rappel 23,0 %, F1 0,082. Une simple règle de volatilité récente obtient une PR-AUC équivalente (0,034). Le modèle classe les minutes selon leur risque ; il n’annonce pas un mouvement de façon fiable.
- **Le modèle précédent (10 variables) faisait moins bien que cette règle simple** sur une période indépendante, du 1er au 19 décembre 2026 ([rapport](../docs/experiments/rf-all-positives-20261220.json)). Cette comparaison n’a pas été refaite avec le modèle actuel.
- **Probabilités non calibrées.** Elles servent à classer et à comparer au seuil, pas à lire « x chances sur cent ».
- **Détecteurs d’anomalies : aucune étiquette humaine.** Accuracy, précision, rappel et F1 sont mesurés contre une référence de marché (amplitude de la minute au-delà du 99,5e percentile de l’entraînement).
- **Entraînement des détecteurs non reproductible à l’identique** : Spark tire l’échantillon sans ordre garanti. Les modèles livrés sont figés et contrôlés par SHA-256. Le Random Forest, lui, utilise un tirage déterministe.
- **Coupure entraînement / validation** : le 14 août 2026 à 12:00, soit 70,3 % des lignes au lieu de 70 % exactement. Sans effet sur l’ordre du temps ni sur l’étanchéité des périodes.
- **Dérive et performance en direct** : affichées à partir de 100 observations, donc après plus d’une heure et demie de collecte, et vraiment parlantes après 24 heures.

## Temps réel

- **Une prévision arrive environ 2 min 40 après la clôture de la minute**, dont deux minutes d’attente volontaire des transactions en retard. Il reste donc environ deux minutes de préavis sur cinq.
- **Un second calcul Spark à côté du direct le ralentit.** Mesuré le 27 décembre avec trois suites de tests lancées pendant la collecte : aucune transaction perdue, mais des prévisions publiées trop tard pendant plusieurs minutes (4 contrôles périodiques en échec sur 15), puis retour à la normale environ deux minutes après la fin des tests. Les tableaux affichaient bien « EN RETARD ». Ne rien lancer de lourd pendant la démonstration.
- **La veille du PC arrête la collecte.** Au retour, le producteur rattrape jusqu’à 100 000 transactions par marché. Au-delà, le trou reste visible et n’est jamais comblé par une estimation.
- **Une coupure de Spark plus longue que la conservation de Kafka** (24 heures, 1 Gio par partition) n’a pas été testée.
- **Alertes Kafka livrées au moins une fois.** Après une reprise, une alerte peut être réémise avec le même `alert_id` : un consommateur doit dédoublonner sur cette clé. Dans Delta, Silver et Gold restent uniques.
- **Un seul PC** : un broker Kafka, un nœud Spark, aucune haute disponibilité.

## Installation

- Testée sur un seul PC (24 Go, 3 processeurs et 7,8 Gio pour Docker). L’essai sur une autre machine reste à faire ([checklist](HIND_CHECKLIST.md)).
- Durée d’observation de la version finale : quelques heures, pas plusieurs jours.

## Tableaux de bord

- Superset 4.1 affiche les nombres des axes au format anglais (`49,800`) et quelques libellés non traduits (« More filters »).
- Grafana garde quelques libellés anglais (« Last 1 hour », « Refresh »).

Aucun ordre de trading n’est passé et aucune donnée n’est inventée : une valeur absente reste affichée comme absente.
