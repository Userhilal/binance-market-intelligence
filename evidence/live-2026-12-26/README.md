# Validation en direct du 26 décembre 2026

Transactions reçues du WebSocket Binance Spot sur un PC Windows, sans donnée fictive. [validation.json](validation.json) a été produit par `tests/verify_live_stream.py` à 22:07 UTC, pendant que le flux tournait.

| Contrôle | Résultat |
|---|---|
| Transactions Bronze | 433 410, 0 invalide |
| Transactions Silver | 419 617, 0 doublon |
| Dont récupérées auprès de Binance après une coupure | 849 |
| Bougies identiques aux bougies officielles | 469 sur 469 |
| Scores d'anomalie | 270 |
| Alertes enregistrées et retrouvées dans Kafka | 5 sur 5 |

Silver était en cours de traitement pendant ce contrôle, d'où l'écart entre les deux totaux. Une fois à jour, les deux couches contenaient exactement les mêmes 416 903 transactions antérieures à 21:56 UTC.

## Alertes

| Marché | Minute UTC | Transactions | Détecteur | Sévérité | Publiée dans Kafka |
|---|---|---:|---|---|---|
| ETHUSDT | 21:19 | 1 463 | RULE | HIGH | 21:22:55 |
| BTCUSDT | 21:21 | 4 133 | RULE | HIGH | 21:24:52 |
| ETHUSDT | 21:21 | 1 796 | RULE | HIGH | 21:24:52 |
| BTCUSDT | 21:29 | 6 069 | RULE | HIGH | 21:33:20 |
| ETHUSDT | 21:29 | 5 379 | RULE | HIGH | 21:33:20 |

La première, `ETHUSDT_202612262119`, a suivi toute la chaîne : règle statistique, table Gold, Kafka, puis indicateur Prometheus à 1 pour ETHUSDT de 21:23:16 à 21:24:16 UTC. Une alerte signale une activité inhabituelle ; ce n'est pas un conseil d'achat ou de vente.

## Limites

- Trou réel de 18:11 à 18:41 UTC : le PC était en veille. Il n'a pas été comblé et 6 minutes partielles ont été écartées.
- Spark a manqué de mémoire à 20:56 UTC et a redémarré seul, sans perte ni doublon.
- Le rafraîchissement de Grafana s'est arrêté à 22:14 UTC, après un blocage du PC de près de trois minutes. Les délais de Spark ont été allongés et la boucle redémarre désormais seule. La collecte et les scores ont continué.
- Seule la règle statistique a déclenché ces alertes. Isolation Forest et K-Means ont noté chaque minute sans dépasser leur seuil.
- L'essai a duré quelques heures ; il ne prouve pas la stabilité sur plusieurs jours.
