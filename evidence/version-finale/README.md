# Preuves de la version finale

Exécution du 27 décembre 2026 avec `delivery.ps1`, données réelles de Binance, heures en UTC. Lecture guidée : [matrice de validation](../../docs/VALIDATION_FINALE.md).

| Fichier | Produit par | Ce qu’il montre |
|---|---|---|
| [trace-bout-en-bout.json](trace-bout-en-bout.json) | `diagnostics/trace_end_to_end.py` | 1 178 transactions suivies du WebSocket aux tableaux de bord |
| [continuite-apres-coupure-kafka.json](continuite-apres-coupure-kafka.json) | `diagnostics/check_continuity.py` | Aucune perte ni doublon après 142 s de Kafka gelé |
| [continuite-apres-reprise.json](continuite-apres-reprise.json) | Même script | Aucune perte ni doublon après un arrêt de 4 min 39 s |
| [continuite-finale.json](continuite-finale.json) | Même script | Bilan après deux arrêts et une coupure de Kafka |
| [verify.json](verify.json) | `delivery.ps1 -Action Verify` | Session jugée réussie, contrôles comptés un par un |
| [controles-qualite.json](controles-qualite.json) | `delivery.ps1 -Action Install` | Les 12 contrôles de l’historique et les 21 variables |
| [superset-vue-ensemble.jpg](superset-vue-ensemble.jpg) | Capture en direct, 21:29 | Cartes, état, prix et volumes |
| [superset-analyse-detaillee.jpg](superset-analyse-detaillee.jpg) | Capture en direct, 21:30 | Chandeliers avec la vraie anomalie de 21:22, scores et seuils |
| [superset-risque-alertes.jpg](superset-risque-alertes.jpg) | Capture en direct, 21:30 | Risque à cinq minutes, transactions, alerte détaillée |
| [grafana-etat-coupure-kafka.jpg](grafana-etat-coupure-kafka.jpg) | Capture en direct, 21:29 | La coupure de Kafka, le rattrapage et les 4 703 renvois |
| [superset-filtre-eth.jpg](superset-filtre-eth.jpg) | Capture en direct, 22:03 | Le filtre appliqué à ETH |
| [grafana-une-heure.jpg](grafana-une-heure.jpg) | Capture en direct, 22:02 | Une heure complète, arrêts et coupure compris |

Les captures ne montrent aucune donnée simulée.
