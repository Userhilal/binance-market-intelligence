# Scénario de démonstration reproductible

1. Montrer branche, commit et identité dans environment.json. Présenter l’architecture validée sans changer les technologies.
2. Présenter l’audit des 24 archives officielles : 525 600 minutes par paire, période décembre 2025–novembre 2026. Expliquer l’écart avec la date 2024 du schéma initial.
3. Montrer les tests actuels et les tests Spark exécutés, en distinguant les fixtures de test des transactions réelles.
4. Montrer producer-200.txt et kafka-readback.json : transactions WebSocket effectivement publiées, flush terminé et lecture Kafka indépendante. Cette étape seule ne prouve pas les couches Delta.
5. Pour le live complet, suivre RUNBOOK.md ; montrer les trois requêtes Spark actives, les couches Delta, les bougies clôturées des deux paires, les scores, la quarantaine et les checkpoints. Relever les chiffres présents, sans remplir les cases manquantes.
6. Montrer un arrêt et une reprise avec les mêmes checkpoints, puis la vérification de l’unicité et des offsets. Une simple recréation de conteneur n’est pas cette preuve.
7. Présenter la cible RF approuvée et, uniquement si effectivement exécutés, le chargement du modèle, son UID, les effectifs positifs, les résultats du holdout et le baseline du même holdout. Ne pas réattribuer les métriques realized-p90.
8. Montrer Grafana/Superset uniquement si services et publication actuelle ont été vérifiés. Une disponibilité HTTP ne prouve pas que les panneaux contiennent des résultats frais.
9. Terminer par les limites exactes et les tâches non exécutées. Les alertes sont informatives ; aucun ordre de trading n’est émis.

Une absence d’alertes est un résultat recevable. Ne changer ni les seuils d’anomalies ni la cible de 1 % pour rendre la démonstration spectaculaire. Une prédiction doit être persistée avant son échéance, puis rapprochée de cinq minutes consécutives clôturées.
