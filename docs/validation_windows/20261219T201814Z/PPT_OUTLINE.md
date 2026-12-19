# Trame PPT — messages et preuves à montrer

| Diapositive | Message et chiffres vérifiés | Preuve / précaution orale |
|---|---|---|
| 1. Problématique | Observer des anomalies et classifier un mouvement futur sur BTC/ETH Spot | Alertes informatives, aucun ordre de trading |
| 2. Architecture validée | Vision + WebSocket → Python/Kafka → Spark → Delta Bronze/Silver/Gold → ML → restitution | Reprendre le schéma validé ; Superset passe par PostgreSQL, Grafana par Prometheus |
| 3. Corpus réel | 24 archives, 1051200 minutes, déc. 2025–nov. 2026 ; 525600 par paire | historical-audit.json ; ne pas annoncer 2024 |
| 4. Qualité et causalité | 21 variables ; 17 entrées détecteurs ; 10 RF ; 61 observations de chauffe par paire | Parité actuelle : 119 lignes scorables par paire, écart maximal 0 ; fixtures séparées du marché |
| 5. Détection d'anomalies | IF, K-Means et règles complémentaires ; références mensuelles non reproduites | bundle-drift.json : 134 contre 124 pour K-Means BTC octobre ; aucun seuil modifié |
| 6. Contrat supervisé | y=1 si abs(close[t+5]/close[t]-1) >= 1 %, avec cinq minutes réelles | TARGET_DECISION.md ; décisions et échéances basées sur des clôtures ; sorties p90 conservées séparément |
| 7. Protocole RF | Train/val/test chronologiques purgés ; source Delta v0 ; fit 148012 lignes, 292 positives | rf-pre-fit-audit.json ; seuil de probabilité choisi sur validation ; test indépendant |
| 8. Résultats RF | Test 157670 lignes, 387 positives ; précision 5,13 %, rappel 20,67 %, F1 0,0822 | RF_EVALUATION.md ; PR-AUC RF 0,0269 < baseline 0,0336 : ne pas annoncer une supériorité globale |
| 9. Reproductibilité modèle | PipelineModel.load réussi, 157670 clés, zéro désaccord de prédiction | UID PipelineModel_07478c8b4a6e ; rapport de rechargement et sauvegarde complète locale |
| 10. Live et reprise | 122701 trades ; 54 bougies et scores par paire ; 1 alerte transportée après rattrapage, checkpoints préservés | LIVE_VALIDATION.md : montrer les compteurs finaux, les query IDs conservés/run IDs nouveaux et l'arrêt normal ; aucun rejeu revendiqué |
| 11. Restitution réelle | PostgreSQL persistant, rôle lecteur, huit graphiques ; 4324 mesures étiquetées, dont 324 live ; risque sans résultats | captures/superset-market.jpg, grafana-current-health.jpg ; panneaux de risque vides si non admissibles, pas de snapshot ancien |
| 12. Bilan et contribution | Corrections Windows ciblées et preuves traçables ; limites scientifiques et opérationnelles ouvertes | Commits locaux Asmaa, CONTRIBUTIONS.md, gate live final ; assistance Codex déclarée |

Les captures sont des observations datées, pas des écrans garantis à jour au moment de la soutenance. Préparer la démonstration avec RUNBOOK.md et DEMO.md. Ajouter les derniers chiffres de LIVE_VALIDATION.md après lecture, sans additionner des échantillons de nature différente.

Questions à préparer : pourquoi l'accuracy est trompeuse ici ; différence anomalie/label RF ; pourquoi une bougie REST n'est pas un trade WebSocket ; cinq minutes de cible vs temps restant après calcul ; pourquoi un checkpoint ne prouve pas un exactly-once global ; pourquoi conserver un test en échec protège l'évaluation scientifique.

À annoncer explicitement : 51 tests Python et 9 tests Spark passent ; le contrôle historique des bundles échoue et le gate live de fraîcheur/forecast n’est pas passé. L’alerte BTC 22:01 calculée en rattrapage n’est pas une démonstration de faible latence. Les 4324 mesures SQL ne sont pas 4324 trades.
