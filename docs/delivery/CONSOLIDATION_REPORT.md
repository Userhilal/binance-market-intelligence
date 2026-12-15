# Rapport de validation de la consolidation

## Résultats effectivement exécutés dans cette livraison
- Archive originale ouverte ; fichiers historiques, modèles et preuves préservés. Les fichiers de configuration privée `.env` et `.env.backup-before-ws-fix` sont volontairement exclus. Les anciens instantanés runtime et le backfill livré sont déplacés sous `evidence/prior_runtime/`. Le paquet Phase 4/5 dupliqué est archivé sous `evidence/legacy_phase4_phase5_package/`.
- Compilation des fichiers Python réussie.
- 28 tests unitaires principaux + 13 tests streaming réussis (41 au total). Les petits jeux de valeurs dans les tests unitaires ne sont pas des données de marché livrées ou affichées.
- Vérification historique indépendante : les 24 paires ZIP/CSV, 525 600 minutes par paire, profils, recalcul des 21 variables, nullités, splits, 61 exclusions de chauffe par paire, règle et 300 événements classés rapprochés des sources réelles : PASS. Ce vérificateur ne réexécute pas Spark et ne valide pas les modèles sans l'option `--models`.
- Vérification de l'intégrité logique des preuves archivées : PASS (1 144 bougies, 62 scores, 6 alertes, 1 000 lignes de holdout dont 990 issues recalculables, 24 prévisions de rejeu). Ces preuves couvrent des intervalles distincts ; ce ne sont pas des observations live actuelles ni un seul rejeu joint de bout en bout.
- YAML des trois Compose analysable. Cela ne valide pas les services, les images ou leurs connexions.

## Échecs et limites réels
- Docker, PySpark, Delta et Kafka non disponibles ici ; installation des dépendances manquantes impossible (index de paquets sans distributions disponibles). Aucun lancement de la nouvelle chaîne sur Windows/Docker n'a été effectué.
- Le test des modèles archivés, tenté avec scikit-learn 1.8.0, échoue sur le taux d'alertes K-Means BTC en octobre 2026. La version d'origine est 1.7.1, qui ne pouvait pas être installée ici. La correction impose 1.7.1 avant chargement. On ne peut pas conclure que la version est l'unique cause ; refaire la vérification complète sous la bonne version. Ne pas modifier les scores pour les faire correspondre.
- Les appels à `data-api.binance.vision` échouent sur la résolution DNS dans cet environnement. Aucun flux live nouveau ni nouvelle bougie récupérée.
- Le gate live échoue à juste titre : aucun `monitoring/snapshot.json` opérationnel n'a été généré. Il ne doit pas être rempli avec une ancienne preuve.
- Le RF archivé a un ancien rapport sans UID ; le restore lit l'UID du modèle et documente explicitement que l'association n'est pas une nouvelle validation. Le nouveau train et le holdout Spark restent à exécuter. Les différences de métriques AUC archivées/binnées sont distinguées des métriques full-curve, sans les remplacer par des valeurs supposées.
- Le Compose Superset, son SQL de publication et les nouveaux jobs Spark ont été inspectés et compilés/analysés mais pas démarrés. Configuration initiale du dataset Superset et validation UI restantes.
- Un timeout PySpark de 15 est exprimé en secondes : la ligne `awaitAnyTermination(15)` est correcte et a été conservée.
- Les volumes Docker nommés, tables opérationnelles et checkpoints existant sur le PC Windows ne figurent pas dans le ZIP original ; ils ne peuvent pas être reconstruits à l'identique à partir des journaux. La livraison inclut les sources, modèles et données effectivement transmis et une procédure pour régénérer les tables à partir des données officielles. Ne pas supprimer les volumes locaux.

## Conclusion
Corrections de code intégrées et audit hors ligne réussi, **pas de certification end-to-end live**. Exécuter START_HERE.md dans l'ordre et ne déclarer la Phase 9 acceptée qu'après vérification des deux marchés, des modèles, du holdout, de la convergence, des prédictions non expirées, des résultats observés et des tableaux réels. Les journaux de cette consolidation sont dans `evidence/consolidation_validation/`.
