# Utilisation locale continue — Asmaa EL RHERARI
Session commencée le 20 décembre 2026 à 12:08 UTC. Branche existante codex/release-rc1 ; base 664332fb0f9896717f97c6c9633850f18a6d6052.

Copie installée de référence : C:\IA-DEV\validation clean\bmi-rc1.
Projet : bmi-rc1-validation-20261220. Grafana 20095, Superset 20096, Kafka 20092.
Aucun entraînement, téléchargement annuel, réinstallation ou extraction du package.
Les trois anciennes piles Binance sont arrêtées seulement après autorisation explicite de l'utilisatrice ; aucun autre projet n'est concerné. Aucun volume supprimé.

## Constats et corrections en cours
- Démonstration déjà active à l'inventaire : ne pas lancer une deuxième collecte. Producteur 12:03:08–12:13:15 UTC : 24 382 livraisons, 0 erreur, 0 message restant ; le traitement aval continuait.
- Convergence du cycle actif : 328,299 s ; RF aval : 119,307 s. Mesures sous charge concurrente, dont l'audit des détecteurs. Ce ne sont pas des performances isolées.
- Le contrôleur retardait la publication d'un cycle terminé pour relancer un second calcul ; correction et tests de la planification.
- Mode Live sans délai automatique et StopLive coopératif ; encore à valider en fonctionnement.
- Inférence RF optionnelle dans le driver streaming, avant l'inférence des détecteurs : mêmes dix features causales, modèle/UID existant, ledger durable et refus des échéances dépassées. Aucun antidatage.
- Évaluation des résultats après écriture des prévisions, avant export du même cycle ; correction du décalage d'un cycle dans la restitution.
- Offsets et durées Spark exportés dans le heartbeat ; chronométrages par étape Gold et publication.
- Superset : bandeau UTC/provenance/dernière publication/limites des panneaux vides. Grafana : statut du producteur et fraîcheur des résultats distincts.
- Tests actuels : 47 principaux + 17 streaming réussis ; pas encore une preuve du fonctionnement prospectif.

## Détecteurs : conclusion de l'audit actuel
L'inférence sur toutes les features réellement reconstruites dans Spark Delta version 0 reproduit exactement les effectifs obtenus par l'audit NumPy : 7 des 8 groupes mensuels/détecteurs divergent des rapports archivés. Cela exclut une cause propre à la reconstruction NumPy pour ces effectifs. Les features de test couvrent 78 830 observations par paire, soit 157 660 au total ; ce holdout est distinct des 157 670 observations du RF.
Les rapports initiaux ne fournissent pas de SHA-256 liant leurs sorties aux bundles. Les fichiers arrivent ensemble dans le commit initial 209dc91 ; cet historique ne permet pas d'établir quelle version exacte a produit les anciens scores.
Conclusion limitée : cohérence actuelle de deux chemins de calcul ; provenance des scores archivés non certifiable. Aucune correction de modèle ou de seuil n'est justifiée par ces seuls écarts. Conservation des références et des résultats actuels séparément. Aucune métrique supervisée d'anomalies.

## Premier essai continu — code initial c299cd1

Producteur démarré le 20 décembre à 12:45:18 UTC, arrêté sur SIGINT normal à 13:04:20 après flush : 42 812 envois, 42 812 livraisons, 0 échec, 0 restant. La collecte a dépassé dix minutes ; les arguments de durée étaient zéro. Aucun entraînement.

Le gate exécuté pendant la collecte à 12:58 échoue : snapshot périmé et, pour chaque paire, absence de bougie/score frais, de prévision recevable et de résultat futur apparié. Les requêtes étaient actives ; cela ne suffisait pas.
Lot Gold 30 : contrôles 77,389 s ; bougies Delta 26,730 s ; contexte 39,493 s ; RF 211,494 s ; features/inférence anomalies 157,156 s ; écritures scores/alertes 160,835 s. Ce lot reprenait quatre bougies anciennes de 12:11–12:12. Le chemin RF a rapporté zéro prévision ; aucun antidatage.
Le lot suivant a encore consommé environ 280 s. Le cycle auxiliaire a pris 494,132 s de convergence, 55,467 s d'évaluation et 86,805 s d'export sous charge concurrente. Aucun de ces chiffres ne décrit un entraînement.

### Échec d'arrêt et récupération ciblée

StopLive a créé sa demande à 12:58:59 mais le producteur a continué ; son heartbeat était figé depuis 12:57:07. La tâche d'arrêt et l'écriture du heartbeat étaient couplées. L'exception interne exacte n'a pas été journalisée par cette version ; une erreur de partage de fichier Windows est un scénario reproduit par les nouveaux tests, pas une erreur historique attestée.
La première tentative de signal a été refusée par notre garde locale : un membre temporaire de console supplémentaire était présent. Aucun signal n'a été envoyé lors de cette tentative.
Après vérification des seuls processus de la console du live de référence, un CTRL+C normal a demandé le flush du producteur. Le contrôleur a terminé en KeyboardInterrupt (échec conservé). Le driver Linux a ensuite confirmé son arrêt normal par le protocole signal-flag-v1 en 40,025 s, checkpoints conservés. Aucun TerminateProcess, arrêt de conteneur de secours ou suppression de données.
Le correctif dissocie le contrôle d'arrêt des erreurs de publication du heartbeat, vérifie aussi la demande dans la boucle de réception et journalise toute erreur inattendue. Deux régressions streaming passent. Il reste à valider StopLive en situation réelle après reprise.

### Cause reproduite : cache Delta mutable

Sur une fixture isolée de huit lignes, le mode persist passe de somme 28 à 36 après append et effectue 17 évaluations, puis 26 après vidage des caches. Le checkpoint local conserve somme 28 et huit évaluations. Ce sont des résultats synthétiques de test, pas des observations Binance.
Les contrôles, le contexte et les features Gold sont désormais matérialisés pour la durée du lot ; les ressources intermédiaires sont libérées à sa fin. La convergence fige aussi ses gagnants, avec les mêmes règles de provenance/priorité et les mêmes lacunes. Un checkpoint local de calcul n'est pas le checkpoint durable de la requête ; les checkpoints de reprise V3 ne sont pas remplacés.
Le chemin RF refuse les lots entièrement expirés avant chargement du modèle et vide seulement la vue active. Le ledger durable et les références restent préservés.
Les actions de comptage redondantes et les MERGE de zéro alerte ont été supprimés sans modifier de seuil ni de filtre.

Vérifications après corrections : 47 tests principaux, 19 streaming, 4 Spark de temporalité, 3 Spark de matérialisation et 5 Spark de convergence réussis. Des ResourceWarning de sockets PySpark sont présents dans les logs de tests, sans échec d'assertion.
Commit local des corrections de reprise : 56210f7. Mesures de cadence et nouvelle validation live encore attendues à cette étape.

## Deuxième essai et arrêt résistant au verrou Windows

Reprise sur les mêmes checkpoints avec 56210f7, producteur 13:23:38–13:41:51 UTC : 111 496 livraisons, 0 échec et 0 restant.
Le test de lecture exclusive du heartbeat a effectivement provoqué PermissionError [WinError 5] dans son remplacement atomique. Le contrôle d'arrêt a continué : demande à 13:41:41.997, flush terminé à 13:41:51, état arrêté confirmé à 13:43:33. StopLive exit 0. Ce verrou de quatre secondes ne modifiait aucun contenu.
Deux observations de 13:25 ont été retrouvées exactement dans Bronze/Silver, leurs bougies Gold et leurs scores (trace corrigée jointe).
Le gate du premier cycle, 13:34:48, échoue encore : fraîcheur des bougies/scores, prévisions courantes et résultats observés jugés périmés. Les premiers résultats appariés incluaient des prévisions du premier essai ; les suivants correspondent bien à 13:31 et 13:33, avec échéances 13:36 et 13:38, observées à 13:41:22. Ne pas confondre ces résultats enregistrés avec des données encore actuelles.
Le registre prouve des prévisions durables avant échéance, mais avec peu de préavis : exemple enregistrée 13:35:13 pour 13:36:00. Ce n'est pas cinq minutes de préavis.
Dernier correctif 9dacada : RF préchargé avant collecte ; export courant par le driver streaming existant ; publication PostgreSQL sans attendre la convergence ; consolidation canonique/évaluation périodique conservée ; gate vérifié sur le snapshot exact publié. Aucun modèle ni seuil modifié.
Vérifications finales : 47 tests principaux, 19 streaming ; 5 tests Spark RF, 3 de matérialisation et 5 de convergence. Les cinq tests RF et les deux traces après reprise ont été exécutés ensemble avant le dernier lancement.
Le dernier lancement continu commence à 13:52:15 UTC. Son acceptation n'est pas annoncée avant mesure et vérification des interfaces.

## Contributions et assistance

Asmaa EL RHERARI : diagnostic Windows/Docker, consolidation de la pile utilisée, corrections de supervision/arrêt, stabilité des lots Delta, chronométrage et publication actuelle, tests et preuves de session. Les modèles et l'architecture d'origine ne lui sont pas réattribués.
Diagnostics, modifications et exécutions ont bénéficié de l'assistance d'outils. L'architecture et la cible métier validées ont été conservées. Aucune nouvelle estimation de qualité ML n'a été inventée ; les quelques résultats live ne mesurent pas une performance générale.
