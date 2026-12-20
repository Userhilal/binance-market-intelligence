# Validation locale — état au dernier redémarrage

Référence installée : C:\IA-DEV\validation clean\bmi-rc1 ; projet bmi-rc1-validation-20261220.
[Guide local](../../../delivery/LOCAL_USAGE.md) — [journal et limites](SESSION.md).

| Composant | Preuve réelle | État |
|---|---|---|
| WebSocket BTC/ETH et Kafka | 42 812 puis 111 496 livraisons, flush sans échec | Fonctionnement observé ; nouvelle session continue démarrée |
| Spark/Delta V3 | Traces exactes des deux paires, mêmes checkpoints ; cache concurrent reproduit et corrigé | Traité réellement ; dernier cycle à observer |
| Détecteurs IF/KMeans/Z | Bundles de confiance et 17 entrées ; scores des deux traces | Inférence vérifiée ; références archivées divergentes 7/8 groupes |
| RF Spark MLlib return-1pct | Modèle existant UID vérifié ; cinq tests de temporalité, registres réels | Prévisions enregistrées ; délai de préavis encore limité dans les essais précédents |
| Convergence canonique | Cinq tests, provenance/priorités/lacunes conservées | Vérifiée sur fixtures ; exécution réelle chronométrée |
| Superset/PostgreSQL | Publication réelle existante, nouvelles publications issues du Gold | Dernier rendu/actualisation à vérifier dans cette session finale |
| Grafana/Prometheus | Heure UTC, heartbeat, fraîcheur distincte de l'activité | API vérifiée ; dernier rendu à vérifier |
| Arrêt et reprise | StopLive exit 0 malgré WinError 5 simulé par verrou réel ; aucun volume supprimé | Test réussi sur le protocole conservé |

La conformité complète n'est pas acquise : dernier gate observé en échec et concordance des scores historiques non certifiable sans les sorties originales ayant produit les rapports. Le résultat final horodaté et les captures complèteront ce bilan ; un service HTTP ou une requête active ne suffit pas à déclarer le live accepté.

Ressources inchangées : Docker 7,76 Gio/3 CPU sur hôte 24 Go/quatre processeurs logiques. Les trois anciennes piles autorisées sont arrêtées ; volumes conservés ; aucun autre projet arrêté. Aucun réentraînement, aucune extraction ou reconstruction annuelle.

Commits locaux : 7d9913f, c299cd1, 56210f7, 9dacada. Aucun push ni merge pendant cette session ; main et les références antérieures sont préservés.
