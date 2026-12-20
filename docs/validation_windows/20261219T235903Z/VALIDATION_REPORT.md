# Validation de livraison Windows — clone propre RC1

Candidate de revue pour Hind. **Acceptation live complète non obtenue. Aucune fusion ni étiquette finale.** Installation, collecte, drain, contrôles persistés, restitution, arrêt et reprise sont exécutés. La commande finale Verify est également terminée : vérificateur persisté 0, VERIFY_EXIT=2 pour le gate non satisfait.

## État vérifié

| Composant | Implémentation / preuve | Résultat |
|---|---|---|
| Code et dépendances | Branche `codex/release-rc1`, images par digest, locks Python exacts | Versionnés |
| Package réel | `delivery/artifacts/bmi-rc1-data-models.zip`, manifeste par fichier | 68 351 541 octets, 81 fichiers vérifiés |
| Clone propre | `clone-initial.json`, `github-clone.json` | Git local sans copie de fichiers cachés puis récupération indépendante GitHub |
| Runtime | `clean-clone/runtime-driver-workers.txt` | Driver et workers Spark 4 / Delta 4, deux bundles chargés avec 17 entrées |
| Historique Vision | `clean-clone/historical-build.txt`, `feature_audit.json` | 1 051 200 lignes, 525 600 par paire ; 21 variables |
| RF return-1pct | `clean-clone/import.json`, `holdout.json` | UID PipelineModel_07478c8b4a6e ; chargement réel ; 157 670 lignes test, 0 désaccord, erreur maximale 0 |
| Trades WebSocket | Journal producteur de la démo | 54 717 livrés sur deux collectes (45 955 + 8 762), 0 échec, 0 restant ; 600 s puis 180 s configurées |
| Delta streaming | Vérificateur persisté terminé avec code 0 | 54 717 lignes Bronze/Silver ; 9 bougies et 9 scores par paire ; 0 doublon Silver/Gold ; parité officielle 18/18 |
| Prévisions à échéance | Gate du 20 décembre 03:31 UTC | Échec ; inférences trop tardives refusées, aucun forecast ni outcome live apparié |
| Restitution | APIs HTTP 200, huit graphiques Superset ; publication PostgreSQL | Première publication réelle : 4 042 mesures ; pas de snapshot archivé importé |
| Arrêt / reprise | Stop normal observé : 72,058 s ; drain avec checkpoints conservés | Reprise réelle 180 s terminée ; trois query_id conservés, trois run_id renouvelés ; contrôles persistés réussis |

## Reproductibilité et isolation

Clone de validation : `C:\IA-DEV\validation clean\bmi-rc1`, contenant un espace. Projet **bmi-rc1-validation-20261220**, ports 20092…20096, volumes neufs propres à ce projet. Le clone initial ne contenait ni `.env`, `.venv`, `.delivery`, données brutes locales ni `monitoring/snapshot.json`. Aucune copie du répertoire de travail initial n’a servi à ce clone Git `--no-local`.

Un second clone a été récupéré directement sur GitHub au commit `4eeb92cea3455f551ba3a3ba28b5b1c918d3bb8d` : état propre, même package, 81 membres vérifiés et 40 tests principaux réussis. Le premier clone a ensuite reçu les corrections par avance rapide ; les commits et commandes sont conservés dans les preuves.

Installation réussie de 00:03 à 00:19 UTC le 20 décembre : runtime neuf, historique reconstruit en environ 6 minutes, import RF puis rejeu complet du holdout en environ 2 min 14. Pas de réentraînement. L’installation a arrêté Kafka et Spark normalement ; la reprise à 03:01 n’a ni réinstallé ni réextrait le package.

SHA-256 du package : `e6b2673efdbecfc92174cc70990f0b21ab86b47eecad49cbc2ac79787cd4653f`.

## Tests et corrections démontrées

- 40 tests principaux et 17 tests streaming réussis dans le venv du clone propre.
- 5 tests Spark de convergence réussis ; avant correction, le nouveau test de remplacement du fichier REST échouait avec `101.0 != 100.0`.
- Extraction du modèle sur chemin Windows long : blocage réel reproduit, correction par chemins étendus ; chargement réel du RF ensuite réussi.
- Healthcheck Kafka : ancien code 0 avec `DisconnectException` sur le port externe. Sonde corrigée sur le listener interne et testée avec un résultat vide et code 0 après démarrage.
- Contrat d’acceptation aligné sur la cible `return-1pct` approuvée ; expérience realized-p90 conservée séparément. Le statut du gate local est distingué de la validation globale encore attendue de Hind.

## Lecture correcte des résultats live

Le producteur a démarré à 03:13:37 UTC et terminé à 03:23:46 UTC : 609 secondes entre ces horodatages de journal, environ 75,46 livraisons/s ; durée configurée 600 s. Le démarrage Maven/Spark et les contrôles après collecte ne font pas partie de ces dix minutes.

Le gate du 20 décembre à 03:31:06 UTC était exécuté avec trois requêtes actives et un snapshot récent. Les huit erreurs concernent la fraîcheur des bougies/scores et l’absence de prévisions/outcomes pour BTCUSDT et ETHUSDT. Ne pas attribuer cet échec à un modèle RF absent : son chargement et son holdout sont vérifiés. La cause observée est le retard des traitements par rapport à la fenêtre de prévision ; l’origine détaillée des coûts reste à profiler.

Les compteurs Spark de `foreachBatch` peuvent inclure plusieurs scans d’un lot. Le débit métier indiqué ci-dessus vient du producteur ; il ne faut pas présenter les compteurs Spark comme autant de nouveaux événements. Les durées de micro-batch, la mémoire et les séries Prometheus sont des observations, distinctes des limites de ressources déclarées.

REST fournit des bougies officielles clôturées de contexte/réparation, avec `exchange_backfill`. Les trades `live_stream`, le holdout `historical_holdout` et les archives Vision restent séparés. Aucun événement synthétique ni replay historique n’est présenté comme live. Une absence d’alerte est acceptable ; aucun seuil n’est ajusté pour la démo.

## Limites académiques et décision attendue

Les taux historiques des bundles divergent toujours des rapports de référence pour 7 groupes sur 8 (validation antérieure sur les mêmes artefacts, non levée par le chargement du clone propre). Pas de labels fiables pour revendiquer accuracy/précision/rappel/F1 d’anomalies.

Le RF compte 387 positifs sur 157 670 observations test ; précision 0,05128, rappel 0,20672, F1 0,08218. PR-AUC 0,02690 contre 0,03361 au baseline : pas de supériorité globale annoncée. Ces métriques sont historiques, pas des performances live.

Période livrée : décembre 2025–novembre 2026 ; aucune analyse 2024 revendiquée. Les observations bornées ne démontrent pas une continuité live longue ni un exactly-once global. Hind doit encore réaliser la validation indépendante et consigner ses résultats avant toute fusion ou livraison étiquetée au professeur.

## Contributions et documents de reprise

Asmaa EL RHERARI : intégration Windows, lanceur isolé, package vérifié, corrections démontrées, tests et preuves de validation. Identité Git locale vérifiée conservée ; assistance Codex à déclarer selon les consignes académiques. L’architecture et les contributions antérieures du binôme ne sont pas réattribuées.

[Procédure unique](../../../delivery/GUIDE.md) · [Checklist Hind](../../../delivery/HIND_CHECKLIST.md) · [Limites](../../../delivery/LIMITS.md). Les [éléments académiques](../20261219T201814Z/ACADEMIC_SYNTHESIS.md) et [trame PPT](../20261219T201814Z/PPT_OUTLINE.md) doivent être complétés avec cette validation distincte du clone propre.

## Mesures et reprise complémentaires

Le contrôle du premier drain a conservé les trois `query_id` et créé trois nouveaux `run_id`, avec checkpoints inchangés. L’arrêt des sept services a ensuite terminé avec code 0 ; leur redémarrage conserve 4 042 mesures, 1 dataset, 1 dashboard et 8 graphiques. Les droits de `market_reader` sur `market.observations` sont SELECT=true, INSERT/UPDATE/DELETE=false. La collecte de reprise configurée à 180 s a livré 8 762 nouveaux événements, 0 échec et 0 restant ; ses audits persistés et sa restitution sont terminés. Le contrôleur retourne 2 (gate non satisfait) ; le driver et le producteur retournent chacun 0.

Les 45 955 événements de la première collecte comprennent BTCUSDT=31 639 et ETHUSDT=14 316. Deux bougies partielles sont conservées en quarantaine pour couverture non confirmée (une par paire). Les 14 bougies acceptées correspondent à Binance REST. Zéro alerte : lecture du topic vérifiée, transport d’une nouvelle alerte non exercé dans ce clone.

Le prélèvement de pression système montre `CPU some avg10=81.84`, `avg60=73.16`, `avg300=68.87` ; ces nombres PSI décrivent des périodes d’attente CPU, pas un pourcentage d’utilisation. Le conteneur Spark a enregistré des événements de limite mémoire (`max=1968`) sans OOM ni processus tué au prélèvement. Cela ne remplace pas un profil détaillé des jobs ; les minima suffisants pour tenir les délais restent non établis. Les autres projets actifs ont été conservés.

La première commande Demo est observée avec un code 1 du shell qui encadre PowerShell ; son gate retourne 1 et toutes ses étapes opérationnelles retournent 0. Le rapport JSON indique `fully_compliant=false`. La reprise et la vérification suivantes capturent explicitement le code natif pour éviter de confondre code d’enveloppe et résultat du contrôleur.

La première résolution Maven et les caches de runtime ont été créés dans de nouveaux volumes. Les images Docker et le cache pip Windows préexistaient ; le test est un clone et un espace de données propres, pas une réinstallation complète de Windows/Docker. Les digests et versions sont explicitement requis dans le guide ; l’accès aux registres sur la machine de Hind reste à vérifier.

Voir la [capture réelle de Superset](captures/rc1-superset.jpg) et sa [légende](captures/CAPTION.md). L’API Spark UI exposée sur le port de validation 20094 n’a pas été validée depuis Windows (connexion fermée) ; une tentative interne pendant la charge a dépassé 10 s. Aucun rendu Spark UI n’est revendiqué ; Prometheus/Grafana et les journaux fournissent les preuves de traitement.

## Résultat cumulé après reprise

Bronze et Silver : **54 717** événements, BTCUSDT **37 162**, ETHUSDT **17 555**. Gold : **18 bougies et 18 scores**, soit **9 par paire**, sans doublon. Les **18 bougies** correspondent aux bougies officielles REST. **0 alerte, 0 forecast live, 0 outcome live apparié**. Le test court de reprise valide la continuité technique et la conservation des offsets/identités, pas une nouvelle validation complète d’un horizon futur de cinq minutes.

Le second arrêt du driver prend **14,018 s**. Son drain termine avec code 0, puis le vérificateur persisté termine avec code 0. La restitution finale du second cycle termine à **04:23:11 UTC**. Le résultat natif du contrôleur est explicitement capturé : **RESUME_EXIT=2**, `live_snapshot_gate_passed=false`, `fully_compliant=false`, `independent_validation="Hind pending"`. Voir `clean-clone/resume-demo/summary.json` et `processes.json` pour les arguments réels et les codes des processus.

Prometheus (échantillonnage 15 s) observe des maxima de durée de batch de **49 033 ms** Kafka→Bronze, **130 084 ms** Bronze→Silver et **307 748 ms** Silver→Gold. Ce sont des extrema échantillonnés, pas des moyennes ni des nombres de batches distincts ; les compteurs de scans Spark ne sont pas le débit métier.

Le code exécuté pour la reprise et les tests GitHub est celui du commit `589020e` ; le commit de livraison ajoute les preuves et documents. Les tests du clone GitHub sur ce code : **40 + 17**, tous réussis. Le SHA final exact à cloner est indiqué dans la PR et la livraison. La validation humaine de Hind reste à faire ; aucune fusion ni étiquette finale n’est créée.

Pics de working set échantillonnés pendant les collectes : première collecte, Spark 3,271 Gio et ensemble des sept services 4,059 Gio (18 relevés) ; reprise, Spark 1,802 Gio et sept services 2,685 Gio (6 relevés). Ce ne sont ni les limites déclarées ni une garantie de pic global hors de ces prélèvements.

État final : sept services de validation démarrés, API Grafana/Superset HTTP 200 ; producteurs, drivers batch et requêtes de streaming de la démonstration arrêtés normalement. Les données restent consultables. La vérification finale termine le 20 décembre à 04:26:15 UTC avec le même audit sans doublon et la parité REST 18/18.

Horodatages des bougies live stockées après reprise : BTCUSDT 2026-12-20T03:14:00Z à 2026-12-20T03:22:00Z, ETHUSDT 2026-12-20T03:14:00Z à 2026-12-20T03:22:00Z. Les bougies supplémentaires terminent la fenêtre précédente ; le test court de reprise ne prouve donc pas la fraîcheur du flux repris.
