# Correction du live : preuves du 20 décembre 2026 (heures UTC)

Copie `C:\IA-DEV\validation clean\bmi-rc1`, branche `codex/release-rc1`, projet Docker `bmi-rc1-validation-20261220`.
Avant et après ont été mesurés à des heures et des débits différents : c'est une comparaison d'observations, pas un benchmark contrôlé.

| Mesure | Avant (16:40–17:21) | Après (18:00–18:28) |
|---|---|---|
| Âge de la bougie à la publication | environ 12 à 15 min | médiane 178 s, max 203 s |
| Durée d'un lot Gold | 219 à 714 s | médiane 25 s, max 46 s |
| Intervalle entre lots Silver | médiane 40 à 67 s | médiane 10 s |
| Prévisions avant échéance | aucune | 54 sur la fenêtre, préavis affiché médian 121 s, minimum 68 s |
| Contrôle d'acceptation, inchangé | toujours en échec | 21 réussites sur 27 ; aucun échec après la première réussite (18:06:59) |
| Arrêt demandé | environ 14 min | 25 à 40 s |
| Mémoire Spark | 3,6 Go | 2,7 Go max |

Causes corrigées : second Spark concurrent pendant la collecte, relectures répétées de six tables Delta par lot, bridage CPU du conteneur (2 → 3 CPU). Le watermark de 2 minutes, les seuils, la cible et les checkpoints sont inchangés. Parité ancien/nouveau code : 214 bougies et 12 scores identiques.

## Essais de panne, sur données réelles

- **REST coupé de 18:31 à 18:38** : collecte et prix maintenus, état « Dégradé » visible, scoring et prévisions refusés tant que le contexte de 61 minutes était incomplet. Reprise automatique à 18:43.
- **WebSocket coupé 20 s** : reconnexion automatique ; les transactions survenues pendant la coupure ne sont pas rejouées, la minute touchée part en quarantaine si elle est incomplète.
- **Contrôleur tué brutalement** : `StopLive` termine en 20 s, 20 009 messages livrés sur 20 009, session « INTERROMPUE ».
- **Après reprise** : 0 doublon en Silver et Gold ; 294 bougies sur 294 identiques aux bougies officielles.

## Démonstration finale (18:55–19:11)

Transaction BTCUSDT 7057072580, reçue à 19:01:16 : présente une seule fois en Bronze et Silver, incluse dans la bougie 19:01, score d'anomalie calculé, prévision enregistrée 139,9 s avant l'échéance de 19:07 (`trace-verified.json`).
Contrôle d'acceptation : 8 réussites sur 13. Les échecs sont ceux du démarrage (18:57–19:01) et de 19:06–19:07, quand aucun résultat observé de moins de 20 minutes n'existait encore après l'interruption.
Un lot est monté à 60 s pendant des vérifications simultanées des interfaces.

## Non exercé

- Aucune alerte d'anomalie naturelle pendant ces sessions : son chemin n'a pas été observé en direct avec le nouveau code. Les 28 alertes antérieures concordent entre Delta et Kafka.
- Aucun mouvement réel ≥ 1 % parmi les 82 résultats live (4 fausses alertes du RF) : le rappel du RF en direct n'est pas mesurable.
- Rendu visuel de Superset non vu, faute de connexion ; toutes ses requêtes de graphiques ont été exécutées par son API.
- Durée continue maximale observée : 30 minutes.
