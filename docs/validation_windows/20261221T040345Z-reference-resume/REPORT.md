# Reprise de la pile de référence : 21 décembre 2026, 04:03–09:12 UTC

**Contexte :** projet `bmi-rc1-validation-20261220`, code `429a623`, watermark de 2 min, `local[3]`, ledger borné. Les checkpoints d'origine sont repris après environ deux heures d'arrêt. Aucune optimisation n'a été faite pendant la session, et aucun paramètre n'a été changé.

**Sources :**
- copies des fichiers de session : `checks-summary-full-session.json` (compteurs de toute la session) et `final-gate.json` (contrôle final) ;
- `validation-summary-established.json`, produit par `python diagnostics/summarize_validation.py .delivery/evidence/20261221T040345Z --since 2026-12-21T04:45:09 --until 2026-12-21T06:41:09` ;
- `system-power-events.json` : événements d'alimentation Windows, en heure UTC.

Le dossier `.delivery/evidence/20261221T040345Z` d'origine n'est pas versionné.

| Phase | Mesure |
|---|---|
| **Démarrage, 04:03–04:45** (42 min) | 74 contrôles, dont 1 seul réussi : celui de 04:45:09, qui clôt le démarrage. Bougies de 300 à 355 s à la publication jusqu'à 04:40. |
| **Régime établi, 04:46–06:41** (1 h 55) | 116 publications ; intervalle médian 58 s. |
| | Âge des bougies à la publication : 232 s en médiane, 252 s au p95, 273 s au max. |
| | Contrôles : 116 sur 116 après publication, 109 sur 115 périodiques. |
| | Sans prévision valide : 224 s sur 6 880 (3,3 %), en 31 périodes, dont la plus longue dure 33 s. |
| **Mise en veille du PC, 06:41:10–09:08:41** | Événements Kernel-Power 42 puis 107 à l'entrée en veille, 130 et 131 au réveil. Aucun contrôle ni aucune bougie pendant la veille ; reconnexion WebSocket à 09:08:44. |
| **Contrôle final, 09:12** | Échec : la dernière bougie avait 9 242 s, ce qui correspond à la veille. Arrêt par StopLive (code 0), données et checkpoints conservés. |

## Conclusion

- **Non conforme au démarrage :** après un arrêt, la pile volumineuse met 42 minutes à retrouver la fraîcheur requise.
- **Régime établi presque conforme :** il reste 6 échecs périodiques sur 115, et l'âge à la publication atteint 273 s. Ce chiffre est proche de la limite de 300 s, et au-dessus des 240 s nécessaires pour que la prévision reste valide sans interruption.
- **Session invalidée :** la veille du PC a interrompu le live, et le contrôle final de la session a échoué.

Ces résultats ne démontrent donc pas une pile de référence conforme dans la durée.
