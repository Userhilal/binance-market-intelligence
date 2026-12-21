# Validation depuis un clone neuf — 21 décembre 2026, PC de développement

Le dossier neuf `C:\IA-DEV\validation clean\bmi-clone-20261221` a été créé par `git clone --no-hardlinks` du dépôt local, puis placé sur `aaeb999`. Au départ, il ne contenait ni `.delivery`, ni `.env`, ni `.venv`, ni fichier non suivi.

- Projet Docker : `bmi-rc1-clone-20261221`, ports 21092–21096.
- La pile de référence était arrêtée proprement (`Stop`, volumes conservés) : un seul Spark à la fois.
- Les images Docker étaient en cache sur ce PC.
- **Aucune autre machine n'a été testée.**

| Étape | Résultat | Preuve |
|---|---|---|
| Empreinte du package | identique à `SHA256SUMS` | sortie `sha256sum` |
| Start avant Install | « Run Install first », aucun `.venv` ni `.delivery` créé | — |
| Install avec base 20090 (port occupé) | « Port 20092 is occupied », aucun volume créé | — |
| Install avec base 21090 | code 0 en 608 s, `INSTALL_VERIFIED` ; holdout 157 670 lignes, 0 désaccord | `install-holdout.json`, `environment.json` |
| Start | code 0 en 134 s ; Superset et Grafana en HTTP 200 | — |
| Live 1 (`aaeb999`) | première publication 8 min après la commande, premier résultat observé à 14 min ; aucun contrôle réussi | `first-live-checks-summary-before-fix.json` |
| Cause | `Live convergence provenance is not verified` : le fichier `monitoring/convergence-recent.json`, ignoré par Git, n'est écrit que par Consolidate | — |
| Correctif | `429a623` : le driver écrit sa propre provenance ; le contrôle est inchangé ; 3 tests | — |
| StopLive | 19 s | — |
| Live 2 (`429a623`, reprise) | mêmes `query_id` | `*-started-health.json` |
| Régime établi 03:28–03:58 | 31 publications ; âge médian 180 s, max 212 s ; aucune absence de prévision valide détectée lors des contrôles ; 61 contrôles sur 61 réussis ; contrôle final réussi | `resume-*.json` |
| Résultats observés | 64, dont 0 mouvement de 1 % | `live-outcomes.json` |
| Superset (vue lue) | 🟢 ACTUELLE pour les deux paires à 03:31 | requête sur `market.live_status` |
| Grafana | « Données actuelles », publication de 03:31:13 | `grafana-clone-20261221T0331Z.jpg` |
| StopLive / Verify / Stop | 19 s ; Verify code 0, session réussie ; Stop en 14 s | `verify-latest.json` |

Limites :

- **Tables neuves et petites** : la fraîcheur mesurée ici est meilleure que celle de la pile de référence (255 s).
- **Pas de test d'absence de Docker ni de Python 3.12** : seuls les messages présents dans le code sont connus.
- **Superset non ouvert dans un navigateur sur le clone** : la connexion relève de l'utilisatrice ; seule la vue PostgreSQL lue par Superset a été contrôlée.
