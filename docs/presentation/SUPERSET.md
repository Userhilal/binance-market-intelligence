# Superset — Binance Market Intelligence — Surveillance du marché

Présentation réalisée le 20 décembre 2026 par Asmaa EL RHERARI, avec l'assistance de Claude Code.
Elle ne modifie ni les données, ni Spark, ni les modèles, ni les seuils.
Capture réelle exportée par Superset (« Download as Image ») à 20:49 UTC : [superset-v1-final.jpg](superset-v1-final.jpg).

## Source unique

Le tableau de bord est entièrement reconstruit à chaque `Start` par
`monitoring/superset/bootstrap_market.py` (titres, options des graphiques, disposition, couleurs, libellés des colonnes)
et `monitoring/superset/status.sql` (synthèse calculée par PostgreSQL à chaque actualisation).
Une modification faite à la main dans l'interface Superset est écrasée au lancement suivant.

Pour appliquer sans redémarrer le live :

```powershell
docker exec bmi-rc1-validation-20261220-market-db-1 psql -q -U binance_admin -d binance -v ON_ERROR_STOP=1 -f /scripts/status.sql
.\.venv\Scripts\python.exe monitoring/superset/bootstrap_market.py --env-file .delivery/.env --port 20096 --report .delivery/evidence/superset-bootstrap.json
```

Ensuite, **fermer** les anciens onglets Superset et rouvrir le tableau de bord. Superset 4.1 réenregistre les couleurs
qu'il a chargées quand on quitte une page : un onglet ouvert avant la mise à jour peut remettre les anciennes couleurs.
Dans ce cas, relancer la seconde commande, puis rouvrir l'onglet.

## Organisation

| Section | Contenu |
|---|---|
| En-tête | objectif, BTC/USDT et ETH/USDT, heures UTC ; aide repliable « Aide à la lecture » |
| Synthèse | état 🟢 ACTUELLE · 🟠 EN RETARD · ⚪ ARRÊTÉE / INTERROMPUE / SANS SIGNAL · 🔴 EN ÉCHEC, dernière bougie, âge, publication, validité de la prévision et préavis réel, sources, heure de vérification |
| Marché | prix de clôture (échelle ajustée aux données, sans départ forcé à zéro), volume par minute en BTC et en ETH |
| Détection | anomalies : un point par minute analysée (0 ou 1) ; aucun point = minute non analysée |
| Prévision | « encore valide » (échéance non passée à l'actualisation) et « historique émis » ; estimation non calibrée |

Couleurs constantes : BTC orange brûlé `#C2410C`, ETH indigo `#4338CA` ; la teinte claire marque la série secondaire du même marché
(historique émis, ou bougie complétée par REST). Les minutes manquantes restent vides (rééchantillonnage sans interpolation).

## Limites connues

- Superset 4.1 ne permet pas de fixer l'intervalle des graduations : l'axe des anomalies affiche 0 ; 0,2 … 1 au lieu de 0 et 1 seulement.
- Les nombres suivent le format anglais (`46,950`, `0.06%`). Le format français demanderait une option de configuration et un redémarrage de Superset, non fait ici.
- Les boutons « All / Inv » de la légende restent sur les deux graphiques de risque ; les autres graphiques n'ont plus de légende ni de mini-graphique de zoom.
- Grafana n'a pas été modifié dans cette étape. Le panneau « Dernière classe réellement observée » garde son axe 0–100.

## Retour arrière

- Configuration Superset avant changement : export natif `.delivery/evidence/superset-backup-before-presentation-20261220T203323Z.zip`
  (local, non versionné). Réimport possible depuis Superset : Dashboards › Import.
- Code : la version précédente de `bootstrap_market.py` et `status.sql` est au commit `0f08957`. La réappliquer avec les commandes ci-dessus.
