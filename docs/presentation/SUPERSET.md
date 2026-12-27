# Superset — Binance Market Intelligence — Surveillance du marché

Présentation réalisée le 20 décembre 2026 par Asmaa EL RHERARI, avec l'assistance de Claude Code.
Elle ne modifie ni les données, ni Spark, ni les modèles, ni les seuils.
Capture réelle exportée par Superset (« Download as Image ») à 20:49 UTC : [superset-v1-final.jpg](superset-v1-final.jpg).

## Source unique

Le tableau de bord est entièrement reconstruit à chaque `Start` par
`monitoring/superset/bootstrap_market.py` (titres, options des graphiques, disposition, couleurs, libellés des colonnes)
`monitoring/superset/presentation.py` (onglets, filtres, style), `views.sql` (cartes, chandeliers, alertes)
et `monitoring/superset/status.sql` (synthèse calculée par PostgreSQL à chaque actualisation).
Une modification faite à la main dans l'interface Superset est écrasée au lancement suivant.

Pour appliquer sans redémarrer le live :

```powershell
docker exec bmi-rc1-market-db-1 psql -q -U binance_admin -d binance -v ON_ERROR_STOP=1 -f /scripts/views.sql -f /scripts/status.sql
.\.venv\Scripts\python.exe monitoring/superset/bootstrap_market.py --env-file .delivery/.env --port 19096 --report .delivery/evidence/superset-bootstrap.json
```

Ensuite, **fermer** les anciens onglets Superset et rouvrir le tableau de bord. Superset 4.1 réenregistre les couleurs
qu'il a chargées quand on quitte une page : un onglet ouvert avant la mise à jour peut remettre les anciennes couleurs.
Dans ce cas, relancer la seconde commande, puis rouvrir l'onglet.

## Organisation (version du 27 décembre 2026)

Deux filtres en haut : **Marché détaillé** (pour l’onglet « Analyse détaillée ») et **Période affichée** (toutes les courbes, une heure par défaut, environ huit heures disponibles).

| Onglet | Contenu |
|---|---|
| Vue d’ensemble | Cartes BTC et ETH (prix, variation sur 1 h, risque et seuil, détection, volume), état de la collecte, puis prix, volumes, anomalies et risque des deux marchés côte à côte |
| Analyse détaillée | Chandeliers OHLCV des 60 dernières minutes, score de chaque détecteur avec son seuil, risque avec son seuil de décision, transactions par minute, alertes récentes, bougies en chiffres |

- Superset 4.1 n’a pas de graphique en chandeliers. Il est dessiné par une vue PostgreSQL (`monitoring/superset/views.sql`) et affiché par un tableau standard. Survoler une bougie donne ses valeurs exactes. Creuse : hausse ; pleine : baisse ; teinte claire : bougie officielle REST ; triangle : anomalie signalée ; vide : minute non reçue.
- Le composant « Handlebars » n’est pas utilisé : il exige une autorisation d’exécution de scripts que la politique de sécurité de Superset refuse.
- Une valeur trop ancienne est annoncée comme telle (« Analyse en attente », « Aucune valide »), jamais remplacée.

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
