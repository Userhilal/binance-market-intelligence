# Métriques précision-rappel : deux définitions distinctes

| Où | Clé enregistrée | Calcul réel | Nom à employer |
|---|---|---|---|
| `machine_learning/forecast/train.py`, `verify_holdout.py` et rapports `rf-return-1pct-metrics.json`, `rf-holdout-verification.json`, `holdout.json` | `pr_auc` | Spark `BinaryClassificationEvaluator(metricName="areaUnderPR", numBins=0)` : aire sous la courbe précision-rappel, interpolation **trapézoïdale** | aire sous la courbe PR (Spark) |
| `docs/experiments/rf-all-positives-20261220.json` (expérience bornée du 20 décembre 2026) | `pr_auc`, `by_symbol_pr_auc`, `candidate_pr_auc_gain_ci95` | scikit-learn `average_precision_score` : somme **en escalier** des précisions pondérées par les gains de rappel | précision moyenne (average precision) |

Ces deux métriques ne sont pas interchangeables : l'interpolation trapézoïdale peut surestimer l'aire quand les positifs sont rares.
Le fichier daté de l'expérience est conservé tel quel ; sa clé `pr_auc` signifie « précision moyenne scikit-learn ».
Depuis cette correction, le script écrit `average_precision`.

Comparaisons valides :
- au sein de l'expérience (même période de décembre 2026, même définition) : RF livré 0,071, candidat 0,064, volatilité récente 0,104 ;
- au sein du holdout de l'entraînement (même définition Spark) : RF 0,02690, baseline 0,03361.

Comparaison à ne pas faire : 0,027 (Spark, holdout) contre 0,071 (scikit-learn, décembre). Les définitions et les périodes diffèrent.
Dans les deux cas, le RF n'est **pas** meilleur que le repère de volatilité récente.
