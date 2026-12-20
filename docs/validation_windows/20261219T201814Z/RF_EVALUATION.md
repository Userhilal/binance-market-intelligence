# Random Forest return-1pct — évaluation réellement exécutée

Cible confirmée par Asmaa : `abs(close[t+5 min] / close[t] - 1) >= 0.01`, séparément par symbole. Les dates des bougies sont leurs ouvertures ; la décision nominale est leur clôture. L'observation cible est finale cinq minutes après cette décision, pas à l'ouverture de la cinquième bougie. Les six bougies t…t+5 doivent être consécutives et clôturées pour former un label.

Source : Delta `silver/market_features`, version 0, uniquement historique. Période brute : décembre 2025 à novembre 2026, aucune donnée 2024. Entraînement Spark MLlib, 40 arbres, profondeur 7, seed 42. Aucun entraînement simultané au streaming ou aux dashboards. Les ressources et destinations ont été contrôlées avant lancement.

UID pipeline : `PipelineModel_07478c8b4a6e`. Stage : `RandomForestClassifier_8ae76e0941e6`. Sorties séparées : `models/volatility-rf-return-1pct-v1`, `gold/binance_volatility_holdout_return-1pct-v1`, `monitoring/forecast-metrics-return-1pct-v1.json`. Les références realized-p90 sont conservées ; leur modèle Git reste incomplet.

| Jeu | Lignes BTC | Positifs BTC | Lignes ETH | Positifs ETH |
|---|---:|---:|---:|---:|
| Train | 369295 | 354 | 369295 | 1218 |
| Validation | 77395 | 54 | 77395 | 136 |
| Test indépendant | 78835 | 92 | 78835 | 295 |

Train se termine avant le 14 août 2026 12:00 UTC ; validation avant le 7 octobre 2026 06:00 UTC. L'audit réel vérifie que l'échéance des labels ne dépasse pas les frontières. Le fit échantillonné déterministe (diviseur 5) contient 148012 lignes et 292 positifs. Le pipeline RF contient VectorAssembler et RandomForestClassifier, sans normaliseur appris. Les niveaux du baseline sont calculés sur train ; le seuil de probabilité est choisi sur validation. Le seuil métier de 1 % est fixé par la décision approuvée, pas appris sur les données. Le seuil métier de 1 % n'a pas changé.

Test : 157670 observations, 387 positives, soit environ 0,2454 %. Le baseline est évalué sur le même holdout.

| Mesure test | RF actuel | Baseline |
|---|---:|---:|
| Vrais positifs | 80 | 227 |
| Faux positifs | 1480 | 15104 |
| Faux négatifs | 307 | 160 |
| Vrais négatifs | 155803 | 142179 |
| Précision | 0,05128 | 0,01481 |
| Rappel | 0,20672 | 0,58656 |
| F1 | 0,08218 | 0,02888 |
| PR-AUC | 0,02690 | 0,03361 |
| ROC-AUC | 0,87194 | 0,84639 |

La PR-AUC RF est inférieure au baseline. Le F1 au seuil retenu est meilleur, mais la précision et le rappel restent faibles. L'accuracy élevée n'est pas une preuve d'utilité dans ce jeu très déséquilibré. Aucun ajustement n'a utilisé le test et aucun réentraînement destiné à améliorer les chiffres n'a été lancé.

`PipelineModel.load` a réussi. Le vérificateur a relu les 157670 lignes : 157670 clés distinctes, zéro désaccord et erreur maximale de probabilité 0. UID, features, labels, dates et métriques sont associés dans `rf-holdout-verification.json`.

Le modèle complet contient les Parquet `data` et `treesMetadata`. Une sauvegarde locale ignorée par Git est disponible dans `evidence/models/volatility-rf-return-1pct-v1.zip` (67530 octets ; SHA-256 f837affa8102954b661892a7e2597a644bd84db190a3cf9cf678514864e77d4f). Le manifeste vérifie les 22 entrées ; une restauration depuis ce ZIP n'a pas été exécutée. Ne pas la présenter comme testée.

Les effectifs supervisés totalisent 1051050 lignes : 150 exclusions par rapport aux minutes brutes. Dans ce corpus continu, cela correspond à 60 lignes de chauffe RF puis 5 horizons à chacune des trois fins de segment (train, validation et fin de corpus), soit 75 par paire. Ne pas confondre ces exclusions avec les 61 lignes par paire du contrat des détecteurs.
