# Statut des références d'anomalies (20 décembre 2026)

> Ce texte et `monthly_test_reference_delivered_models.csv` décrivent les anciens modèles à 17 variables. Les modèles à 21 variables du 26 décembre 2026 ont régénéré tous les autres rapports ensemble, `monthly_test_score_drift.csv` compris ; `tests/verify_history.py --models` les compare aux modèles enregistrés.

**Cause des écarts.** Les rapports archivés proviennent de plusieurs entraînements successifs. Les modèles livrés, les variables et les seuils ne sont pas en cause.

Vérifications qui le montrent, sur les 157 660 minutes de test :

- les alertes de la règle Z-score recalculées sont identiques à l'archive (427, 521, 468, 607) : les variables sont les mêmes ;
- les seuils des modèles livrés sont identiques à `model_thresholds.json` ;
- les totaux recalculés (Isolation Forest 395 et 470, K-Means 776 et 815) sont identiques à `model_comparison.csv` ;
- la médiane des distances K-Means diffère de l'archive mensuelle dans les quatre groupes : ce sont d'autres centres appris, pas un simple décalage de seuil.

L'entraînement choisit ses lignes avec `.sample().limit()` sans ordre explicite. Le résultat dépend du découpage des partitions : deux entraînements avec la même graine peuvent apprendre sur des lignes différentes.

| Fichier | Statut |
|---|---|
| `model_comparison.csv`, `model_overlap_test.csv`, `alert_overlap_matrix.csv`, `phase5_evaluation_report.json`, `model_thresholds.json`, `top_anomalies_test.csv` | Modèles livrés |
| `monthly_test_reference_delivered_models.csv` | Nouvelle référence mensuelle, liée aux empreintes SHA-256 des modèles livrés |
| `monthly_test_score_drift.csv` | Historique : entraînement antérieur, non reproductible |
| `model_selection_report.csv`, `final_model_overlap_summary.csv` | Historique pour ETHUSDT (409 et 874 alertes, contre 470 et 815 pour le modèle livré) ; BTCUSDT concorde |

Les fichiers historiques ne sont pas réécrits. Contrôle complet : `python tests/verify_history.py --models`.

Ces taux d'alerte ne sont pas des précisions : il n'existe pas d'étiquettes d'anomalies vérifiées.
