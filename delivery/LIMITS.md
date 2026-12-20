# Exigences encore ouvertes

La candidate n’est pas déclarée entièrement conforme.

- Le gate live précédent a échoué sur la fraîcheur, les prévisions et les résultats à horizon échu pour les deux paires. Une observation bornée ne suffit pas à lever cette réserve. Les résultats du clone propre doivent être lus séparément.
- Les anciennes preuves comportent 54 bougies clôturées par paire, avec des lacunes ; elles ne démontrent pas 60 minutes continues. Une alerte naturelle a été observée, mais lors du rattrapage : ce n’est pas une preuve de faible latence.
- Divergence de 7 groupes sur 8 des détecteurs : origine établie le 20 décembre 2026. Le fichier mensuel archivé vient d’un entraînement antérieur ; les modèles livrés concordent avec `model_comparison.csv`. Voir [le statut des références](../docs/anomaly_detection/REFERENCE_STATUS.md). L’entraînement d’origine n’est pas reproductible à l’identique (échantillonnage sans ordre). Pas d’accuracy/F1 d’anomalies sans labels fiables.
- RF `return-1pct` : 387 positifs sur 157 670 observations test. Précision ≈ 0,0513, rappel ≈ 0,2067, F1 ≈ 0,0822. PR-AUC ≈ 0,02690 contre 0,03361 pour le baseline : aucune supériorité globale annoncée. Le holdout est distinct du live. Sur une période indépendante (1–19 décembre 2026, 601 positifs), PR-AUC 0,071 contre 0,104 pour la volatilité récente : le RF classe moins bien les minutes que ce repère simple. L’unique candidat essayé (0,064) n’a pas été retenu : [rapport](../docs/experiments/rf-all-positives-20261220.json).
- Les dates réellement livrées sont décembre 2025–novembre 2026 ; aucune expérience 2024 n’est revendiquée. Les expériences `realized-p90` sont conservées séparément ; leur ancien modèle n’est pas restaurable depuis les seules métadonnées archivées.
- Alertes Kafka : livraison au moins une fois. Après une reprise, une alerte peut être réémise avec le même `alert_id` ; le consommateur doit dédoublonner sur cette clé. Dans Delta, Silver est unique par (symbol, trade_id) et Gold par (symbol, open_time).
- Aucune garantie exactly-once globale ni disponibilité production n’est affirmée. Les alertes sont informatives, sans ordre de trading.
- Hind doit exécuter la checklist sur une autre machine avant fusion. Le succès d’un test local ne vaut pas acceptation par le binôme.

Ces points doivent figurer dans le rapport/PPT ; ne pas substituer les snapshots archivés aux résultats actuels. Contributions Asmaa : corrections et validation documentées dans les commits, avec assistance Codex à déclarer selon les consignes académiques. Les contributions existantes du binôme restent attribuées à leurs auteurs.

Validation du clone propre : la collecte de dix minutes a livré 45 955 événements sans échec ; le gate exécuté le 20 décembre 2026 à 03:31 UTC échoue sur les bougies/scores trop anciens, les prévisions absentes et les outcomes absents pour les deux paires. Le modèle refuse les inférences tardives au lieu de les antidater. La configuration testée (3 CPU, 7,76 Gio Docker, autres projets actifs) ne constitue pas un minimum validé pour satisfaire ce gate.
