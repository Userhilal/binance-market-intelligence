# Commandes réellement exécutées — sélection relue
Toutes les commandes Docker ont demandé l'approbation de l'environnement. La première tentative d'arrêt des anciennes piles a été rejetée ; aucun arrêt n'a eu lieu avant autorisation explicite ultérieure.

- git status --short ; git branch --show-current ; git log : copies propres à l'inventaire, branche codex/release-rc1.
- git fetch origin codex/release-rc1 ; git merge --ff-only FETCH_HEAD : clone installé avancé de 589020e à 664332f (documentation).
- docker compose ls ; docker ps ; docker info : quatre projets Binance, 3 CPU, 8 330 694 656 octets Docker.
- CIM Windows : quatre processeurs logiques, 25 644 593 152 octets physiques ; mémoire libre à 12:25 environ 3 065 628 Kio. Aucun changement d'allocation Docker.
- docker stats ; cpu.pressure ; memory.events : mesures avant/après arrêt conservées dans le bilan final. Aucun OOM observé ; des événements de limite/reclaim existent.
- Python 3.12 explicite : compileall sur les fichiers changés ; unittest discover : 47 tests principaux et 17 streaming réussis.
- docker exec ... python diagnostics/audit_materialized_detectors.py --features /home/jovyan/lakehouse/silver/market_features --output /home/jovyan/work/.delivery/evidence/materialized-detectors.json --feature-export /home/jovyan/work/.delivery/evidence/materialized-test-inputs.csv.gz : exit 0, inférence seulement. Le CSV intermédiaire reste ignoré, jamais versionné.
- Publication du snapshot déjà calculé via market.py export et psql publish.sql : exit 0 ; bandeau Superset mis à jour via API : exit 0.
- Vérification navigateur : authentification locale puis bandeau Superset effectivement vu ; à ce stade ses graphiques décrivent encore les données enregistrées, aucune acceptation live annoncée.

Erreurs de diagnostic corrigées : colonne symbol partitionnée absente des fichiers Parquet (lecture des partitionValues du journal Delta) ; encodage cp1252 de lecture Windows (restauration des lignes UTF-8 et lectures explicitement UTF-8). L'API Spark UI interne a expiré en 10 s ; elle n'est pas une preuve de latence des traitements.
