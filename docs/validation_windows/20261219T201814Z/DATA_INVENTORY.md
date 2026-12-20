# Inventaire et estimation avant collecte annuelle

Aucune archive Binance ni donnée Parquet RF candidate trouvée par recherche ciblée sous C:\IA-DEV (hors venv/node_modules). Aucun volume nommé ou étiqueté Binance à l’inventaire initial ; deux volumes anonymes restent à identifier par leurs montages. Les artefacts Joblib ne sont chargés qu’à partir des fichiers suivis du commit 209dc91, dont les empreintes sont conservées.

Les 24 requêtes HEAD officielles donnent 25 291 071 octets BTC et 24 194 961 octets ETH : total ZIP 49 486 032 octets (~47,2 Mio). Période 2025-12 à 2026-11, intervalle 1m, deux paires. Voir historical-size-estimate.json. Environ 398 Go libres observés sur C:. Budget conservateur de travail : 2 Gio archives/CSV/tables intermédiaires (estimation, pas consommation mesurée). Docker : 7,76 Gio / 3 CPU. Windows : environ 9,2 Gio disponibles au relevé.

Collecte officielle autorisée par l’objectif après cet inventaire. Le script existant valide SHA-256 et correspondance CSV/ZIP ; il conserve les fichiers existants et publie chaque fichier atomiquement. Aucun entraînement n’est lancé par cette collecte. Les dates ne sont pas changées pour correspondre au schéma mentionnant 2024.
