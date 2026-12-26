# Provenance des preuves

Les fichiers de ce dossier ne contiennent aucune observation de marché synthétique.

- Données mensuelles officielles : Binance Data Vision, Spot, bougies 1 minute, BTCUSDT et ETHUSDT, décembre 2025 à novembre 2026 ; les 24 archives ont été contrôlées par le script d’ingestion.
- Rejeu rapproché des bougies officielles : transactions du 12 décembre 2026, 00:00–01:15 UTC ; deux minutes de watermark, la fin non clôturée n’est pas complétée artificiellement. Les 144 bougies effectivement matérialisées sont rapprochées de leurs références.
- Rejeu de la publication d’alertes : transactions du 16 août 2026, 08:20–09:55 UTC. Les 6 alertes sont issues des modèles de la phase 5 à 17 variables ; leurs seuils sont archivés dans `detector-thresholds.json`.
- Les deux sources de rejeu utilisent le répertoire officiel [Spot daily trades](https://data.binance.vision/?prefix=data/spot/daily/trades/). Le rapprochement utilise les [Spot daily klines](https://data.binance.vision/?prefix=data/spot/daily/klines/). Les fichiers CHECKSUM sont ceux de Binance.
- L’instantané couvre des périodes différentes selon le panneau. Les horodatages UTC et les origines sont conservés. Le test d’ingestion directe a sa propre preuve, sans remplacer une série de rejeu par de fausses données directes.
- La configuration locale ne nécessite aucune clé de trading et ne publie rien sur GitHub.
