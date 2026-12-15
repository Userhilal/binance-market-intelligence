# Binance · Grafana

La livraison utilise **Grafana + Prometheus**, sans Streamlit. Grafana affiche le marché en direct et l’état de la chaîne. Aucune donnée de rejeu ne remplace une valeur live absente.

## Windows, depuis le dossier du projet

Si le producteur et Spark tournent déjà, **gardez-les ouverts**. Ne supprimez pas les volumes Docker. Une installation neuve suit le guide `docs/delivery/README_FR.md`.

```powershell
docker compose -f monitoring/grafana/compose.yml up -d
.\run_phase789.ps1 -Step RestoreModel
.\run_phase789.ps1 -Step Watch
```

- [Marché en direct](http://127.0.0.1:3000/d/binance-market) : clôture, volume de base, nombre de trades, anomalies, probabilité et classe de risque à +5 min pour BTCUSDT et ETHUSDT.
- [État du pipeline](http://127.0.0.1:3000/d/binance-health) : date de l’export, nombre de lignes exportées et âge de la dernière bougie.
- `RestoreModel` réutilise le Random Forest livré, sans écraser un modèle ou des métriques déjà en place. Sur une installation sans artefact livré, exécutez `Converge` puis `Train` pour entraîner.
- `Watch` tourne dans le terminal : chaque cycle écrit les vrais résultats Delta de manière atomique, puis attend au moins 30 s avant le cycle suivant. Ne lancez pas `Refresh` en parallèle. Ctrl+C arrête le rafraîchissement, pas la collecte.
- Sans historique live contigu, comptez environ 65 minutes de bougies réelles clôturées. Une prévision expirée est masquée ; les heures de décision et de fin d’horizon restent visibles. La courbe affiche les dernières valeurs au moment où Prometheus les a collectées, pas un historique OHLC reconstitué.
- Grafana est un lecteur anonyme local, lié à `127.0.0.1`. Ne l’exposez pas à un réseau. Aucune transaction financière n’est exécutée.

La validation live consiste à voir une probabilité fraîche et une heure de décision qui avance pour chaque paire. Une classe 0 est une prédiction valide. Les probabilités ne sont pas calibrées.

## Version consolidée
Consulter `docs/delivery/START_HERE.md` : l'instantané opérationnel n'est pas inclus et `Train` puis `VerifyHoldout` sont recommandés avant `Watch`. `Watch -PublishSuperset` publie le snapshot réel dans PostgreSQL après le setup local. Un résultat est masqué si expiré ou non enregistré avant l'échéance. Les anciens résultats du dossier evidence ne sont pas servis en live.
