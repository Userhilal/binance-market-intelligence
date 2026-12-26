# Binance · Grafana

La livraison utilise **Grafana + Prometheus**, sans Streamlit. Grafana affiche le marché en direct, le monitoring technique et le suivi des modèles. Aucune donnée de rejeu ne remplace une valeur live absente.

## Windows, depuis le dossier du projet

Si le producteur et Spark tournent déjà, **gardez-les ouverts**. Ne supprimez pas les volumes Docker. Après un redémarrage du PC, suivez [docs/RELANCE_BINANCE.md](../docs/RELANCE_BINANCE.md). Une installation neuve suit le guide `docs/delivery/README_FR.md`.

```powershell
docker compose -f monitoring/grafana/compose.yml up -d
.\run_phase789.ps1 -Step Watch
```

- [Marché en direct](http://127.0.0.1:3000/d/binance-market) : clôture, volume de base, nombre de trades, anomalies, probabilité et classe de risque à +5 min pour BTCUSDT et ETHUSDT.
- [Monitoring technique](http://127.0.0.1:3000/d/binance-health) : état des jobs Spark, débit, durée des micro-batchs, latence, messages Kafka en attente, enregistrements en quarantaine et redémarrages.
- [Suivi des modèles](http://127.0.0.1:3000/d/binance-models) : scores, taux d’alerte, dérive (PSI) des 21 variables et performance réelle des prévisions sur 24 h, recalculés toutes les 15 minutes par `monitoring/model_monitor.py`.
- Les modèles livrés se trouvent dans `models/`. `run_training.ps1` les réentraîne à partir des archives officielles.
- `Watch` tourne dans le terminal : une seule session Spark reste ouverte et exporte les vrais résultats Delta de manière atomique dès qu'une bougie, un score ou une prévision arrive, au plus tard toutes les 120 s. Le premier cycle dure une à deux minutes. Ne lancez pas `Refresh` en parallèle. Ctrl+C arrête le rafraîchissement, pas la collecte.
- Sans historique live contigu, comptez environ 65 minutes de bougies réelles clôturées. Une prévision expirée est masquée ; les heures de décision et de fin d’horizon restent visibles. La courbe affiche les dernières valeurs au moment où Prometheus les a collectées, pas un historique OHLC reconstitué.
- Grafana est un lecteur anonyme local, lié à `127.0.0.1`. Ne l’exposez pas à un réseau. Aucune transaction financière n’est exécutée.

La validation live consiste à voir une probabilité fraîche et une heure de décision qui avance pour chaque paire. Une classe 0 est une prédiction valide. Les probabilités ne sont pas calibrées.
