# Validation indépendante — Hind

Branche : **codex/release-rc1**. Relever le commit exact annoncé dans la PR avant de commencer. Ne pas fusionner tant que les blocages ne sont pas analysés.

- [ ] Cloner `https://github.com/Userhilal/binance-market-intelligence.git` avec `--branch codex/release-rc1`, vérifier `git rev-parse HEAD` et un état Git propre.
- [ ] Vérifier le ZIP fourni et son SHA-256 selon [GUIDE.md](GUIDE.md) ; aucune donnée ou modèle à récupérer sur le PC d’Asmaa.
- [ ] Vérifier Python 3.12, Docker Linux 3 CPU / 7,76 Gio, disque et Internet ; lancer `delivery.ps1 -Action Install`, puis `Start`.
- [ ] Ouvrir Grafana et Superset aux ports indiqués. Utiliser les secrets générés localement, jamais ceux d’Asmaa.
- [ ] Exécuter `Demo -Seconds 600`, relever le code de sortie et le gate live, les effectifs BTC/ETH, la fraîcheur, les provenances, les prévisions enregistrées avant échéance et leurs résultats après horizon. Pas d’alerte exigée artificiellement.
- [ ] Exécuter `Verify`, `Stop`, puis `Resume -Seconds 600` ; vérifier conservation des données/checkpoints, absence de doublons et nouvelles observations. Terminer par `Stop`.
- [ ] Reporter date UTC, machine, commit, commandes/codes, erreurs exactes et captures réelles ; relire les journaux pour retirer les secrets.

Décision Hind : **accepté / accepté avec réserves / bloqué** ; exigences non satisfaites et corrections attendues : …

Un code Demo/Verify **2** signifie gate live non satisfait. Il empêche d’annoncer la conformité live complète. Pas de fusion/main ni d’étiquette de livraison professeur avant décision explicite et correction des blocages retenus.
