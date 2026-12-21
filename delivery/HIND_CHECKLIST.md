# Validation indépendante — Hind

La PR #2 (`asmaa/release-v1`) a déjà été fusionnée dans `main` (`443e31d`) avant cette validation. Valider la branche et le commit exacts annoncés par Asmaa au moment du transfert ; les relever avant de commencer.

- [ ] Cloner `https://github.com/Userhilal/binance-market-intelligence.git` avec la branche annoncée, vérifier que `git rev-parse HEAD` est le commit annoncé et que l’état Git est propre.
- [ ] Vérifier le ZIP fourni et son SHA-256 selon [GUIDE.md](GUIDE.md) ; aucune donnée ou modèle à récupérer sur le PC d’Asmaa.
- [ ] Vérifier Python 3.12, Docker Linux 3 CPU / 7,76 Gio, disque et Internet ; lancer `delivery.ps1 -Action Install`, puis `Start`.
- [ ] Ouvrir Grafana et Superset aux ports indiqués. Utiliser les secrets générés localement, jamais ceux d’Asmaa.
- [ ] Exécuter `Demo -Seconds 600`, relever le code de sortie et le gate live, les effectifs BTC/ETH, la fraîcheur, les provenances, les prévisions enregistrées avant échéance et leurs résultats après horizon. Pas d’alerte exigée artificiellement.
- [ ] Exécuter `Live` pendant au moins 30 minutes. Relever dans `.delivery/evidence/<session>/checks-summary.json` les réussites et échecs, au démarrage et en régime établi (contrôles après publication `gate-*.json` et toutes les 60 s `check-*.json`), et dans Superset (tableau de bord « Binance Market Intelligence — Surveillance du marché », onglet rouvert) l’état 🟢 ACTUELLE, l’âge des bougies (≈ 3 min) et une prévision « Valide jusqu’à … · préavis réel … s » et, entre deux prévisions, « Aucune prévision actuellement valide » sans point à 0. Le gate ne peut pas réussir dans les ~10 premières minutes.
- [ ] Depuis une seconde fenêtre, `StopLive` : noter la durée (attendue < 1 min). Relancer `Live`, fermer brutalement sa fenêtre, puis `StopLive` : l’état doit devenir INTERROMPUE sans blocage.
- [ ] Contrôle hors ligne : `.\.venv\Scripts\python.exe tests/verify_history.py --models` doit passer (référence d’anomalies liée aux modèles livrés).
- [ ] Exécuter `Verify` : noter la session jugée (mode, date, dossier) et son résultat. Puis `Stop`, puis `Resume -Seconds 600` ; vérifier conservation des données/checkpoints, absence de doublons et nouvelles observations. Terminer par `Stop`.
- [ ] Reporter date UTC, machine, commit, commandes/codes, erreurs exactes et captures réelles ; relire les journaux pour retirer les secrets.

Décision Hind : **accepté / accepté avec réserves / bloqué** ; exigences non satisfaites et corrections attendues : …

Un code Demo/Verify **2** signifie gate live non satisfait. Il empêche d’annoncer la conformité live complète. La fusion dans `main` est déjà faite ; pas d’étiquette de livraison professeur avant décision explicite et correction des blocages retenus.
