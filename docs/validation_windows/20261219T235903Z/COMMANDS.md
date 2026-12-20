# Commandes de livraison et codes observés

Les arguments exacts, dates UTC et codes des sous-commandes sont dans `clean-clone/commands.jsonl`. Les commandes asynchrones de reprise et leurs codes sont dans `clean-clone/resume-demo/processes.json`. Les secrets locaux restent exclus.

| Action | Commande exécutée | Résultat |
|---|---|---|
| Clone isolé | `git clone --no-local --branch codex/release-rc1 C:\IA-DEV\binance-market-intelligence "C:\IA-DEV\validation clean\bmi-rc1"` | 0 ; état Git propre ; pas de .env/.venv/données/snapshot |
| Clone réseau | `git clone --branch codex/release-rc1 --single-branch https://github.com/Userhilal/binance-market-intelligence.git "C:\IA-DEV\validation github\bmi-rc1"` | 0 ; même package et 81 SHA vérifiés |
| Première installation | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Install -ProjectName bmi-rc1-validation-20261220 -PortBase 20090` | Échec d’extraction chemins longs, corrigé et préservé ; reprise Install ensuite 0 |
| Démarrage | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Start` | 0 ; APIs HTTP 200, Superset initialisé |
| Démo initiale | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Demo -Seconds 600` | Traitement terminé ; gate 1 ; code du shell d’enveloppe observé 1 ; toutes les étapes opérationnelles 0 |
| Arrêt services | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Stop` | `STOP_EXIT=0`, volumes conservés |
| Reprise réelle | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Resume -Seconds 180` | `RESUME_EXIT=2` ; producteur et driver 0 ; contrôles persistés 0 ; gate 1 |
| Vérification finale | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Verify` | `VERIFY_EXIT=2` ; vérificateur persisté 0, gate antérieur 1 conservé |

Pour capturer le code natif dans une commande PowerShell englobante : conserver `$releaseStepExit=$LASTEXITCODE` immédiatement après l’appel, puis `exit $releaseStepExit`. Le code 2 signale le gate non satisfait ; ce n’est pas une acceptation complète.

Tests exécutés : `-m unittest discover -s tests -p test_*.py` (40), `-m unittest discover -s streaming/tests -p test_*.py` (17), `bash scripts/spark_batch.sh tests/verify_convergence_spark.py` (5). La reconstruction historique, le chargement RF et le rejeu du holdout complet sont des jobs Spark réels, pas des tests simulant ces opérations.

Aucun entraînement, nouvelle extraction du package ou réinstallation n’est exécuté lors de la reprise. Les bougies REST récentes servent de contexte/réparation avec provenance distincte. Aucun ordre de trading, push forcé, merge de main ou suppression de volume/topic/checkpoint.
