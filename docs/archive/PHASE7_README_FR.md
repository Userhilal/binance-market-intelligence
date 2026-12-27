# Phase 7 — Final Lambda convergence acceptance

Ce patch ajoute un lanceur PowerShell et un vérificateur Spark. Il ne remplace aucun fichier existant et ne touche pas aux données Bronze/Silver/Gold sources ni aux checkpoints Kafka/Spark.

## Installation

Extraire le contenu du ZIP à la racine du projet `Binance_Market_Intelligence_Consolide`, en conservant les chemins `run_phase7_all.ps1` et `scripts/verify_phase7_convergence.py`.

## Exécution unique (Windows PowerShell 5.1)

Depuis la racine du projet :

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass -Force
.\run_phase7_all.ps1 -RecoveryMinutes 1200
```

Le script :

1. compile les scripts Phase 7 ;
2. récupère des bougies Spot clôturées directement depuis l'API publique Binance pour BTCUSDT et ETHUSDT ;
3. publie la convergence historique + live + backfill officiel dans `gold/binance_unified_candles` ;
4. vérifie l'unicité, les sources, la provenance, la priorité des sources, la conservation des gaps, la parité des 10 features causales et la preuve de parité des bougies officielles ;
5. écrit `monitoring/phase7_final_validation.json`.

## Important

- Aucun faux événement ni aucune bougie synthétique n'est généré.
- Les données `historical_replay` sont exclues du Gold unifié opérationnel.
- Les minutes manquantes restent manquantes ; elles ne sont pas interpolées.
- Les sources V3 et les checkpoints ne sont ni supprimés ni réinitialisés.
- Le script ne lance ni n'entraîne le modèle Phase 8 et ne modifie pas les modèles Phase 5.
- La preuve `evidence/exchange-candle-parity.json` est explicitement identifiée comme un rejeu historique réel, et non comme une validation continue du WebSocket.
- En cas d'échec, le script s'arrête sans déclarer Phase 7 PASS. Lire la première erreur et conserver les fichiers de données existants.
