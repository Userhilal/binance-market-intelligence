# Utiliser l'application sur le PC d'Asmaa

Copie installée de référence : C:\IA-DEV\validation clean\bmi-rc1.
Branche asmaa/release-v1 (anciennement codex/release-rc1) ; projet bmi-rc1-validation-20261220.
Ne pas lancer en parallèle les anciens lanceurs d'une autre copie. Les copies et volumes sont préservés.

## Usage continu

Ouvrir PowerShell, Docker Desktop Linux étant démarré :

    Set-Location 'C:\IA-DEV\validation clean\bmi-rc1'
    .\delivery.ps1 -Action Live

Cette commande prépare les services existants puis collecte BTCUSDT et ETHUSDT sans durée automatique. Garder ce terminal ouvert. Le démarrage est terminé quand le journal annonce l'observation « continuous » et que le heartbeat du producteur progresse.
Le modèle return-1pct-v2 (21 variables) déjà vérifié est chargé ; aucun entraînement.
Les checkpoints existants sont repris. Les premières minutes après une coupure peuvent être incomplètes et mises en quarantaine.

- Grafana : http://127.0.0.1:20095/d/binance-health/
- Superset : http://127.0.0.1:20096/superset/dashboard/1/

Superset utilise le compte local déjà installé. Ne pas partager .delivery/.env. Les graphiques lisent PostgreSQL publié, pas directement Delta.
Start démarre seulement les services ; il ne lance pas la collecte.

## Arrêt et reprise

Dans un second terminal ouvert dans le même dossier :

    .\delivery.ps1 -Action Status
    .\delivery.ps1 -Action StopLive

StopLive demande au producteur de terminer et vider sa file Kafka, publie une dernière fois, puis arrête proprement les requêtes Spark. Les interfaces restent disponibles pour consulter les résultats enregistrés. Mesuré le 20 décembre 2026 : moins d'une minute.

Si la fenêtre PowerShell a été fermée brutalement, lancer la même commande StopLive (ou directement Live) : la session périmée est détectée, le producteur restant est arrêté proprement et la session est marquée « INTERROMPUE ». Les checkpoints sont conservés.

## Convergence différée

Pendant le live, une seule application Spark tourne. Les bougies, scores, prévisions et résultats à échéance sont publiés par elle. La reconstruction canonique de l'historique récent se lance à part, après StopLive :

    .\delivery.ps1 -Action Consolidate
Pour reprendre : .\delivery.ps1 -Action Live
Pour arrêter aussi les sept services de cette seule pile : .\delivery.ps1 -Action Stop
Aucune commande ne supprime les volumes.

## Démonstration bornée

    .\delivery.ps1 -Action Start
    .\delivery.ps1 -Action Demo -Seconds 600

À exécuter après StopLive, jamais avec une seconde collecte. Cette commande arrête automatiquement la collecte au terme de l'observation puis termine ses vérifications ; sa durée totale dépasse dix minutes. Resume conserve ce comportement borné pour compatibilité. Le gate peut échouer sans que le producteur ou les écritures Delta aient échoué.

## Comprendre l'écran

Heures UTC ; Superset affiche une heure glissante. Les graphiques et Grafana sont configurés pour une actualisation de 30 s.
Le tableau « État de la collecte et des prévisions », en haut, est recalculé à chaque affichage : ACTUELLE (bougie clôturée depuis moins de 5 min), EN RETARD, SANS SIGNAL, ARRÊTÉE, INTERROMPUE ou EN ÉCHEC. Il donne aussi la raison d'une prévision absente, l'état du contexte REST et celui du WebSocket.
Les anciennes données sont dans un second tableau de bord, « Historique enregistré · PAS DU LIVE ».
Une bougie affichée a normalement environ trois minutes : deux minutes de watermark, plus le calcul et la publication. Une prévision porte sur cinq minutes mais arrive à l'écran environ deux minutes avant son échéance.
live_stream désigne les transactions réellement reçues ; exchange_backfill les bougies officielles REST de contexte/réparation ; historical_holdout le test enregistré. Ces sources ne sont pas interchangeables.
Le statut « données actuelles » exige le heartbeat du producteur, des requêtes actives et des bougies/publications fraîches ; une requête active seule ne suffit pas. Une mesure absente reste indisponible.
Un panneau risque vide ne signifie pas un risque nul : le contexte peut manquer ou la prévision avoir dépassé son échéance. La cible reste le mouvement absolu de 1 % à cinq minutes réelles. Les probabilités ne sont pas calibrées ; aucun ordre de trading.

Ressources constatées : hôte 24 Go, quatre processeurs logiques ; Docker 7,76 Gio et trois CPU. Arrêter les anciennes piles Binance libère leurs ressources. Aucun changement global d'allocation n'a été appliqué. Ne pas entraîner ni reconstruire l'année historique pendant le live.
Les versions, dépendances et accès Internet restent ceux de GUIDE.md ; les corrections actuelles n'ajoutent aucune dépendance.


## Contrôle courant

Pendant la collecte, consulter le résultat horodaté dans .delivery/evidence/<session>/gate-*.json.
Le contrôle porte sur la vue effectivement publiée. Un échec n'est jamais remplacé par un ancien résultat.
Les résultats observés sont évalués au plus toutes les cinq minutes : le contrôle complet ne peut donc pas réussir dans les premières minutes d'une session.
Le délai d'inférence et le préavis réellement restant doivent être distingués de l'horizon métier de cinq minutes.
La vue live affiche les vrais résultats Gold ; les données historiques et le holdout restent conservés séparément.

Pour vérifier manuellement la vue courante :

    .\.venv\Scripts\python.exe tests/verify_live_acceptance.py

Cette commande ne relance ni Spark ni entraînement. Un code non nul indique les critères encore manquants ; ne pas l'interpréter comme une acceptation complète.
