# Démonstration pour la soutenance

Durée : environ 10 minutes. Tout est réel : données publiques Binance, aucun rejeu, aucun ordre passé.

## 1. La veille

1. Mettre le PC sur secteur et désactiver la mise en veille (la collecte s’arrête quand le PC dort).
2. Vérifier au moins 3 Go libres sur le disque et fermer les autres projets Docker.
3. Lancer une fois la collecte pour vérifier la connexion :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Live
```

## 2. Trente minutes avant

Relancer la même commande `-Action Live` et laisser la fenêtre ouverte. Les premières prévisions demandent un contexte de 62 minutes ; il est lu sur l’API officielle de Binance, d’où un démarrage en quelques minutes au lieu d’une heure.

Ouvrir trois onglets :

| Onglet | Adresse | Accès |
|---|---|---|
| Superset | http://127.0.0.1:19096/ puis *Dashboards* | `admin`, mot de passe ci-dessous |
| Grafana technique | http://127.0.0.1:19095/d/binance-health | lecture seule |
| Grafana modèles | http://127.0.0.1:19095/d/binance-models | lecture seule |

```powershell
Select-String -Path .\.delivery\.env -Pattern '^SUPERSET_ADMIN_PASSWORD='
```

Contrôle : la case « État de la chaîne » de Grafana doit être verte.

## 3. Déroulé conseillé

| Temps | Montrer | Dire |
|---|---|---|
| 1 min | [Schéma d’architecture](architecture-finale-corrigee.png) | Une chaîne historique et une chaîne en direct, un seul calcul des 21 variables |
| 2 min | Superset, « Vue d’ensemble » | Prix, volumes, anomalies et risque des deux marchés ; heures UTC |
| 2 min | Superset, « Analyse détaillée » | Changer le marché : cliquer dans la liste (ne pas taper), puis « Appliquer » ; survoler une bougie ; score comparé au seuil du modèle |
| 2 min | Grafana technique | Débit, retard Kafka, durée des lots, latence, incidents, mémoire |
| 1 min | Grafana modèles | Dérive et prévisions vérifiées après coup |
| 2 min | Terminal | Le suivi d’une vraie transaction, ci-dessous |

Suivi de vraies transactions, du WebSocket aux tableaux de bord. Compter 4 à 6 minutes, donc le lancer au début :

```powershell
.\.venv\Scripts\python.exe diagnostics\trace_end_to_end.py --output .delivery\evidence\trace-soutenance.json
```

La dernière ligne attendue est `END_TO_END_TRACE_PASSED`.

## 4. Questions probables

- **« Il n’y a aucune alerte. »** C’est normal sur un marché calme : le seuil retient environ 0,5 % des minutes les plus inhabituelles. Aucune anomalie n’est fabriquée. L’onglet détaillé garde les dernières alertes réelles.
- **« Pourquoi une prévision arrive-t-elle après deux à trois minutes ? »** Le système attend deux minutes les transactions en retard, puis calcule. La prévision reste valable jusqu’à la cinquième minute.
- **« Le modèle de risque est-il bon ? »** Il classe mieux que le hasard (ROC-AUC 0,877), mais 95 % de ses alertes sont fausses, car l’événement ne concerne que 0,25 % des minutes. Une règle simple de volatilité récente obtient une PR-AUC comparable.
- **« Quelle différence entre score, classe et probabilité ? »** Le score d’anomalie mesure à quel point une minute est inhabituelle ; ce n’est pas une probabilité. Le Random Forest donne une probabilité estimée, non calibrée. La classe vaut 1 quand cette probabilité atteint le seuil choisi sur la validation (88,9 %).
- **« Et si la connexion coupe ? »** Le producteur se reconnecte et relit les transactions manquantes sur l’API officielle, jusqu’à 100 000 par marché.

## 5. Plan de secours

- **Pas d’Internet :** montrer les captures de [evidence/version-finale](../evidence/version-finale/) et le rapport de suivi enregistré. Dire clairement qu’il s’agit de captures datées.
- **Un tableau reste vide :** recharger la page ; l’état et l’âge des données sont recalculés toutes les 30 secondes.
- **La collecte s’est arrêtée :** relancer `-Action Live` ; elle reprend où elle s’était arrêtée.

## 6. Arrêter

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action StopLive
```

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Stop
```

Les données et les points de reprise sont conservés.
