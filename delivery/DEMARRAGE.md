# Démarrage — guide unique

Ce guide suffit pour installer et lancer le projet depuis un clone GitHub neuf, sous Windows. Les durées indiquées ont été **observées sur une installation propre faite sur le PC de développement** le 21 décembre 2026 (images Docker déjà en cache). Aucune autre machine n'a été testée.

## 1. Prérequis

| Élément | Exigence | Contrôle automatique |
|---|---|---|
| Windows + PowerShell | 5.1 ou ultérieur | — |
| Git | pour cloner | — |
| Python | **3.12**, accessible par `py -3.12` | Install s'arrête si Python 3.12 est absent |
| Docker Desktop | moteur Linux, **3 CPU et au moins 7,5 Gio** de mémoire | Install s'arrête avec un message explicite |
| Ports libres | 19092 à 19096 (par défaut) | Install s'arrête et nomme le port occupé |
| Disque | environ 20 Go libres | — |
| Internet | GitHub, Docker Hub, quay.io, PyPI, Maven Central, `stream.binance.com`, `data-api.binance.vision` | — |

Aucun compte ni aucune clé Binance n'est nécessaire.

## 2. Récupérer le projet

```powershell
git clone --branch asmaa/release-v1 https://github.com/Userhilal/binance-market-intelligence.git
cd binance-market-intelligence
Get-FileHash .\delivery\artifacts\bmi-rc1-data-models.zip -Algorithm SHA256
```

Tant que la pull request n'est pas fusionnée, la version livrée est sur la branche `asmaa/release-v1` : utilisez la commande ci-dessus telle quelle. Après la fusion dans `main`, `git clone https://github.com/Userhilal/binance-market-intelligence.git` (sans `--branch`) donne la même version.

Empreinte attendue : `E6B2673EFDBECFC92174CC70990F0B21AB86B47EECAD49CBC2AC79787CD4653F`.

## 3. Installer (une seule fois)

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Install
```

Install fait les opérations suivantes :

- crée `.venv` ;
- génère `.delivery/.env` avec des mots de passe aléatoires ;
- vérifie le package ;
- reconstruit les données historiques ;
- recharge le modèle RF et rejoue son jeu de test complet ;
- arrête ensuite les services.

Durée observée : **environ 10 min**. Prévoir davantage au premier téléchargement des images. Le message final attendu est `INSTALL_VERIFIED`.

Si un port est occupé, Install s'arrête sans rien créer. Recommencez alors avec une autre base de ports, **à la première installation seulement** :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Install -ProjectName bmi-rc1-prof -PortBase 21090
```

Les ports deviennent alors 21092 à 21096, et les actions suivantes réutilisent ce choix automatiquement.

## 4. Ouvrir les services (sans collecte)

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Start
```

Durée observée : **environ 2 min**. Start ouvre les tableaux de bord **mais ne collecte rien** : ils affichent seulement des données historiques ou « sans signal » tant que la collecte n'est pas lancée.

| Service | Adresse (ports par défaut) | Identifiant |
|---|---|---|
| Superset | http://127.0.0.1:19096/ | `admin` |
| Grafana | http://127.0.0.1:19095/ | aucun : lecture seule anonyme |

Pour afficher le mot de passe Superset local, généré par Install (à ne pas transmettre) :

```powershell
Select-String -Path .\.delivery\.env -Pattern '^SUPERSET_ADMIN_PASSWORD='
```

## 5. Lancer la collecte en direct

Dans une fenêtre PowerShell qui reste ouverte :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Live
```

Live collecte les trades BTCUSDT et ETHUSDT sans limite de durée. Délais observés sur ce PC :

- **première publication, avec prévision valide** : environ 8 min après la commande, sur une installation neuve ;
- **premier résultat observé** (une prévision arrivée à échéance) : environ 14 min ;
- **à la reprise** : premier contrôle réussi après environ 7 min.

Le contrôle d'acceptation s'exécute après chaque publication et toutes les 60 s. Ses résultats sont dans `.delivery/evidence/<session>/checks-summary.json`.

Limite connue : sur l'installation neuve, la dernière bougie avait 3 min d'âge à sa publication, et aucune absence de prévision valide n'a été détectée lors des contrôles sur 30 min. Sur la pile de référence, plus volumineuse, cet âge atteint 4 min 15 s et aucune prévision n'est valide pendant 42 % du temps. Le tableau de bord les affiche honnêtement comme « EN RETARD ».

## 6. Arrêter proprement

Depuis une **autre** fenêtre :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action StopLive
```

Durée observée : **20 à 50 s**. Données et checkpoints sont conservés. Une nouvelle commande `-Action Live` reprend là où la collecte s'était arrêtée.

Pour fermer aussi les services :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Stop
```

Stop conserve volumes, topics et données. Pour rouvrir les services, refaites Start.

## 7. Vérifier et consulter l'état

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Status
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\delivery.ps1 -Action Verify
```

Verify juge la **dernière session** et ne peut pas tourner pendant Live. Codes de sortie :

- **0** : réussie ;
- **1** : blocage d'exécution ;
- **2** : contrôle d'acceptation non satisfait.

## À ne pas faire

- Ne pas lancer `docker compose down -v` : cette commande effacerait les données.
- Ne pas lancer deux Live en même temps.
- Ne pas copier `.delivery/` d'une autre installation.

Détails techniques : [rapport technique](../docs/RAPPORT_TECHNIQUE.md) et [limites](LIMITS.md).
