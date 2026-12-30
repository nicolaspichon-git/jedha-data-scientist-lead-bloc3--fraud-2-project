*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===
`producer`: `README`
---

# Le producteur de transactions temps-réelles

## Sommaire

1. [Présentation](#1-présentation)
2. [Démarrage rapide](#2-démarrage-rapide)
3. [Utilisation de l'API](#3-utilisation-de-lapi)
4. [Configuration](#4-configuration)
5. [Fonctionnement : le rejeu](#5-fonctionnement--le-rejeu)
6. [Tests et qualité](#6-tests-et-qualité)
7. [Déploiement](#7-déploiement)
8. [Structure du projet](#8-structure-du-projet)
9. [Limites](#9-limites)
10. [Crédits, licence et références](#10-crédits-licence-et-références)
- [Annexe : déploiement Scaleway](#annexe--déploiement-scaleway)

---

## 1. Présentation

Ce service HTTP simule un flux de paiements par carte en temps réel. Il remplace le simulateur de l'énoncé \[R4\] et alimente le système de détection de fraude du projet.

Il rejoue le jeu de données `fraudTest` dans l'ordre chronologique, décalé jusqu'au présent d'un nombre entier de semaines. Le jour de la semaine, l'heure et les intervalles entre transactions sont donc ceux de 2020. Le service ne conserve aucun état : deux appels avec les mêmes arguments renvoient le même contenu, même après un redémarrage du serveur.

Il réalise le **contrat de producteur spécifié dans B32-D1, §1.1.6**. C'est un outil de démonstration, qui ne fait pas partie du système livré.

| Technologie | Usage |
| --- | --- |
| Python 3.11 | langage |
| FastAPI, Gunicorn et Uvicorn | service HTTP |
| pandas | lecture du corpus et forme de la réponse |
| slowapi | limite de débit |
| Docker | image du service, tests |
| Scaleway Serverless Containers | hébergement |

---

## 2. Démarrage rapide

### Prérequis

- Windows et PowerShell, pour le script `fd-producer.ps1` ;
- Docker Desktop, démarré ;
- un accès à Internet et 150 Mo libres pour le corpus, téléchargé une seule fois.

### Lancer une instance locale

Depuis `step-2/producer/` :

```powershell
Copy-Item .env-example .env          # la première fois seulement : écrase un .env existant
.\fd-producer.ps1 corpus             # télécharge le corpus dans data\cache (150 Mo), ou le vérifie s'il y est déjà
.\fd-producer.ps1 build              # construit l'image, corpus compris
.\fd-producer.ps1 run                # démarre le service (Ctrl+C pour l'arrêter)
```

### Vérifier

- http://localhost:4000/status affiche l'état du rejeu ;
- http://localhost:4000/docs donne la documentation interactive de l'API.

### Les autres commandes

```powershell
.\fd-producer.ps1 test               # tests unitaires, dans un conteneur python:3.11-slim (-Local : dans ce Python)
.\fd-producer.ps1 lock               # résout requirements.txt dans requirements.lock (docker)
.\fd-producer.ps1 corpus             # télécharge ou vérifie le corpus
.\fd-producer.ps1 build              # construit l'image aia-fraud-2-producer
.\fd-producer.ps1 run                # instance locale : http://localhost:4000/docs
.\fd-producer.ps1 run -Detach -Cache # en arrière-plan, corpus gardé dans data\cache
.\fd-producer.ps1 status             # état de l'instance détachée et son /status
.\fd-producer.ps1 logs -Follow       # ses journaux
.\fd-producer.ps1 stop               # l'arrête
.\fd-producer.ps1 deploy             # Scaleway : construit, pousse, déploie (accès privé)
.\fd-producer.ps1 cloud-status       # Scaleway : état du conteneur et son /status
```

`.\fd-producer.ps1` sans argument liste les commandes. Le script refuse de lancer une instance sans `.env`, ou si une variable `AWS_*` y porte des guillemets.

### Sans le script

```powershell
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest                 # tous les tests, hors ligne
python app.py                    # http://localhost:4000/docs (lit .env, en développement seulement)

docker build -t aia-fraud-2-producer .
docker run --rm -p 4000:4000 --env-file .env -e PRODUCER_AUTH_TOKEN= -v "$HOME/.aws:/home/producer/.aws:ro" -v "${PWD}/data/cache:/home/app/data/cache" aia-fraud-2-producer
```

Le conteneur tourne sous un utilisateur sans privilège (`producer`) : la configuration AWS se monte donc dans `/home/producer/.aws`. Ni `.env` ni les tests n'entrent dans l'image (`.dockerignore`). L'image contient le corpus : `fraudTest.csv` et son empreinte sont copiés depuis `data/cache/`, que `build` exige ; une instance sans `PRODUCER_CORPUS_BUCKET` le lit alors dans l'image, sans clé AWS.

La commande `corpus` télécharge le fichier depuis l'adresse publique \[R3\], sans clé AWS, et contrôle son empreinte SHA-256 avant de le placer dans `data\cache\`. Si cette adresse ne répond plus, placer `fraudTest.csv` à la main dans ce dossier, puis relancer `corpus` : la commande vérifie le fichier et crée `fraudTest.csv.sha256`.

---

## 3. Utilisation de l'API

### Exemple

```powershell
curl.exe "http://localhost:4000/current-transactions?limit=1"
```

La réponse est une chaîne JSON qui contient elle-même du JSON, comme celle de l'API d'origine. Il faut donc la décoder deux fois :

```python
import json
import requests

response = requests.get("http://localhost:4000/current-transactions", 
				params={"limit": 1})
lines = json.loads(response.json())
```

Résultat décodé (valeurs fictives, colonnes abrégées) :

```json
{
  "columns": ["cc_num", "merchant", "category", "amt", "...", "trans_num", "is_fraud", "current_time"],
  "index": [1],
  "data": [["3573030041201292", "fraud_Sporer-Keebler", "personal_care", 29.84, "...", "t1-r0", 0, 1797811230000]]
}
```

Sans `since`, l'appel porte sur la dernière minute. `data` est vide si aucune transaction n'est due dans cet intervalle.

### `GET /current-transactions`

```
GET /current-transactions?since=<epoch millisecondes UTC>&limit=<n>
```

| Cas                                                   | Réponse                                                                                                                                                                                                                                                                                                                                                                                                                             |
| ----------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| cas nominal                                           | **200** : les transactions dues dans `] since ; now ]`, de 0 à `limit` lignes, ordonnées par `current_time`                                                                                                                                                                                                                                                                                                                        |
| sans `since`                                          | la dernière minute (`since = now − 60 s`)                                                                                                                                                                                                                                                                                                                                                                                           |
| `limit`                                               | au plus `limit` lignes, les plus anciennes, sans jamais séparer deux lignes de la même milliseconde ; le reste se redemande à partir de la dernière `current_time` reçue. `limit` < 1 : **422**. Par défaut **100**. Le client doit fixer sa propre valeur (le système envoie 2 000). `served` compte les lignes envoyées |
| `since` antérieur au début du rejeu                   | ramené au début du rejeu                                                                                                                                                                                                                                                                                                                                                                                                            |
| `since` plus ancien que `PRODUCER_MAX_WINDOW_SECONDS` | **422** ; le message indique comment corriger l'appel                                                                                                                                                                                                                                                                                                                                                                                                             |
| plage de base épuisée, `PRODUCER_ON_EXHAUSTED=error`  | **410**, avec la date de fin                                                                                                                                                                                                                                                                                                                                                                                                        |
| au-delà de la limite de débit                         | **429**                                                                                                                                                                                                                                                                                                                                                                                                                             |

Chaque ligne porte les colonnes de `fraudTest.csv`, aux ajustements suivants près :
- moins `trans_date_trans_time` et `unix_time`, 
- plus `current_time` : l'instant où la transaction arrive dans le rejeu (date d'origine + décalage), en millisecondes epoch UTC. 
- `is_fraud` est conservé, comme dans l'original : il sert de source de verdicts au système.

Le client garde la dernière `current_time` reçue et redemande à partir d'elle. Il évite ainsi les doublons et récupère, après une panne, les lignes manquées (dans la limite de `PRODUCER_MAX_WINDOW_SECONDS`).

### `GET /status`

L'état du rejeu à cet instant : début du rejeu (`T0`) et de la source (`S0`), décalage en jours, plages de base et de réserve, facteur de charge, tour en cours, date d'origine correspondant à maintenant, épuisement, nombre de transactions servies depuis le démarrage.

### Autres routes

`GET /docs` : la documentation OpenAPI ; `GET /` : la page d'accueil de l'original.

---

## 4. Configuration

Le service lit tous ses réglages dans des variables d'environnement. Une valeur vide vaut la valeur par défaut, sauf `PRODUCER_RATE_LIMIT`, qu'une valeur vide désactive. Une paire de guillemets autour d'une valeur est retirée, comme le fait `python-dotenv` et contrairement à `docker run --env-file`. Une valeur invalide arrête le démarrage. Un nom de variable inconnu est ignoré, et la valeur par défaut reste en place.

| Variable | Défaut | Rôle |
| --- | --- | --- |
| `PRODUCER_REPLAY_STARTING_TIMEPOINT` | `2026-12-14T00:00:00Z` | `T0`, instant réel où commence le rejeu (ISO 8601 ; sans fuseau, lu en UTC) |
| `PRODUCER_SOURCE_STARTING_TIMEPOINT` | `2020-06-22T00:00:00Z` | `S0`, instant du corpus où commence la plage de base (ISO 8601) ; même jour et même heure que `T0` |
| `PRODUCER_BASE_WEEKS` | `13` | longueur de la plage de base |
| `PRODUCER_RESERVE_WEEKS` | `14` | longueur de la réserve |
| `PRODUCER_LOAD_FACTOR` | `1` | facteur de surcharge |
| `PRODUCER_MAX_WINDOW_SECONDS` | `86400` | âge maximal de `since`, en secondes ; au-delà, 422 |
| `PRODUCER_ON_EXHAUSTED` | `error` | `error` ou `restart` (à positionner en exploitation) |
| `PRODUCER_RATE_LIMIT` | `10/minute` | limite de débit, syntaxe `slowapi` |
| `PORT` | `4000` | port d'écoute |
| `PRODUCER_CORPUS_KEY` | `kaggle-datasets/fraudTest.csv` | clé S3 du corpus ; son nom de fichier est celui du cache |
| `PRODUCER_CACHE` | `data/cache` | dossier du cache local |
| `PRODUCER_CORPUS_BUCKET` | --- | bucket S3 privé ; absent, le service lit le cache seul |
| `AWS_PROFILE` | --- | lu par `boto3` (ou `AWS_ACCESS_KEY_ID`…) ; **sans guillemets** |

`PRODUCER_AUTH_TOKEN` peut aussi figurer dans `.env`. Ce n'est pas un réglage du service : seule la commande `cloud-status` la lit, pour interroger le producteur déployé. `run` ne la transmet pas au conteneur local.

Le nom du bucket contient un numéro de compte AWS : il se renseigne dans `.env`, qui n'est pas versionné. Au premier téléchargement, l'empreinte SHA-256 du corpus est notée à côté du fichier (`.sha256`) ; un fichier modifié ensuite provoque une erreur au démarrage.

---

## 5. Fonctionnement : le rejeu

### Le décalage et les plages

```
D = T0 − S0                       (un nombre entier de semaines, vérifié au démarrage)
source servie = ] since − D ; now − D ]
current_time  = date d'origine + D
```

- **Plage de base** : `fraudTest` du lundi 22 juin au dimanche 20 septembre 2020 (13 semaines), rejouée à partir du lundi 14 décembre 2026. Environ 2 730 transactions par jour, une toutes les 32 s en moyenne (≈ 38 s la nuit, ≈ 25 s le jour), dont 0,43 % de fraudes (≈ 12 par jour).
- **Réserve** : les 14 semaines suivantes (21 septembre → 27 décembre 2020), utilisées seulement par la surcharge.
- **Fin de la base** : `PRODUCER_ON_EXHAUSTED=error` répond 410 ; `restart` recommence la base, décalée de 13 semaines de plus, et suffixe les `trans_num` par `-r1`, `-r2`… pour qu'ils restent uniques. Le premier tour est suffixé lui aussi (`-r0`) : un `trans_num` du flux diffère donc toujours de celui du corpus (décision du 9 décembre). Le tour en cours se calcule depuis l'horloge (`(t − T0) // 13 semaines`).

### La surcharge

La **surcharge ×k** (`PRODUCER_LOAD_FACTOR`) ajoute `k − 1` flux au flux de base. Le flux `j` sert la même heure du même jour de la semaine, `13 + j − 1` semaines plus loin dans `fraudTest`, c'est-à-dire dans la réserve. Aucune transaction n'est servie deux fois pendant un essai.

- Le facteur possible diminue à mesure que la base avance : **×15** au début, **×2** à la fin ; les flux qui sortiraient de la réserve sont omis.
- Deux essais à ×k doivent être espacés d'au moins `k − 1` semaines.

Sur le producteur déployé, l'essai se règle au déploiement :

```powershell
.\fd-producer.ps1 deploy -LoadFactor 3    # commence l'essai, à ×3
.\fd-producer.ps1 cloud-status            # load_factor : 3
.\fd-producer.ps1 deploy                  # termine l'essai : retour à ×1
```

### La lecture du corpus

Le fichier n'est pas chargé en mémoire. Au démarrage, le service le parcourt une fois et note la position du début de chaque jour (194 jours, 0,4 s). Un appel ne lit ensuite que les jours qu'il couvre. Les derniers jours lus restent en cache : un appel d'une minute prend 2 ms, une fenêtre de 24 h en prend 32.

Le fichier **doit être trié par date** : une ligne antérieure à la précédente arrête le démarrage. Les dates de `fraudTest` sont lues en UTC. `cc_num` et `zip` sont lus comme du texte.

---

## 6. Tests et qualité

```powershell
.\fd-producer.ps1 test               # tests unitaires, dans un conteneur
.\fd-producer.ps1 lint               # ruff, dans le Python local
```

Les tests tournent dans un conteneur `python:3.11-slim`, avec les versions de `requirements.lock` et `requirements-dev.txt` : sur ce poste, le contrôle d'application intelligent de Windows bloque les extensions compilées de pandas, et les tests ne s'exécutent pas dans le Python local. Le premier lancement télécharge les paquets (cache pip dans un volume nommé), les suivants non. `-Local` revient au Python local.

### Dépendances figées

`requirements.txt` fixe en `==` la version des dépendances directes. `requirements.lock` fixe celle de toutes les dépendances, y compris indirectes. La commande `lock` le calcule dans un conteneur jetable `python:3.11-slim` (linux/amd64, comme l'image déployée).

Le `Dockerfile` installe `requirements.lock` : deux constructions du même commit installent les mêmes versions. Après toute modification de `requirements.txt`, lancer `lock`, puis `test`, puis `build`.

---

## 7. Déploiement

Le producteur est hébergé sur *Scaleway Serverless Containers*, dans un conteneur unique dont l'accès demande une clé. Une commande construit l'image, la pousse dans un registre privé et met le conteneur à jour :

```powershell
.\fd-producer.ps1 deploy             # déploie la version commitée
.\fd-producer.ps1 cloud-status       # vérifie l'état du conteneur et la version en service
```

Les prérequis, le branchement au système et l'exploitation sont décrits dans l'[annexe](#annexe--déploiement-scaleway).

---

## 8. Structure du projet

| Emplacement | Rôle |
| --- | --- |
| `app.py` | le point d'entrée : lit l'environnement, construit le service |
| `fd-producer.ps1` | les commandes de l'opérateur : tests, corpus, image, instance locale, déploiement |
| `src/settings.py` | les réglages, depuis l'environnement |
| `src/replay.py` | la correspondance temps réel → corpus : décalage, tours, surcharge ; sans accès aux fichiers ni au réseau |
| `src/corpus.py` | le corpus : cache, index des jours, lecture d'une plage |
| `src/fetch.py` | le téléchargement depuis S3 et le contrôle d'empreinte |
| `src/transaction.py` | le corps de la réponse |
| `src/service.py` | l'application FastAPI : routes, erreurs, limite de débit, état public (`app.state`) |
| `tests/` | les tests : un fichier par module, plus le contrat HTTP (`test_app.py`) |
| `static/`, `template/` | la page d'accueil de l'original et l'icône |
| `archive/vendor/` | le code d'origine du cours, pour mémoire |

---

## 9. Limites

- **Variables du modèle sans fenêtre de temps.** Le rejeu commence six ans après l'historique d'entraînement (`fraudTrain`) ; les variables d'historique du porteur sont cumulées depuis la première transaction connue, sans fenêtre de temps, et ne sont donc pas faussées par cet écart. En contrepartie, le  modèle n'a pas de variable de vélocité (nombre de transactions dans la
  dernière heure, par exemple).
- **Surcharge.** Pendant un essai, un même porteur apparaît plus souvent : ses variables d'historique en sont faussées le temps de l'essai.
- **Un seul processus.** Le compteur `served` et la limite de débit sont propres à chaque processus ; l'image en lance un (`--workers 1`).

---

## 10. Crédits, licence et références

- **Auteur** : Nicolas Pichon, pour le projet du bloc de compétence *BC03* de la certification *RNCP 38777* (*Architecte IA*), dans le cadre de la formation *AI Lead* (Jedha, juin-juillet 2026).
- **Code d'origine** : le code du service dérive du code de l'application \[R4\] ; il reprend le format de la réponse (encodage `split` de pandas, etc.), le principe de la page d'accueil et celui de la limite de débit. Le code original est conservé dans `archive/vendor/`.
- **Données** : jeu de données synthétique publié sur [Kaggle](https://www.kaggle.com/datasets/kartik2112/fraud-detection) \[R3\].
- **Licence** : projet réalisé dans le cadre d'une certification. Aucune licence de réutilisation n'est accordée. Le code d'origine \[R4\] reste la propriété de son auteur.

- \[R3\] [Fraudulent Payments full dataset](https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv)
- \[R4\] [Real-time payment API](https://huggingface.co/spaces/sdacelo/real-time-fraud-detection)

---

## Annexe : déploiement Scaleway

Le producteur tourne sur *Scaleway Serverless Containers* (lot L5B) : une image dans un registre privé, un conteneur unique, en **accès privé**. Le déploiement passe par `fd-producer.ps1` et la CLI Scaleway, sans Terraform : le producteur est une source externe au système. Coût estimé : 6 à 7 € par mois à la taille retenue (250 mvCPU, 512 Mo), 15 à 17 € à 560 mvCPU et 1 Go, registre compris ; journaux et mesures gratuits dans la durée de conservation par défaut.

### Prérequis (une fois)

1. **CLI Scaleway** : `winget install Scaleway.cli`. La commande installée s'appelle `scaleway-cli` (`scw` si elle est installée à la main) ; le script accepte les deux. Rouvrir PowerShell, puis `scaleway-cli version`.
2. **Clé d'API personnelle** (console, *IAM → API keys*, porteur : soi-même), puis `scaleway-cli init` : clé secrète, projet du déploiement, région `fr-par`, zone `fr-par-1`. Vérifier avec `scaleway-cli info`.
3. **Accès privé** (console, *IAM*) :
   - une **application** : `aia-fraud-2-ingestion` ;
   - une **politique** dont elle est le principal, avec une règle portant sur **le projet du déploiement** (et non sur l'organisation) : *Serverless → Containers → `ContainersPrivateAccess`* ;
   - une **clé d'API de l'application** (*Generate API key*, porteur : *An application*) : sa **Secret Key**, affichée une seule fois, va dans le `.env` du producteur, sans guillemets : `PRODUCER_AUTH_TOKEN=<clé>`. `cloud-status` la lit dans ce fichier. Le client reçoit la même clé. Une clé secrète perdue ne se récupère pas : en générer une nouvelle, puis supprimer l'ancienne. L'Access Key (`SCW…`) est un identifiant ; le projet ne l'utilise pas.

   La clé personnelle sert à la CLI, pour gérer les ressources. Celle de l'application, utilisée par le client, autorise seulement l'appel du conteneur privé.
4. **Le corpus dans le cache** : `data\cache\fraudTest.csv` et `fraudTest.csv.sha256`, que l'image embarque. S'ils manquent, lancer `.\fd-producer.ps1 corpus`.

### Déployer

```powershell
.\fd-producer.ps1 deploy                   # fenêtre de reprise de 5 jours (rattrapage)
.\fd-producer.ps1 cloud-status             # état du conteneur et son /status, avec la clé de .env
```

**Étiquette de l'image.** Elle a la forme `aaaammjj-hhmm-<commit court>`, par exemple `20261215-1630-3f2a9c1`. La date permet de trier les images, le commit identifie leur contenu.

- **Contrôle avant construction** : `deploy` **refuse** de construire si ce que l'image copie (`Dockerfile`, `requirements.lock`, `app.py`, `src/`, `static/`, `template/`) diffère du commit, fichiers non suivis compris. Il faut alors commiter, ou ajouter `-AllowDirty` ; l'étiquette finit dans ce cas par `-dirty`.
- **Commit de l'image en service** : le conteneur le reçoit dans `PRODUCER_REVISION`. `/status`, et donc `cloud-status`, l'affiche dans `revision` (`unknown` pour une instance locale).
- **Commit d'une image quelconque** : il est inscrit dans le label `org.opencontainers.image.revision`, que lit `docker inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' <image>`.

`deploy` crée ce qui manque, ou le met à jour :

| Étape | Ressource |
| --- | --- |
| registre privé | `aia-fraud-2` (`-RegistryNamespace`) |
| image | construite en `linux/amd64`, étiquette `aaaammjj-hhmm-<commit court>`, poussée |
| espace de noms | `ns-aia-fraud-2-producer` (`-Namespace`) |
| conteneur | `producer` : une instance (`min = max = 1`), 250 mvCPU et 512 Mo (`-MvCpu`, `-Memory`), port 4000, `privacy=private`, HTTPS forcé ; `PRODUCER_ON_EXHAUSTED=restart`, `PRODUCER_MAX_WINDOW_SECONDS` (`-MaxWindowSeconds`, 432 000 par défaut), `PRODUCER_LOAD_FACTOR` (`-LoadFactor`, 1 par défaut) |

Il affiche l'adresse du point d'accès. Le conteneur ne contient aucun secret. La clé est enregistrée dans la configuration du système.

**Accès privé et point d'accès public.** Scaleway sépare deux réglages : la *confidentialité* (`privacy=private` : tout appel sans clé IAM valide reçoit un 403) et les *points d'accès* (public, joignable depuis Internet ; privé, joignable seulement depuis un réseau privé Scaleway). Le conteneur est privé sur son point d'accès public : l'instance où tourne Airflow n'est rattachée à aucun réseau privé, et l'opérateur interroge aussi le producteur depuis son poste (`cloud-status`). Vérification : un appel sans clé à `/status` doit répondre 403.

`deploy` suit l'API Serverless Containers v1 (arguments `image`, `mvcpu-limit`, `memory-limit-bytes` écrit avec son unité, `https-connection-only`) : la création et la mise à jour déploient d'elles-mêmes, et le script attend l'état `ready`.

### Brancher un client

Le client a besoin de deux éléments :

- **l'adresse** : `https://<domaine>/current-transactions`, affichée à la fin de `deploy` ;
- **la clé d'API de l'application**, à envoyer dans l'en-tête `X-Auth-Token` de chaque appel.

Un **403** signifie que la clé manque ou est refusée (politique absente, mauvais projet). Le README du système indique où renseigner ces deux valeurs dans le système de détection.

### Exploiter

- **Fenêtre de reprise** : `deploy` la règle à 5 jours, pour qu'une longue panne ne perde aucune transaction. `-MaxWindowSeconds` permet de la changer ; le contrat demande au moins 24 heures (86 400 s).
- **Nouvelle version** du code : la commiter, puis `.\fd-producer.ps1 deploy` (nouvelle image, redéploiement).
- **Journaux et mesures** : console, conteneur `producer`, onglets *Logging* et *Metrics* (Cockpit).
- **Choix de la taille** : 250 mvCPU et 512 Mo, d'après les mesures du 10 décembre. La mémoire augmente pendant les 16 premiers jours, le temps de remplir le cache du corpus, puis se stabilise. Elle dépasse légèrement 160 Mo après 10 jours. Au démarrage, le processeur atteint 40 % de 560 mvCPU, ou 70 % de 250 mvCPU (≈ 175 mvCPU). Avec 512 Mo, Scaleway ne propose que 250 ou 400 mvCPU.
- **À surveiller pendant un long rattrapage** :
  - si le processeur reste à 100 % pendant plusieurs minutes, lancer `deploy -MvCpu 400` ;
  - si le conteneur redémarre seul, il manque de mémoire : lancer `deploy -Memory 1GB`. Les signes sont une courbe de mémoire qui retombe à zéro, le corpus rechargé dans les journaux et `served` revenu à 0.
- **Changer la taille dans la console** : c'est possible sans recréer le conteneur. Il est redéployé à la même adresse, et `served` revient à 0.
  - Une mise à jour par `deploy` **garde la taille en place** tant que `-MvCpu` ou `-Memory` n'est pas donné.
  - Elle réapplique en revanche tous ses autres réglages : ne modifier dans la console ni les variables d'environnement ni la confidentialité.
  - La mémoire s'écrit en Go pour la CLI (`-Memory 0.5GB`, `-Memory 1GB`) ; `512MB` est refusé.
- **Rotation de la clé** : générer une nouvelle clé pour l'application, la donner au client et la mettre dans `.env`, vérifier que le client reçoit une réponse 200 et que `cloud-status` répond, puis révoquer l'ancienne. Pour le système de détection, voir « Rotation des secrets » dans son README.
- Comme l'accès est privé, `/status` et `/docs` ne s'ouvrent pas dans un navigateur : `cloud-status`, ou `curl -H "X-Auth-Token: <clé>" https://<domaine>/status`.
