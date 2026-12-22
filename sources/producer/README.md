*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===

# Le producteur de transactions temps réel

Ce service remplace le simulateur de l'énoncé \[R4\]. Il rejoue `fraudTest` dans l'ordre chronologique, décalé jusqu'au présent d'un nombre entier de semaines : le jour de la semaine, l'heure et les intervalles entre transactions sont ceux de 2020. Il est *sans état* et *idempotent* : la même question donne toujours la même réponse, avant comme après un redémarrage.

Il dérive de l'API du cours, dont il garde la forme de réponse (le `split` pandas, doublement encodé en JSON), la page d'accueil et la limite de débit.

Il réalise le **contrat de producteur spécifié dans B32-D1, §1.1.6**. Ce README décrit comment ; le contrat dit ce que le système peut en attendre. Le producteur est un outil de démonstration : il ne fait pas partie du système livré et ne porte aucune marque de couverture.

---

## Le contrat

```
GET /current-transactions?since=<epoch millisecondes UTC>&limit=<n>
```

| Cas | Réponse |
| --- | --- |
| cas nominal | **200** : toutes les transactions dues dans `] since ; now ]`, de 0 à n lignes, ordonnées par `current_time` |
| sans `since` | la dernière minute (`since = now − 60 s`) |
| `limit` | au plus `limit` lignes, les plus anciennes, sans jamais séparer deux lignes de la même milliseconde ; le reste se redemande à partir de la dernière `current_time` reçue. `limit` < 1 : **422**. Par défaut **100**, volontairement petit : le client doit fixer le sien (le système envoie 2 000), et un client qui l'oublie se voit tout de suite, à son rattrapage lent. `served` compte alors exactement les lignes demandées et reçues |
| `since` antérieur au début du rejeu | ramené au début du rejeu |
| `since` plus ancien que `PRODUCER_MAX_WINDOW_SECONDS` | **422**, avec le remède |
| plage de base épuisée, `PRODUCER_ON_EXHAUSTED=error` | **410**, avec la date de fin |
| au-delà de la limite de débit | **429** |

Chaque ligne porte les colonnes de `fraudTest.csv`, aux ajustements suivants près :
- moins `trans_date_trans_time` et `unix_time`, 
- plus `current_time` : l'instant où la transaction arrive dans le rejeu (date d'origine + décalage), en millisecondes epoch UTC. 
- `is_fraud` est conservé, comme dans l'original : il sert de source de verdicts au système.

Le client garde la dernière `current_time` reçue et redemande à partir d'elle : il ne reçoit jamais deux fois la même ligne et, après une panne, il rattrape seul ce qu'il a manqué (dans la limite de `PRODUCER_MAX_WINDOW_SECONDS`).

```
GET /status
```

L'état du rejeu à cet instant : début du rejeu (`T0`) et de la source (`S0`), décalage en jours, plages de base et de réserve, facteur de charge, tour en cours, date d'origine correspondant à maintenant, épuisement, nombre de transactions servies depuis le démarrage.

`GET /docs` : la documentation OpenAPI ; `GET /` : la page d'accueil de l'original.

---

## Le rejeu

```
D = T0 − S0                       (un nombre entier de semaines, vérifié au démarrage)
source servie = ] since − D ; now − D ]
current_time  = date d'origine + D
```

- **Plage de base** : `fraudTest` du lundi 22 juin au dimanche 20 septembre 2020 (13 semaines), rejouée à partir du lundi 14 décembre 2026. Environ 2 730 transactions par jour, une toutes les 32 s en moyenne (≈ 38 s la nuit, ≈ 25 s le jour), dont 0,43 % de fraudes (≈ 12 par jour).
- **Réserve** : les 14 semaines suivantes (21 septembre → 27 décembre 2020), utilisées seulement par la surcharge.
- **Fin de la base** : `PRODUCER_ON_EXHAUSTED=error` répond 410 ; `restart` recommence la base, décalée de 13 semaines de plus, et suffixe les `trans_num` par `-r1`, `-r2`… pour qu'ils restent uniques. Le premier tour est suffixé lui aussi (`-r0`) : un `trans_num` du flux n'est jamais celui, nu, du corpus (décision du 9 décembre). Le tour en cours se calcule depuis l'horloge (`(t − T0) // 13 semaines`) : rien n'est mémorisé.

**Surcharge ×k** (`PRODUCER_LOAD_FACTOR`) : `k − 1` flux s'ajoutent au flux de base. Le flux `j` sert la même heure du même jour de la semaine, `13 + j − 1` semaines plus loin dans `fraudTest`, c'est-à-dire dans la réserve. Aucune transaction n'est servie deux fois pendant un essai.

- Le facteur possible diminue à mesure que la base avance : **×15** au début, **×2** à la fin ; les flux qui sortiraient de la réserve sont simplement omis.
- Deux essais à ×k doivent être espacés d'au moins `k − 1` semaines.

**Lecture du corpus.** Le fichier n'est pas chargé en mémoire : au démarrage, une lecture note la position du début de chaque jour (194 jours, 0,4 s) ; un appel ne lit que les jours qu'il couvre, et les derniers jours lus restent en cache (2 ms pour un appel d'une minute, 32 ms pour une fenêtre de 24 h). Le fichier **doit être trié par date** : une ligne antérieure à la précédente arrête le démarrage. Les dates de `fraudTest` sont lues comme de l'UTC ; `cc_num` et `zip` restent du texte.

---

## Réglages

Tous par variables d'environnement. Une valeur vide vaut la valeur par défaut, sauf `PRODUCER_RATE_LIMIT`, qu'une valeur vide désactive. Une paire de guillemets autour d'une valeur est retirée, comme le fait `python-dotenv` et contrairement à `docker run --env-file`. Une valeur invalide arrête le démarrage, comme un ancien nom de variable (`PRODUCER_REPLAY_START`, `PRODUCER_SOURCE_START`, `PRODUCER_MAX_WINDOW`, renommées le 9 décembre) : ignoré, il laisserait la valeur par défaut en place sans le dire.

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

Le bucket porte un numéro de compte AWS : il est dans `.env`, jamais dans un fichier versionné. Au premier téléchargement, l'empreinte SHA-256 du corpus est notée à côté du fichier (`.sha256`) ; un fichier modifié ensuite est signalé au démarrage au lieu d'être servi.

---

## Lancer

**Avec le script `fd-producer.ps1`**, depuis `step-2/producer/` (PowerShell, sur le modèle de `system/fd-manager.ps1`) :

```powershell
.\fd-producer.ps1 test               # tests unitaires, dans un conteneur python:3.11-slim (-Local : dans ce Python)
.\fd-producer.ps1 lock               # résout requirements.txt dans requirements.lock (docker)
.\fd-producer.ps1 build              # construit l'image aia-fraud-2-producer
.\fd-producer.ps1 run                # instance locale : http://localhost:4000/docs
.\fd-producer.ps1 run -Detach -Cache # en arrière-plan, corpus gardé dans data\cache
.\fd-producer.ps1 status             # état de l'instance détachée et son /status
.\fd-producer.ps1 logs -Follow       # ses journaux
.\fd-producer.ps1 stop               # l'arrête
.\fd-producer.ps1 deploy             # Scaleway : construit, pousse, déploie (accès privé)
.\fd-producer.ps1 cloud-status       # Scaleway : état du conteneur et son /status
```

**Les tests tournent dans un conteneur** `python:3.11-slim`, avec les versions de `requirements.lock` et `requirements-dev.txt` : sur ce poste, le contrôle d'application intelligent de Windows bloque les extensions compilées de pandas, et les tests ne peuvent même pas être collectés dans le Python local. Le premier lancement télécharge les paquets (cache pip dans un volume nommé), les suivants non. `-Local` revient au Python local.

**Dépendances figées.** `requirements.txt` fixe en `==` ce que le producteur déclare ; `requirements.lock` en est la résolution complète, dépendances indirectes comprises, calculée par `lock` dans un conteneur jetable `python:3.11-slim` (linux/amd64, comme l'image déployée). Le `Dockerfile` installe **le verrou** : deux constructions du même commit donnent la même image. Après toute modification de `requirements.txt` : `lock`, puis `test`, puis `build`.

`.\fd-producer.ps1` sans argument liste les tâches. Le script refuse de lancer une instance sans `.env`, ou si `AWS_*` ou `PRODUCER_CORPUS_BUCKET` y portent des guillemets.

**À la main**, l'équivalent :

```powershell
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest                 # 82 tests, hors ligne
python app.py                    # http://localhost:4000/docs (lit .env, en développement seulement)

docker build -t aia-fraud-2-producer .
docker run --rm -p 4000:4000 --env-file .env -v "$HOME/.aws:/home/producer/.aws:ro" -v "${PWD}/data/cache:/home/app/data/cache" aia-fraud-2-producer
```

Le conteneur tourne sous un utilisateur sans privilège (`producer`) : la configuration AWS se monte donc dans `/home/producer/.aws`. Ni `.env` ni les tests n'entrent dans l'image (`.dockerignore`). **Le corpus, si** (décidé le 9 décembre) : `fraudTest.csv` et son empreinte sont copiés depuis `data/cache/`, que `build` exige ; une instance sans `PRODUCER_CORPUS_BUCKET` le lit alors dans l'image, sans clé AWS.

---

## Déployer sur Scaleway

Le producteur tourne sur *Scaleway Serverless Containers* (lot L5.2) : une image dans un registre privé, un conteneur unique, en **accès privé**. Le déploiement passe par `fd-producer.ps1` et la CLI Scaleway, sans Terraform : le producteur est une source, pas une pièce du système. Coût estimé : 6 à 7 € par mois à la taille retenue (250 mvCPU, 512 Mo), 15 à 17 € à 560 mvCPU et 1 Go, registre compris ; journaux et mesures gratuits dans la durée de conservation par défaut.

### Prérequis (une fois)

1. **CLI Scaleway** : `winget install Scaleway.cli`. La commande installée s'appelle `scaleway-cli` (`scw` si elle est installée à la main) ; le script accepte les deux. Rouvrir PowerShell, puis `scaleway-cli version`.
2. **Clé d'API personnelle** (console, *IAM → API keys*, porteur : soi-même), puis `scaleway-cli init` : clé secrète, projet du déploiement, région `fr-par`, zone `fr-par-1`. Vérifier avec `scaleway-cli info`.
3. **Accès privé** (console, *IAM*) :
   - une **application** : `aia-fraud-2-ingestion` ;
   - une **politique** dont elle est le principal, avec une règle portant sur **le projet du déploiement** (et non sur l'organisation) : *Serverless → Containers → `ContainersPrivateAccess`* ;
   - une **clé d'API de l'application** (*Generate API key*, porteur : *An application*) : sa **Secret Key**, affichée une seule fois, va dans `system\.env`, sans guillemets : `PRODUCER_AUTH_TOKEN=<clé>`. Une clé secrète perdue ne se récupère pas : en générer une nouvelle, puis supprimer l'ancienne. L'Access Key (`SCW…`) n'est qu'un identifiant : rien ne la lit.

   Ne pas confondre les deux clés : la personnelle gère les ressources (CLI) ; celle de l'application ne sait qu'**appeler** le conteneur privé, et c'est la seule que reçoit le pipeline.
4. **Le corpus dans le cache** : `data\cache\fraudTest.csv` et `fraudTest.csv.sha256`, que l'image embarque. S'ils manquent, `.\fd-producer.ps1 run -Cache` une fois, avec `PRODUCER_CORPUS_BUCKET` dans `.env`.

### Déployer

```powershell
.\fd-producer.ps1 deploy                   # fenêtre de reprise de 5 jours (rattrapage)
.\fd-producer.ps1 cloud-status             # état du conteneur et son /status, avec la clé de system\.env
```

**L'image est étiquetée par le commit.** L'étiquette est `aaaammjj-hhmm-<commit court>` (par exemple `20261215-1630-3f2a9c1`) : la date garde le registre dans l'ordre, le commit dit ce que contient l'image ; il est aussi inscrit dans l'image (label `org.opencontainers.image.revision`). `deploy` **refuse** de construire si ce que l'image copie (`Dockerfile`, `requirements.lock`, `app.py`, `src/`, `static/`, `template/`) diffère du commit, fichiers non suivis compris : commiter d'abord, ou `-AllowDirty`, et l'étiquette finit alors par `-dirty`. Le conteneur reçoit aussi `PRODUCER_REVISION`, et `/status` (donc `cloud-status`) affiche `revision` : le commit qui répond réellement (`unknown` pour une instance locale). Pour retrouver le commit d'une image : `docker inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' <image>`.

`deploy` crée ce qui manque, ou le met à jour :

| Étape | Ressource |
| --- | --- |
| registre privé | `aia-fraud-2` (`-RegistryNamespace`) |
| image | construite en `linux/amd64`, étiquette datée `yyyyMMdd-HHmm`, poussée |
| espace de noms | `ns-aia-fraud-2-producer` (`-Namespace`) |
| conteneur | `producer` : une instance (`min = max = 1`), 250 mvCPU et 512 Mo (`-MvCpu`, `-Memory`), port 4000, `privacy=private`, HTTPS forcé ; `PRODUCER_ON_EXHAUSTED=restart`, `PRODUCER_MAX_WINDOW_SECONDS` (`-MaxWindowSeconds`, 432 000 par défaut) |

Il affiche l'adresse du point d'accès. Aucun secret n'est posé sur le conteneur : le corpus est dans l'image, et la clé reste côté système.

**Privé, mais sur un point d'accès public.** Scaleway sépare deux réglages : la *confidentialité* (`privacy=private` : tout appel sans clé IAM valide reçoit un 403) et les *points d'accès* (public, joignable depuis Internet ; privé, joignable seulement depuis un réseau privé Scaleway). Le conteneur est privé sur son point d'accès public : Airflow tourne sur le poste et ne pourrait pas joindre un point d'accès privé. C'est l'authentification qui protège l'accès. Vérification : un appel sans clé à `/status` doit répondre 403.

`deploy` suit l'API Serverless Containers v1 (arguments `image`, `mvcpu-limit`, `memory-limit-bytes` écrit avec son unité, `https-connection-only`) : la création et la mise à jour déploient d'elles-mêmes, et le script attend l'état `ready`.

### Brancher le système

1. `system/governance.yml` : `realtime.endpoint: https://<domaine>/current-transactions`.
2. `.\fd-manager.ps1 up`, pour que les conteneurs Airflow reçoivent `PRODUCER_AUTH_TOKEN`.
3. `dag_ingest` en pause, `.\fd-manager.ps1 ingest` : avant `T0`, « aucune transaction due » ; après, des lignes. Un **403** dit si la clé manque ou est refusée (politique absente, mauvais projet).

### Exploiter

- **Après le rattrapage** du grand redémarrage : `.\fd-producer.ps1 deploy -MaxWindowSeconds 86400`.
- **Nouvelle version** du code : la commiter, puis `.\fd-producer.ps1 deploy` (nouvelle image, redéploiement).
- **Journaux et mémoire** : console, conteneur `producer`, onglets *Logging* et *Metrics* (Cockpit). Mesuré le 10 décembre : 160 Mo de mémoire au plateau ; au démarrage, 40 % de 560 mvCPU, puis 70 % de 250 mvCPU (≈ 175 mvCPU). D'où 250 mvCPU et 512 Mo ; à cette mémoire, Scaleway ne propose que 250 ou 400 mvCPU. À surveiller pendant le rattrapage du grand redémarrage : un processeur collé à 100 % pendant plusieurs minutes appelle `deploy -MvCpu 400` ; un conteneur qui redémarre seul (courbe de mémoire à zéro, corpus rechargé dans les journaux, `served` revenu à 0) manque de mémoire : `deploy -Memory 1GB`.
- **Taille changée dans la console** : possible sans recréer le conteneur (redéploiement, même adresse, `served` remis à 0). Une mise à jour par `deploy` **garde la taille en place** tant que `-MvCpu` ou `-Memory` n'est pas donné (14 décembre) ; elle réapplique en revanche tous ses autres réglages : ne modifier dans la console ni les variables d'environnement ni la confidentialité. La mémoire s'écrit en Go pour la CLI (`-Memory 0.5GB`, `-Memory 1GB`) : `512MB` est refusé.
- **Rotation de la clé** : générer une nouvelle clé pour l'application, la poser dans `system\.env`, `.\fd-manager.ps1 up`, puis révoquer l'ancienne.
- **Accès privé oblige**, `/status` et `/docs` ne s'ouvrent plus dans un navigateur : `cloud-status`, ou `curl -H "X-Auth-Token: <clé>" https://<domaine>/status`.

---

## Arborescence

| Emplacement | Rôle |
| --- | --- |
| `app.py` | le point d'entrée : lit l'environnement, construit le service |
| `fd-producer.ps1` | les tâches de l'opérateur : tests, image, instance locale |
| `src/settings.py` | les réglages, depuis l'environnement |
| `src/replay.py` | la correspondance temps réel → corpus : décalage, tours, surcharge ; calcul pur |
| `src/corpus.py` | le corpus : cache, index des jours, lecture d'une plage |
| `src/fetch.py` | le téléchargement depuis S3 et le contrôle d'empreinte |
| `src/transaction.py` | le corps de la réponse |
| `src/service.py` | l'application FastAPI : routes, erreurs, limite de débit, état public (`app.state`) |
| `tests/` | les tests : un fichier par module, plus le contrat HTTP (`test_app.py`) |
| `static/`, `template/` | la page d'accueil de l'original et l'icône |
| `archive/vendor/` | le code d'origine du cours, pour mémoire |

---

## Limites

- **Variables du modèle sans fenêtre de temps.** Le rejeu commence six ans après l'historique d'entraînement (`fraudTrain`) ; les variables d'historique du porteur sont cumulées depuis la première transaction connue, sans fenêtre de temps, et ne sont donc pas faussées par cet écart. En contrepartie, le  modèle n'a pas de variable de vélocité (nombre de transactions dans la
  dernière heure, par exemple).
- **Surcharge.** Pendant un essai, un même porteur apparaît plus souvent : ses variables d'historique en sont faussées le temps de l'essai.
- **Un seul processus.** Le compteur `served` et la limite de débit sont propres à chaque processus ; l'image en lance un (`--workers 1`).

---

## Références

- \[R3\] [Fraudulent Payments full dataset](https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv)
- \[R4\] [Real-time payment API](https://huggingface.co/spaces/sdacelo/real-time-fraud-detection)
