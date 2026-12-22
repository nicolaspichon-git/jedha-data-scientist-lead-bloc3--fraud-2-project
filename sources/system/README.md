*AUTOMATIC FRAUD DETECTION* PROJECT
===

Ce répertoire contient le code source de l'infrastructure de données réalisée pour le projet de détection de fraude automatique [B32-D0](deliverables/fraud-2-project--d0-requirements.pdf). 

Le système réalisé est un système de détection de fraude sur les paiements par carte : il ingère minute par minute les transactions d'une application temps-réelle, les score avec un modèle entraîné sur un historique de transaction libellées, notifie un analyste dans une limite de capacité donnée, et rend compte chaque matin des transactions et des fraudes détectées la veille.

L'architecture des pipelines de données est présentée dans [B32-D1](deliverables/fraud-2-project--d1-data-infrastructure.pdf). 
le code source est hébergé sous [B0-D2](https://github.com/nicolaspichon-git/jedha-data-scientist-lead-bloc3--fraud-detection-project.git).

---

## Introduction au système

### Structure générale

Le système est construit autour de deux à trois points d'entrée, de sept processus, de plusieurs points de sortie, dont 1 dashboard de restitution et 2 canaux de notifications :

- Points d'entrée : 
	- un historique de transactions libellées ;
	- un producteur de transactions en quasi-temps réel accessible par API HTTP ;
	- une source de verdicts pour les transactions produites ;
		- \> la source de verdicts est, fortuitement, le producteur de transaction ;
		- \> mais ce double rôle n'est pas une obligation : il est tout à fait possible d'imaginer deux sources distinctes (de fait, dans la vraie vie, les transactions et les verdicts ne sont pas du tout produits à la même cadence) ;
- Processus : 
	- six processus, dont cinq automatisés, exprimés en *DAG* (*Directed Acyclic Graph*) et orchestrés par *Airflow* (cf. détails ci-après) ;
- Points de sortie :
	- 2 canaux de notifications représentés par des fichiers locaux ;
	- 1 application de restitution continue qui affiche un tableau de bord en lecture seule.

Sans compter les interfaces d'administration et les journaux des conteneurs : *Airflow*, *MLflow* et *PostgreSQL*.
	
### Processus détaillés

#### Synopsis

| #          | Processus                                 | DAG |
| ---------- | ----------------------------------------- | --- | 
| **B3-S1**  | chargement de l'historique d'entrainement | `dag_load_history` | 
| **B3-S2**  | entraînement du modèle                    | `dag_train` |
| **B3-S3**  | ingestion des txns en quasi-temps réel    | `dag_ingest` |
| **B3-S3C** | surveillance de l'ingestion               | `dag_watch` |
| **B3-S3D** | ingestion des verdicts                    | `dag_ingest_verdicts` |
| **B3-S4**  | rapport quotidien                         | `dag_daily` |
| **B3-S5**  | conservation                              | `dag_purge` |

#### B3-S1 :  chargement de l'historique d'entrainement
- *Production* : la zone brute, la quarantaine, les transactions pseudonymisées et leurs features
- *Cadence* : manuel, une fois.

#### B3-S2 : entraînement du modèle
- *Production* : un jeu d'entraînement daté et versionné, un modèle prédictif, son manifeste (`run.json`), ses mesures de référence (la mesure des performances du modèle de base sur le jeu de test de référence : ce sont à la fois les performances du modèle et les performances de références pour les modèles comparables à venir).
- *Cadence* : chaque lundi à 03:00

#### B3-S3 : ingestion des transactions en quasi-temps réel
- *Production* : chaque transaction validée, scorée, alertée si besoin. Les six contrôles d'exploitation sont dans `dag_watch` (ci-dessous).
- *Reprise* : la zone brute est une file (`fd_stream_batches`) : chaque exécution type les lots en attente du plus ancien au plus récent, puis score tous les lots typés et non scorés (ci-dessous, « La file des lots »).
- *Cadence* : tous les jours, toutes les heures, 1 fois par minute.
- *Source* : un appel au producteur par exécution, `GET /current-transactions?since=…&limit=2000` (contrat B32-D1 §1.1.6). Le `since` est la dernière `current_time` enregistrée en zone brute, relue à chaque exécution : une pause, un redémarrage ou un appel en échec retardent les transactions sans en perdre, dans la limite de la fenêtre du producteur (24 h). Un rattrapage se fait par lots de 2 000 (`realtime.max_rows_per_run`). Une transaction du flux est identifiée par son `trans_num`, que le producteur suffixe du tour de rejeu (`-r0`, `-r1`…).

#### B3-S3C : surveillance de l'ingestion
- *Production* : l'état des six contrôles d'exploitation (`fd_ops_state`), un message au responsable du pipeline à chaque changement d'état, et son journal (`fd_ops_notifications`) ; puis un signal de vie vers une sonde extérieure (`OPS_HEARTBEAT_URL`, ci-dessous).
- *Cadence* : toutes les 5 minutes, activé et suspendu avec `dag_ingest`.

#### B3-S3 : ingestion des verdicts
- *Production* : les verdicts, postdatés de 24 heures (en mode *nominal*, `delay_days: 1`) ou de 5 minutes (en mode *démo*), par rapport à la date d'émission de la transaction associée.
- *Cadence* : chaque jour à 02:00.

#### B3-S4 : rapport quotidien
- *Production* : un document *Markdown* par journée couverte, ainsi que son empreinte en base.
- *Cadence* : chaque jour à 06:00 (ou à 14:00 en mode *démo*).

#### B3-S5 : conservation
- *Production* : la purge de la zone brute et de la quarantaine au-delà de 90 jours, journalisée. 
- *Cadence* : chaque dimanche à 04:00.

#### Remarques

##### Les fuseaux horaires
*Airflow* évalue la cadence d'un *DAG* dans le fuseau de l'attribut `start_date`, changements d'heure compris. Dans notre système, le fuseau horaire des *DAGs*  est `Europe/Paris`. Le rapport quotidien est produit à 06:00, heure de Paris, tous les jours, été comme hiver. 

Les journaux d'*Airflow*, eux, affichent leurs horodatages en *UTC*. 

Le rapport quotidien découpe ses journées selon le fuseau déclaré dans `governance.yml`.

##### Les canaux de notification
Le système met en place deux canaux de notification distincts, chacun un salon Discord alimenté par son propre *webhook* (`governance.yml` : `notifications.channel` et `ops.channel` à `webhook`) :
- Le canal des *fraudes* notifie l'analyste
	- l'analyste reçoit au plus 100 alertes sur 24 heures glissantes (capacité déclarée : 50 en moyenne, 70 au 90ᵉ centile, 100 au plus ; `governance.yml`, section `scoring`) ; 
	- au-delà, une alerte reste levée mais sa notification est retenue. 
- Le canal *ops* notifie le responsable du pipeline quand l'un des six contrôles d'exploitation (cf. détails ci-après) change d'état, et seulement dans le cas d'un changement. Il porte aussi les signaux du producteur (`stream`, ci-après).

##### Les contrôles d'exploitation
Les six contrôles d'exploitation surveillent le processus d'ingestion temps-réelle (`dag_ingest`). Ils sont réalisés par un DAG distinct, `dag_watch`, toutes les 5 minutes (`ops.schedule`) : placés à la fin de `dag_ingest`, ils ne s'exécuteraient plus quand `dag_ingest` s'arrête, précisément le cas que la fraîcheur doit signaler. Ils portent sur une fenêtre glissante de 60 minutes, et leurs seuils sont déclarés dans `governance.yml`, section `ops`. `realtime -Start` et `-Stop` activent et suspendent les deux DAG ensemble.

###### Contrôle de fraîcheur (`freshness`)
- *Répond à la question* : quand le pipeline a-t-il réussi pour la dernière fois ?
- *Condition d'alerte* : aucune exécution réussie depuis 10 minutes ; le message part 10 à 15 minutes après la dernière réussite.
- *Mesure* : capture l'arrêt du pipeline : *DAG* en pause, scheduler tombé, API muette. 
- Par définition, c'est une panne qu'aucun contrôle sur les données ne peut voir.

###### Exécutions vides (`empty_run`)
- *Répond à la question* : combien d'exécutions ont échoué sans rien enregistrer ?
- *Condition d'alerte* : plus de 10 % des exécutions de la fenêtre.
- *Mesure* : capture les mauvaises réponses du producteur : codes `429` et `5xx`, dépassements de délai. Une exécution réussie sans transaction n'est pas comptée : rien n'était dû (environ une minute sur cinq la nuit).
###### Taux de rejet (`rejection_rate`)
- *Répond à la question* : Quelle part des lignes lues la validation écarte-t-elle ?|
- *Condition d'alerte* : plus de **5 %** des lignes lues
- *Mesure* : un changement de forme du flux, comme un champ renommé ou une horloge qui dérive. Les lignes rejetées ne sont pas scorées.

###### Invariant de volume (`volume_invariant`)
- *Répond à la question* : Chaque lot (*micro-batch*) est-il bien compté ?
- *Condition d'alerte* : un seul lot dans lequel `lues ≠ valides + rejetées`.
- *Mesure* : une ligne perdue en silence entre la lecture et l'écriture.

###### File des lots (`backlog`)
- *Répond à la question* : depuis combien de temps le plus ancien lot du flux attend-il d'être typé ou scoré ?
- *Condition d'alerte* : plus de **10 minutes** (`ops.max_waiting_minutes`). Chaque exécution laisse son propre lot en attente quelques secondes : c'est l'âge qui compte, pas le nombre.
- *Mesure* : un lot qui échoue à chaque exécution, ou une file que les exécutions ne vident plus ; y compris quand les exécutions, elles, réussissent, ce qu'aucun autre contrôle ne voit. Un lot écarté par l'opérateur n'attend plus (`set-aside`, ci-dessous).

###### Espace disque (`disk`)
- *Répond à la question* : quelle part du disque système et du volume de données est occupée ?
- *Condition d'alerte* : plus de **85 %** sur l'un des deux (`ops.max_disk_used_share`).
- *Mesure* : le disque système (`/` : *Docker*, les images, les journaux des conteneurs) et le volume de `runtime/`, mesurés à l'instant du contrôle, le second seulement s'il est un autre disque. Un disque système laissé à sa taille par défaut s'est rempli en quelques jours, et le premier signe fut un modèle que *MLflow* ne pouvait plus servir : le seuil donne des jours d'avance. Le rapport du matin, rejoué sur une journée passée, ne le mesure pas et le dit.

###### Signaux du producteur (`stream`)
Ce n'est pas un contrôle : ce sont des réponses du producteur, que seule la tâche `poll` de `dag_ingest` voit, et qu'elle transmet donc elle-même sur le canal d'exploitation.
- *Transactions perdues* (`422`) : le `since` est sorti de la fenêtre du producteur ; la lecture reprend au bord de la fenêtre et le message nomme l'intervalle perdu. Envoyé à chaque fois.
- *Fin du rejeu* (`410`) : le producteur n'a plus rien à servir. Envoyé une fois, au changement d'état, comme le retour à la normale.

##### Surveillance hors de l'instance
`dag_watch` tourne dans l'ordonnanceur : instance arrêtée, ordonnanceur tombé ou `dag_watch` cassé, plus aucun contrôle ne s'exécute et aucun message ne part. Deux veilleurs extérieurs couvrent ce silence, chacun par son propre *webhook* vers `#aia-fraud-2-ops` :
- **le signal de vie** : la dernière tâche de `dag_watch` (`signal_alive`) appelle `OPS_HEARTBEAT_URL` après chaque exécution complète ; le service extérieur (healthchecks.io : période de 5 minutes, grâce de 10) prévient quand les appels cessent. Après la notification : un canal d'exploitation cassé arrête aussi le signal. L'URL est un secret, dans `.env`, jamais journalisée ; vide, aucun appel ;
- **l'instance injoignable** : une règle d'alerte *Cockpit* (gestionnaire d'alertes Scaleway, source *Scaleway Metrics*) sur l'absence ou la chute de `instance_server_agent_up` de l'instance pendant 5 à 10 minutes, avec une politique de notification vers un point de contact Discord.

Les deux se complètent : le signal de vie voit aussi l'ordonnanceur tombé sur une instance en marche, l'alerte *Cockpit* ne dépend d'aucun service tiers.

##### La file des lots
Une exécution de `dag_ingest` inscrit son lot dans `fd_stream_batches` dans la transaction qui écrit la zone brute, puis :
- **valide** tous les lots en attente de typage, dans la limite de `realtime.max_rows_per_run` lignes, et toujours le sien (ses compteurs clôturent l'exécution) ;
- **type** les lots en attente **du plus ancien au plus récent**, et **s'arrête au premier échec** : les variables d'historique d'un porteur se calculent dans l'ordre de ses transactions ;
- **score** tous les lots typés et non scorés, quelle que soit l'exécution qui les a reçus : un registre de modèles injoignable n'arrête plus le typage, et la première exécution après son retour rattrape tout.

Chaque lot est enregistré seul : une exécution coupée par sa limite de 2 minutes garde ce qu'elle a fini, la suivante reprend au lot suivant. Rien n'est à rejouer à la main.

**Un lot qui échoue à chaque exécution** (contenu illisible, défaut que le code ne passe pas) bloque ceux qui le suivent, et le contrôle `backlog` passe en alerte. L'opérateur l'écarte, avec un motif :

```powershell
.\fd-manager.ps1 set-aside -Target scw -Batch <uuid>                              # le montre, ne change rien
.\fd-manager.ps1 set-aside -Target scw -Batch <uuid> -Reason "<motif>" -Apply      # l'ecarte
```

Écarté sous le rôle propriétaire (`fd_ingest` ne le peut pas), avec son motif dans `fd_stream_batches`, et annoncé sur le canal d'exploitation. Rien n'est supprimé : ses lignes brutes restent et seront purgées à leur âge ; elles ne seront stockées nulle part ailleurs, ce que l'invariant de volume signale. `tools/ingest_once.py`, l'exécution manuelle d'un cycle, ne passe pas par la file : il type lui-même son lot.

##### Une exécution, c'est le couple `(dag_id, run_id)`
Le `run_id` d'Airflow n'est unique **qu'à l'intérieur de son DAG**, et il est construit à partir de la date logique : `scheduled__2026-12-16T05:00:00+00:00` désigne une exécution de `dag_ingest` **et** une de `dag_daily`. Partout où le système garde une exécution, il la garde donc avec son DAG :
- le journal `fd_pipeline_runs` a pour clé `(dag_id, run_id)`, et toutes ses écritures (`fraud/runs.py`) nomment les deux ;
- l'identifiant d'un lot de la zone brute est tiré de `(dag_id, run_id)` (`raw.batch_id_for`) ;
- `fd_ops_state`, `fd_ops_notifications` et `fd_purges` gardent la paire ; dans `fd_ops_notifications`, le DAG dont parle le message est à part (`watched_dag`) : pour un contrôle, l'exécution est celle de `dag_watch`, le DAG surveillé est `dag_ingest`.

**Le défaut corrigé le 21 décembre 2026.** Le journal avait pour clé `run_id` seul. Chaque matin du 16 au 20 décembre, `dag_daily` a ouvert et refermé la ligne de l'exécution de 05:00 de `dag_ingest`, qui portait le même `run_id` : aucune ligne de `dag_daily` pour ces jours-là, et cinq lignes de `dag_ingest` (`scheduled__2026-12-16T05:00` à `scheduled__2026-12-20T05:00`) dont la fin et la durée (environ 24 h) sont celles du rapport du lendemain. Leurs compteurs sont justes ; leur fin réelle a été écrasée et n'est pas reconstituée. La purge du 27 décembre aurait fait de même. Le défaut a été vu sur la page « Contrôles d'exploitation » (durée des exécutions). Les lots écrits avant la correction gardent leur identifiant, qui est stocké et jamais recalculé.

##### Brancher les deux salons Discord
1. Sur un serveur Discord dont vous êtes administrateur, créer deux salons textuels : `#aia-fraud-2-frauds` (l'analyste) et `#aia-fraud-2-ops` (le responsable du pipeline).
2. Pour chacun : *Modifier le salon → Intégrations → Webhooks → Nouveau webhook → Copier l'URL du webhook*.
3. Coller les deux URL dans `.env` : `FRAUDS_WEBHOOK_URL` et `OPS_WEBHOOK_URL`, sans guillemets. `fraud/config.py` refuse le même webhook pour les deux.
4. `.\fd-manager.ps1 up` pour transmettre les variables aux conteneurs.
5. Tester le canal d'exploitation : `docker compose exec airflow-scheduler python3 /opt/project/tools/ops_check.py --notify`.

Une URL de webhook est un secret : qui la connaît peut écrire dans le salon. Elle n'est jamais journalisée (les erreurs ne citent que le code HTTP ou le type d'erreur) ; en cas de fuite, la régénérer depuis le même écran. `realtime -Start` refuse de démarrer si l'une des deux est vide.

##### Le mode *démo*
Certains processus peuvent fonctionner en deux modes : un mode *nominal* et un mode de *démonstration*.  Le mode adopté est déclaré dans `governance.yml`. Sauf mention du contraire, le code source et sa documentation décrivent le mode *nominal*.

| Interrupteur    | `nominal` | `demo` |
| ----------------| --------- | --- |
| `report.mode`   | journée de 00:00 à 00:00, rapport à 06:00 | journée de 12:00 à 12:00, rapport à 14:00 |
| `verdicts.mode` | verdict connu 24 heures après le paiement (param. `delay_days`) | verdict connu 5 minutes après (param. `demo_delay_seconds`) |

Chaque rapport enregistre le début de la journée qu'il couvre (`fd_reports.day_start`) : il reste vérifiable après un changement de mode.

Après une bascule de mode, redémarrer le scheduler et le tableau de bord ; le
commentaire de `report.mode` décrit la couture que laisse la bascule et la façon de la combler.

---

## Démarrage 

**Point clé :** le système est conteneurisé mais *on-premise* : tous les conteneurs s'exécutent localement.

**Prérequis :** Windows 11 et **PowerShell**, Docker Desktop, Python 3.11 ou
plus pour lancer les tests hors conteneur.

**`fd-manager`**
L'outil de construction et de diagnostic du système est un script *PowerShell* maison : 
`fd-manager.ps1`. Toutes les commandes se lancent depuis le répertoire `sources`.

Pour lancer le système :

```powershell
cd .\sources
.\fd-manager.ps1 setup            # crée .env : FRAUD_PEPPER, DASHBOARD_PASSWORD
pip install -e ".[dev]"           # pour pytest et ruff hors conteneur

# Lancer Docker Desktop et attendre qu'il soit prêt.

.\fd-manager.ps1 up                # postgres, airflow, mlflow, dashboard
.\fd-manager.ps1 init              # DDL, rôles, migrations ; rejouable
.\fd-manager.ps1 load              # dag_load_history
.\fd-manager.ps1 train             # dag_train
.\fd-manager.ps1 realtime -Start   # dag_ingest + dag_watch (webhooks requis)
.\fd-manager.ps1 check             # tests d'acceptation, de traçabilité, unitaires
```

Exécuter `fd-manager.ps1` sans argument liste toutes les commandes de l'outil.

**Remarque : `init` est rejouable.** La commande applique tout le DDL, la fonction
des features, les migrations de données et le mot de passe du tableau de bord.
On doit relancer `init` après chaque mise à jour des sources.

**Remarque : `up` recrée les conteneurs dont la configuration a changé.** Un
`docker-compose.yml` modifié n'est lu qu'à la recréation : tant qu'elle n'a pas
eu lieu, `governance.yml` --- monté en lecture --- pourrait déclarer un chemin
que le conteneur n'a pas encore' monté.

### Les services

| Service | Adresse | Accès |
| --------- | --- | --- |
| *Airflow* | <http://localhost:8081> | `admin` / `admin` |
| *MLflow*  | <http://localhost:8001> | --- |
| *PostgreSQL* | `localhost:8431` | identifiants de `.env` |
| Producteur temps réel | <http://localhost:4000/docs> | **hors de cette pile** : `..\producer\fd-producer.ps1 run` ; le pipeline l'appelle à l'adresse de `governance.yml` (`realtime.endpoint`), en local `http://host.docker.internal:4000` |
| Tableau de bord | <http://127.0.0.1:8501> | cette machine seulement |

Le tableau de bord écoute sur `127.0.0.1` et non sur le réseau : il ne demande pas d'authentification..

---

## Arborescence

| Emplacement                | Rôle |
| -------------------------- | --- |
| `sources/airflow/dags/`    | l'ordonnancement, mince : il appelle `fraud/` et ne calcule rien |
| `sources/dashboard/`       | le tableau de bord Streamlit : ses pages, son image, sa configuration ; `dashboard/README.md` explique chaque champ |
| `sources/docs/`            | les sources des specs et documents livrables : D0, D1, annexes |
| `sources/fraud/`           | la logique, un module par responsabilité, importable sans Airflow |
| `sources/mlflow/`          | l'image du serveur MLflow |
| `sources/runtime/`         | ce que la pile produit --- voir ci-dessous |
| `sources/sql/ddl/`         | les magasins, les rôles et les droits ; rejouable, appliqué par `init` |
| `sources/sql/functions/`   | la définition des features, en temps réel |
| `sources/sql/backfill/`    | la définition des features, par lot |
| `sources/sql/checks/`      | les critères d'acceptation de B3-S1 à B3-S6, et les contrôles |
| `sources/sql/maintenance/` | les migrations de données (renommages, chemins) |
| `sources/sql/demo/`        | les deux scripts `psql` de la démonstration : un paiement de bout en bout, une erreur et sa quarantaine |
| `sources/sql/…`            | une requête par fichier, rangées par usage : `frauds/`, `reports/`, `ops/`, `dashboard/`… |
| `sources/tests/`           | tests unitaires métiers (hors bases ou Airflow) |
| `sources/tools/`           | les outils lancés par `fd-manager.ps1` : contrôles, mesures, réparations |
| `sources/docker-compose.yml` | la pile : six services, dont `airflow-init` qui s'arrête une fois la base migrée ; le producteur n'en fait pas partie |
| `sources/governance.yml`   | **les décisions** : durées de conservation, seuils, capacité, canaux, chemins |
| `sources/TRACEABILITY.md`  | exigences ↔ code, **généré** |

###### `runtime/`

```
runtime/channels/frauds/frauds.jsonl  le canal de l'analyste
runtime/channels/ops/ops.jsonl        le canal de l'exploitation
runtime/datasets/                     les jeux Parquet, les modèles, les manifestes
runtime/reports/                      les rapports du matin, un fichier par jour
```

**Un seul montage couvre ce répertoire**, `./runtime:/opt/project/runtime`.  Tout chemin déclaré dans `governance.yml` commence par `runtime/`, et le test
`tests/test_mounts.py` vérifie cette règle. 

###### `runtime/datasets/`
`runtime/datasets/` est hors dépôt : la ligne de `fd_datasets` le rend retrouvable, l'empreinte de la recette le rend reconstructible.

Le dossier `runtime/datasets/` contient, par recette, les fichiers *Parquet* des jeux d'entraînement et de test du modèle (`train.parquet`, `test.parquet`), ainsi que les artéfacts produits par l'entrainement : la copie de travail du modèle, son manifeste, son rapport.  Ces données sont produites par la pile et sont relativement volumineuses (~40 Mo).

###### Le bucket derrière `runtime/datasets/` et `runtime/reports/`

Le bucket fait foi ; chaque conteneur garde une copie locale, son cache (`fraud/storage.py`). Juste après une écriture, le fichier ou le dossier part dans le bucket (*publier*) ; juste avant une lecture, ce qui manque en local en revient (*rapatrier*). Le bucket reproduit l'arborescence : `<bucket>/datasets/<famille>/<version>/…`, `<bucket>/reports/<jour>.md`. Les tables enregistrent des chemins **relatifs à leur racine** (`fraud_scoring/<version>/train.parquet`, `2026-12-14.md`) : la même ligne désigne le fichier sur un disque et dans le bucket.

- **`FRAUD_STORAGE_ROOT` vide** (`.env`) : tout reste sur le disque local, rien ne part ni ne revient ; c'est le PC jusqu'à la bascule.
- **`FRAUD_STORAGE_ROOT=s3://<bucket>`** : sur l'instance. Point d'accès et région dans `governance.yml` (`storage`) ; clés `AWS_ACCESS_KEY_ID` et `AWS_SECRET_ACCESS_KEY` de l'application IAM propre au système, dans `.env`.
- **`.\fd-manager.ps1 storage check [s3://<bucket>]`** écrit, relit et compare un objet ; **`storage push [s3://<bucket>]`** copie ce que le bucket n'a pas encore (rejouable). La racine en argument permet l'essai depuis le PC sans toucher à sa configuration.

###### Les images de production

Le développement monte le code dans les conteneurs ; la production l'embarque. `airflow/`, `mlflow/` et `dashboard/` ont chacun deux fichiers : **`Dockerfile`, l'image de production** (le défaut), construite depuis ce répertoire, et `Dockerfile.local`, l'image de développement que construit `docker-compose.yml`. Dans l'image de production, le code testé est copié aux chemins où le développement le monte, et les versions sont celles du **verrou** (`requirements.lock`), pas des déclarations. Le contexte de construction est une **liste blanche** (`.dockerignore`) : `.env`, `secrets/`, `runtime/`, `.local_cache/`, `docs/` et `tests/` n'y entrent jamais.

```powershell
.\fd-manager.ps1 publish           # tests et ruff, puis construction et envoi au registre
```

`publish` refuse si les tests ou `ruff` échouent, puis si le contenu des images diffère du commit (`-AllowDirty` pour passer outre : l'étiquette finit en `-dirty`). Les trois images reçoivent **une même étiquette**, `aaaammjj-hhmm-<commit>`, et le commit en label (`org.opencontainers.image.revision`) ; elles sont construites pour linux/amd64 et poussées dans `rg.fr-par.scw.cloud/aia-fraud-2/aia-fraud-2-{airflow,mlflow,dashboard}`. La commande affiche `FRAUD_IMAGE_TAG=<étiquette>`, la valeur que l'instance lit.

###### MLflow dans le cloud

Sur le PC, le registre MLflow est dans la base `mlflow` du serveur de la pile et ses artefacts dans le volume `mlruns`. 
Sur l'instance :

- **le registre** est dans une base `mlflow` du serveur géré, propriété de `fd_mlflow` et fermée à tous les autres (`sql/roles/mlflow_managed.sql`, joué par `init` quand la base métier est distante ; vide jusqu'à la bascule) ;
- **les artefacts** sont dans le bucket, sous `mlflow-artifacts/`, avec la clé du système. Le serveur les relaie (`--serve-artifacts`) : Airflow ne parle qu'au serveur, en HTTP.

Le jour de la migration, `.\fd-manager.ps1 mlflow-migrate s3://<bucket>` copie les artefacts (rejouable), puis le registre (`pg_dump` vers la base gérée ; refusé si celle-ci contient déjà des tables). Les exécutions enregistrent leurs artefacts en `mlflow-artifacts:/…`, chemin relatif à la destination : changer de destination ne réécrit aucune ligne du registre, et les versions de modèle sont conservées.

###### La pile de l'instance

Sur l'instance, `compose.prod.yml` remplace `docker-compose.yml` : rien n'y est construit ni monté du code, les trois images publiées tournent sous une même étiquette (`FRAUD_IMAGE_TAG`).

```bash
docker compose -f compose.prod.yml up -d
```

- **Un seul port ouvert, le 443** : le proxy *Caddy* (`proxy/Caddyfile`) publie le tableau de bord en HTTPS, avec un certificat *Let's Encrypt* pour le nom de l'instance (`DASHBOARD_HOST`), et en demande l'authentification. Les comptes sont dans `secrets/dashboard_users` (voir `secrets/README.md`).
- **Airflow et MLflow** n'écoutent que sur l'instance (`127.0.0.1:8081`, `127.0.0.1:8001`) ; on les joint par un tunnel SSH. `postgres`, qui ne porte plus que les métadonnées d'*Airflow*, ne publie aucun port.
- **Le tableau de bord ne détient aucune clé du bucket** : il lit les rapports sur le volume de l'instance, où *Airflow* les écrit, au même chemin que sur le PC. Le jour de la bascule, `.\fd-manager.ps1 storage pull` y rapatrie depuis le bucket les rapports écrits sur le PC ; la même commande reconstruit un volume perdu.
- **Tout ce que la pile écrit** va sur le volume de l'instance (`FRAUD_VOLUME`) : `runtime/`, journaux et base d'*Airflow*, certificats du proxy.
- **Chaque service a un plafond de mémoire** (`mem_limit`), pour une DEV1-L (8 Go) : 3,6 Go mesurés au repos, 5 Go au pic de l'entraînement. *MLflow* tourne avec un processus (`MLFLOW_WORKERS`) et le serveur web d'*Airflow* avec deux.
- **Les DAG arrivent en pause** : jamais deux orchestrateurs sur la même base.

Les variables propres à l'instance sont dans la section *Production* de `.env-example`.

###### Exploiter l'instance depuis le PC

`fd-manager` agit sur l'instance avec `-Target scw`, par SSH. Une fois, sur le PC :

```
# ~/.ssh/config
Host fd-scw
    HostName <adresse : .\fd-manager.ps1 terraform output address>
    User root
    IdentityFile ~/.ssh/aia-fraud-2
```

Chaque commande ouvre une connexion : avec une phrase de passe sur la clé, l'agent SSH évite de la retaper (`Start-Service ssh-agent`, puis `ssh-add $HOME\.ssh\aia-fraud-2`).

```powershell
.\fd-manager.ps1 env-prod <etiquette> <nom> s3://<bucket>   # .env de l'instance, une fois
.\fd-manager.ps1 deploy                     # copie fichiers et .env.prod, tire les images ; ne demarre rien
.\fd-manager.ps1 up -Target scw proxy dashboard
.\fd-manager.ps1 status -Target scw
.\fd-manager.ps1 logs -Target scw -Service proxy -Follow
.\fd-manager.ps1 tunnel                     # Airflow http://localhost:18081, MLflow :18001
```

- **Seules les tâches d'exploitation et de bascule acceptent `-Target scw`** : `up`, `down`, `status`, `logs`, `realtime`, `ingest`, `train`, `report`, `health`, `alerts`, `abandoned`, `tasklog`, `storage`, `replay`, `forget`, `set-aside`, `purge`, `digests`. Les autres (`load`, `init`, `reset`, `publish`, outils d'analyse…) refusent : elles n'agissent que sur le PC.
- **Jamais deux Airflow sur la même base** : démarrer l'ordonnanceur ou le flux d'un côté est refusé tant que l'ordonnanceur de l'autre tourne. Côté instance, la vérification se fait sans demander de phrase de passe ; si l'instance ne peut pas être interrogée, `fd-manager` le dit et la vérification revient à l'opérateur.
- **MLflow ne démarre sur l'instance qu'après `mlflow-migrate`** : sur un registre vide, il y créerait ses tables et la copie serait ensuite refusée.
- Les requêtes `psql` (`alerts`, `abandoned`, `progress`…) ne changent pas : elles interrogent la base métier, la même pour le PC et l'instance.


###### Qui peut joindre la base gérée
Depuis le 22 décembre 2026, la base n'accepte que deux adresses : celle de l'instance (fixe) et celle du PC (`admin_cidr`). Toute autre connexion est refusée avant même le mot de passe. La liste est une ressource Terraform (`scaleway_rdb_acl`, `infra/main.tf`), activée dans `infra/terraform.tfvars` (non versionné) par `restrict_database = true` et `database_instance_id`. Elle **remplace** toutes les règles de la base : ne pas en ajouter dans la console, Terraform les effacerait.

**L'adresse publique du PC a changé** (box redémarrée, autre réseau) : pgAdmin, `init`, les requêtes `psql` et SSH vers l'instance ne passent plus. Le flux n'est pas touché, l'instance gardant son adresse. Terraform passe par l'API de Scaleway, il fonctionne donc depuis n'importe quelle adresse :

```powershell
curl.exe -4 -s https://ifconfig.me                    # la nouvelle adresse du PC
# la reporter dans infra\terraform.tfvars : admin_cidr = "<adresse>/32"
.\fd-manager.ps1 terraform plan "-out=adresse.tfplan"  # attendu : 0 to add, 2 to change, 0 to destroy
.\fd-manager.ps1 terraform apply adresse.tfplan
```

Les deux changements attendus sont la liste de la base et la règle SSH du groupe de sécurité.

**Le flux est coupé après un changement de cette liste** : dans la console, base PostgreSQL → *Allowed IPs*, ajouter `0.0.0.0/0`. La base est alors rouverte à tous ; corriger ensuite par Terraform. Le premier appel suivant rattrape l'interruption.

###### Instantanés du volume
Le volume de données de l'instance `aia-fraud-2-data` - monté sur `/srv/aia-fraud-2` : 
- métadonnées et journaux d'Airflow, 
- `runtime/`, 
- certificats du proxy,

est photographié par l'API *Block Storage*, depuis le PC, avec le profil `scw` de l'opérateur : aucune clé sur l'instance.

```powershell
.\fd-manager.ps1 snapshot          # un instantane, attendu jusqu'a ce qu'il soit pret
.\fd-manager.ps1 snapshot list     # les instantanes du volume, le plus recent d'abord
```

- **Cohérent comme après une coupure de courant** : PostgreSQL repart de son journal (WAL), le flux n'a pas besoin d'être arrêté.
- **Ce qu'il ne contient pas** : la base métier et le registre MLflow (base gérée, sauvegardée par le fournisseur), les jeux, artefacts et rapports (bucket), les secrets (`.env.prod`, sur le PC).
- **Coût** : facturé au Go stocké (tarif *Block Snapshot* de Scaleway). Un instantané qui ne sert plus se supprime dans la console.

**Restaurer** sans toucher au volume en service (que Terraform protège, `prevent_destroy`) : créer un volume depuis l'instantané, l'attacher, y reprendre ce qu'il faut, puis le détacher et le supprimer.

```powershell
scaleway-cli block volume create name=aia-fraud-2-restore perf-iops=5000 from-snapshot.snapshot-id=<instantane> zone=fr-par-1
```

1. Console *Block Storage* : attacher `aia-fraud-2-restore` à l'instance `aia-fraud-2`.
2. Sur l'instance : `lsblk` (le nouveau disque), puis `mkdir -p /mnt/restore && mount -o ro /dev/<disque> /mnt/restore`.
3. La pile arrêtée (`.\fd-manager.ps1 realtime -Stop -Target scw`, puis `down -Target scw`), recopier ce qu'il faut sous `/srv/aia-fraud-2` (par exemple `postgres/`, en conservant propriétaires et droits : `cp -a`), puis `up -Target scw` et `realtime -Start -Target scw`.
4. `umount /mnt/restore`, détacher le volume dans la console, puis le supprimer.

Perte totale du volume : même procédure, le volume restauré remplaçant l'ancien dans Terraform (`terraform import`) ; voir D1 §1.7, « Perte de l'instance ».

###### Autres volumes
Hors `runtime/`, on a trois volumes *Docker* : `pgdata` (les trois bases), `mlruns` (les artefacts MLflow) et `airflow-logs`. Une politique de conservation est définie pour chacun de ses volumes dans `governance.yml`.

---

## La base

Un schéma, des tables et des rôles préfixés par `fd_`.

###### Trois bases sur un serveur

| Base | Propriétaire | Qui s'y connecte |
| --- | --- | --- |
| métier (`POSTGRES_DB`, `fraud-2`) | `POSTGRES_USER` (`fd_owner`, jamais superutilisateur) | les DAG et les outils (puis `SET ROLE fd_*`), le tableau de bord (`fd_dashboard`) |
| `airflow` | `fd_airflow` | Airflow seul (ses métadonnées) |
| `mlflow` | `fd_mlflow` | le serveur MLflow seul (son registre ; les artefacts restent dans le volume `mlruns`) |

Deux identités distinctes dans `.env` : `LOCAL_PG_USER`/`LOCAL_PG_PASSWORD` administrent le serveur `postgres` de la pile (superutilisateur, base `postgres`) ; `POSTGRES_*` désignent la base métier, où qu'elle soit. Les deux bases de service et leurs rôles — et, si la base métier est locale, son propriétaire (`LOGIN CREATEDB CREATEROLE`, sans `SUPERUSER`, comme `fd_owner` sur *Scaleway*) et la base elle-même — sont créés au **premier démarrage** du serveur par `sql/initdb/010_databases.sh`, avec les mots de passe de `.env` (`LOCAL_PG_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `MLFLOW_DB_PASSWORD` générés par `setup`). Sur un volume déjà initialisé, ce script ne s'exécute pas : repartir de `reset`. `sql/ddl/150_database_connect.sql` ferme la base métier à tous sauf à son propriétaire et à `fd_dashboard`, à chaque `init`. Conséquence : la base métier ne lit plus les tables d'Airflow (`dag_run`) ; une exécution restée ouverte se juge à son âge (`abandoned`).

###### Connexion paramétrée

La connexion à la base métier se règle dans `.env` : `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_SSLMODE`, `POSTGRES_SSLROOTCERT` (vides : la pile locale, `postgres:5432`, `sslmode=prefer`). Pointée vers une base gérée, la même pile s'y connecte : `fraud/config.py` refuse un hôte distant sans chiffrement (`require` au moins, `verify-full` avec le certificat de `secrets/`), et `fd-manager.ps1` lance alors `psql` dans un conteneur `postgres:16` jetable au lieu du conteneur local. Les bases `airflow` et `mlflow` restent dans le `postgres` de la pile.

###### Rôles
| Rôle           | Ce qu'il fait | Ce qu'il ne peut pas faire |
| -------------- | --- | --- |
| `fd_ingest`    | charge, valide, score, alerte, notifie | modifier la zone brute ou les scores ; supprimer quoi que ce soit |
| `fd_report`    | produit le rapport du matin | lire la zone brute |
| `fd_purge`     | applique la conservation | lire ou modifier la couche exploitée |
| `fd_dashboard` | lit ce que montrent ses pages | écrire quoi que ce soit ; lire la zone brute ou le contenu d'une ligne rejetée |

Seul `fd_dashboard` se connecte directement, avec son propre mot de passe : les autres rôles n'ont pas d'attribut `LOGIN`, l'application se connecte avec le compte propriétaire puis émet `SET ROLE`. Le détail, et ce que chaque rôle peut lire colonne par colonne, est dans l'annexe B de B32-D1 (gouvernance).

*Les données personnelles ne quittent pas la zone brute.* Le porteur y est nommé ; partout ailleurs il est remplacé par `client_key`, un HMAC dont le poivre (`FRAUD_PEPPER`) est défini comme variable d'environnement. Aucun canal de notification ne porte un champ identifiant : la liste est vérifiée à l'envoi.


###### Rotation des secrets

Tous les secrets sont dans `.env`, jamais dans un fichier versionné. Un service lit son environnement **à son démarrage** : après une modification de `.env`, il faut un redémarrage contrôlé (`realtime -Stop`, attendre la fin de l'exécution en cours de `dag_ingest`, `down`, `up`, `realtime -Start`). Principe commun : **créer le nouveau secret, le mettre en service, vérifier, puis seulement supprimer l'ancien** ; en cas de fuite, supprimer l'ancien d'abord.

| Secret (`.env`) | Durée de vie | Rotation | Vérification |
| --- | --- | --- | --- |
| `PRODUCER_AUTH_TOKEN` | clé d'API de l'application IAM du producteur, **expire au bout de 3 mois** | console Scaleway, *IAM → Applications* : nouvelle clé d'API sur la même application ; la clé secrète dans `.env` ; redémarrage contrôlé ; supprimer l'ancienne clé | `dag_ingest` vert, et `..\producer\fd-producer.ps1 cloud-status` |
| `FRAUDS_WEBHOOK_URL`, `OPS_WEBHOOK_URL` | sans expiration ; quiconque détient l'adresse peut écrire dans le salon | Discord, *paramètres du salon → Intégrations → Webhooks* : nouveau webhook ; son adresse dans `.env` ; redémarrage contrôlé ; supprimer l'ancien | `docker compose exec airflow-scheduler python3 /opt/project/tools/ops_check.py --notify` |
| `POSTGRES_PASSWORD` (`fd_owner`, base gérée) | sans expiration | console Scaleway, *base → Utilisateurs* : nouveau mot de passe ; `.env` ; redémarrage contrôlé. Entre les deux, les exécutions échouent sans rien perdre (fenêtre de reprise) | `.\fd-manager.ps1 psql`, puis `dag_ingest` vert |
| `DASHBOARD_PASSWORD` (`fd_dashboard`) | sans expiration | `.env`, puis `.\fd-manager.ps1 init` (qui l'applique au rôle) et redémarrage du tableau de bord | le tableau de bord se connecte ; acceptation de B3-S6 |
| `AIRFLOW_DB_PASSWORD`, `MLFLOW_DB_PASSWORD`, `LOCAL_PG_PASSWORD` | posés au premier démarrage du `postgres` de la pile | `ALTER ROLE … PASSWORD` dans ce serveur (`docker compose exec postgres psql -U <LOCAL_PG_USER> -d postgres`) ; `.env` ; redémarrage contrôlé | `.\fd-manager.ps1 status` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (bucket) | clé d'API de l'application IAM du système, **expire au bout de 3 mois** | console Scaleway, *IAM → Applications* : nouvelle clé sur la même application ; `.env` ; redémarrage contrôlé (et du serveur MLflow) ; supprimer l'ancienne | `.\fd-manager.ps1 storage check` |
| Clé du registre (instance, **hors `.env`**) | clé d'API de l'application IAM dédiée au registre, en lecture seule, **expire au bout de 3 mois** ; elle ne sert qu'au `docker login` de l'instance et n'entre dans aucun conteneur | console Scaleway, *IAM → Applications* : nouvelle clé sur la même application ; sur l'instance, `read -rs K && printf '%s' "$K" | docker login rg.fr-par.scw.cloud -u nologin --password-stdin; unset K` (clé secrète collée sans être affichée : `--password-stdin` seul l'afficherait à l'écran) ; supprimer l'ancienne clé. Aucun redémarrage | `docker compose -f compose.prod.yml pull` |
| `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY` (instance) | sans expiration | mot de passe : `airflow users reset-password` dans le conteneur, puis `.env` ; clé de session : `.env` et redémarrage contrôlé (les sessions ouvertes sont fermées) | connexion à l'interface par le tunnel SSH |
| `secrets/dashboard_users` (instance) | sans expiration | nouvelle empreinte (`caddy hash-password`, voir `secrets/README.md`) dans le fichier, puis `docker compose -f compose.prod.yml restart proxy` | connexion au tableau de bord |
| `FRAUD_PEPPER` | **jamais renouvelé** | le changer invaliderait toutes les clés `client_key`, donc l'historique des porteurs (annexe B de B32-D1, §1.B.2.1). S'il fuit : nouvelle pseudonymisation complète, c'est-à-dire `reset`, puis rechargement de l'historique et réentraînement | — |

Les clés du bucket du corpus servent au producteur, en local seulement : voir son propre README.

---

## Vérifications

```powershell
.\fd-manager.ps1 test              # tests unitaires, sans base ni Airflow
.\fd-manager.ps1 check             # tout ce qui suit, d'un coup
```

`check` enchaîne, et s'arrête au premier échec :

- les *critères d'acceptation* de B3-S1 à B3-S6 (`sql/checks/s*_acceptance.sql`) ;
- les *contrôles hors base* de chaque processus (`tools/check_s*.py`) :
  fichiers sur disque, empreintes, conteneur du tableau de bord ;
- l'*absence de fuite du verdict* dans le score ;
- la *traçabilité des exigences dans les deux sens* ;
- les *tests unitaires* ;
- trois contrôles finaux :
	- la concordance des deux modes de calcul des features, 
	- la fermeture des compteurs, 
	- les absences de rapport.

---

## Quelques principes de structuration

**1.** `airflow/dags/` ordonne et ne calcule pas : toute la logique du métier est dans `fraud/`. Les critères d'acceptation sont donc applicables sans *Airflow*.

**2.** Toutes les requêtes *SQL* sont isolées dans des fichiers `/sql/*.sql` et sont gérées comme du code versionné. Indispensable pour comparer les définitions des features dans chacun des deux modes :  temps réel (`sql/functions/`) ou par lot (`sql/backfill/`), et prouver que ces deux expressions sont égales (`sql/checks/reconcile_features.sql`). 

**3.** Les décisions politiques sont déclarées et non codées : durée de conservation, seuil de contrôle, capacité de notification ou un chemin sont déclarés, avec leur justification, dans `governance.yml`

**4.** La matrice de traçabilité des exigences est générée : chaque code source déclare un entête où sont définis un certain nombre de marqueurs qui permettent de positionner le code dans la matrice de tracabilité générée automatiquement par l'outil `tools/build_traceability.py` .  

Exemple (les marqueurs sont : `Block` / `Lot` / `Competency` / `Covers` ) :

```python
def notify_ops(conn, settings, report: dict) -> dict:
    """Send each transition, then record it and journal it.

	Block: B3.
    Lot: B3-N9.
    Competency: B32-C3, B32-C4.
    Covers: B32-EC4-03, B32-EC4-06.
    """
```

La matrice de tracabilité des exigences fait correspondre à chaque exigence identifiée en \[D0\] la liste des code sources qui implémente une partie de l'exigence. Cette matrice ne garantie pas la couverture complète d'une exigence par le code mais elle permet quand meme de tracer ce qui a été réalisé pour l'implémenter.

**5.** Envoyer, puis enregistrer : une notification n'est marquée *envoyée* qu'après avoir été *acceptée* par le canal de notification. On évite ainsi de perdre perdrait une alerte en silence ou de l'envoyer deux fois.

---

## Annexe : réployer après une modification de code

###### En une commande

```powershell
.\fd-manager.ps1 release            # le plan : ce qui change, les services, init ou non ; ne fait rien
.\fd-manager.ps1 release -Apply     # publie, met en service, verifie
```

`release` met en service **le commit courant** : commiter d'abord. Il compare ce commit à celui de chaque image en service sur l'instance, et en déduit :
- **les services à redémarrer** : seulement ceux dont le contenu a changé. Une modification du tableau de bord seul n'interrompt pas le flux ;
- **`init`** : seulement si `sql/ddl`, `functions`, `maintenance` ou `roles` a changé ;
- **la pause du flux** : seulement si Airflow redémarre ou si `init` est nécessaire. Il attend la fin des exécutions en cours, et ne reprend que les DAG qu'il a lui-même suspendus.

Puis il enchaîne : tests et `ruff`, images, étiquette dans `.env.prod`, `deploy`, pause, `init`, redémarrage, santé des services, import des DAG, reprise, **un `dag_ingest` vert**, contrôles d'exploitation. Il **s'arrête au premier échec** et dit dans quel état il laisse l'instance. Après la pause, un échec laisse le flux en pause : rien n'est perdu, le producteur garde les transactions ; le signal de vie alertera au bout d'un quart d'heure environ.

Il refuse de couper un entraînement ou un rapport en cours. `-Force` passe outre, et redéploie tous les services.

```powershell
.\fd-manager.ps1 rollback           # l'etiquette precedente, d'apres le journal de l'instance
.\fd-manager.ps1 rollback -Apply
```

`rollback` remet en service la version d'avant le dernier `release`. Il refuse si cette version avait modifié le schéma : `init` ne s'annule pas, et l'ancien code peut ne pas marcher sur le nouveau schéma (`-Force` après vérification). Chaque mise en service est inscrite dans `/opt/aia-fraud-2/releases.jsonl`, sur l'instance.

La logique est dans `tools/release.py`, testée par `tests/test_release.py`.

###### Étape par étape

Depuis le répertoire local du dépôt Github ()`jedha-data-scientist-lead-bloc3--fraud-2-system-sources`).

Dans une console PowerShell.

1. Vérifier : `.\fd-manager.ps1 test` puis `.\fd-manager.ps1 lint`.
2. Commiter (sinon l'étiquette finit en `-dirty`).
3. Publier (trois images, étiquettées `aaaammjj-hhmm-<commit>`) :

   ```powershell
   .\fd-manager.ps1 publish
   ```

	Noter l'étiquette `FRAUD_IMAGE_TAG` de format `aaaammjj-hhmm-<commit>` affichée en fin de sortie.

4. Reporter l'étiquette dans `.env.prod` : fins de ligne Linux, sans BOM, et sans reconstruire le fichier, dont les mots de passe générés sont en service sur l'instance. Noter l'ancienne étiquette : c'est le retour arrière.

   ```powershell
   $f = (Resolve-Path .env.prod).Path
   $t = [IO.File]::ReadAllText($f) -replace '(?m)^FRAUD_IMAGE_TAG=.*$', 'FRAUD_IMAGE_TAG=<etiquette>'
   [IO.File]::WriteAllText($f, $t, (New-Object Text.UTF8Encoding($false)))
   Select-String -Path .env.prod -Pattern '^FRAUD_IMAGE_TAG='
   ```

5. Déployer : copie de `compose.prod.yml`, du proxy et de `.env.prod`, puis `pull`. Cette commande ne démarre rien.

   ```powershell
   .\fd-manager.ps1 deploy
   ```

6. Suspendre le flux temps-réel : 
	
   ```powershell
   .\fd-manager.ps1 realtime -Stop -Target scw
   .\fd-manager.ps1 realtime -Target scw          # attendre la fin du run en cours
   ```
   
	*Si le schéma de la base change* (nouveau fichier `sql/ddl` ou `sql/maintenance`) : 

	```powershell
	.\fd-manager.ps1 init
	```

7. Passer les services sur la nouvelle étiquette, tous ou seulement ceux qui ont changé (`airflow-scheduler airflow-webserver mlflow dashboard`) :

   ```powershell
   # Si besoin : arréter le tunnel de communcation en cours avec CTRL+C
   .\fd-manager.ps1 up -Target scw
   .\fd-manager.ps1 status -Target scw            # « Les 6 services tournent, en bonne sante. »
   ssh fd-scw 'cd /opt/aia-fraud-2 && docker compose -f compose.prod.yml exec -T airflow-scheduler airflow dags list-import-errors'
   ```
   Le dernier appel doit répondre `No data found`. Redémarrer l'ordonnanceur peut couper le run en cours : rien n'est perdu, le run suivant reprend la file.

8. Reprendre le flux : 

   ```powershell
   .\fd-manager.ps1 realtime -Start -Target scw
   ```

9. Contrôler : 

   ```powershell
   .\fd-manager.ps1 health -Target scw
   ```
   
   Relancer le tunnel de communication : 
   ```powershell
   .\fd-manager.ps1 tunnel
   ```

   et vérifier la grille de runs de `dag_ingest` dans la console *Airflow*.

**Retour arrière** : remettre l'ancienne étiquette dans `.env.prod` (étape 4), puis `deploy` et `up -Target scw`.

**Ménage** : les anciennes images restent sur le disque de l'instance. Elles partagent leurs couches, donc chacune ne prend que quelques Mo (`ssh fd-scw 'docker system df'`). Une fois la nouvelle étiquette stable, on peut les retirer avec `ssh fd-scw 'docker image prune -a'`. Cette commande supprime toutes les images qui ne sont pas utilisées par un conteneur, donc aussi celle du retour arrière.

---

## Annexe : details des commandes `fd-manager.ps1`
### `fd-manager.ps1 snapshot`

**1. Vérifier que le CLI est là** (`Assert-Scw`) :
```powershell
scaleway-cli version
```
Le script cherche `scw`, puis `scaleway-cli`. S'il ne trouve ni l'un ni l'autre, il s'arrête.

**2. Retrouver le volume par son nom** :
```powershell
scaleway-cli block volume list name=aia-fraud-2-data zone=fr-par-1 -o json
```
- Le filtre `name=` de l'API peut aussi renvoyer des noms qui ne font que *contenir* ce texte. Le script ne garde donc que le volume dont le nom est **exactement** `aia-fraud-2-data`.
- Il exige **exactement un** volume. S'il en trouve zéro ou deux, il refuse plutôt que de deviner.
- Il garde l'identifiant (`id`) du volume pour la suite.

**3a. `snapshot list` : afficher les instantanés du volume**
```powershell
scaleway-cli block snapshot list volume-id=<id-du-volume> zone=fr-par-1 order-by=created_at_desc
```

**3b. `snapshot` : en créer un et attendre qu'il soit prêt**
```powershell
# nom daté, par exemple aia-fraud-2-data-20261218-1035
scaleway-cli block snapshot create volume-id=<id-du-volume> name=aia-fraud-2-data-20261218-1035 zone=fr-par-1 -o json
scaleway-cli block snapshot wait <id-de-l-instantane> zone=fr-par-1
scaleway-cli block snapshot get  <id-de-l-instantane> zone=fr-par-1
```
- `create` demande l'instantané et rend la main tout de suite. L'instantané est d'abord dans un état transitoire (en création).
- `wait` attend qu'il atteigne un état stable, normalement *available*.
- `get` affiche l'instantané final : son nom, sa taille, son état et sa date de création.

**Ce que la commande ne fait pas :**
- Supprimer un instantané (`scaleway-cli block snapshot delete …`). 
- Agir depuis l'instance : les tâches passent par l'API *Scaleway*, avec le local profil `scw` (`~/.config/scw/config.yaml`), donc aucune clé n'est nécessaire sur l'instance.

---
