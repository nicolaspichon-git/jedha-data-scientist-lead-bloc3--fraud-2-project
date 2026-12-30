---
version: v33
locale: fr
block: B32
lot: B32-L8
tags:
  - _RNCP38777
  - _2026
  - aia
  - aia/bc03-2
  - fraud-2-project
  - fraud-2-project/step-1
  - fraud-2-project/data-infrastructure/design
  - covers/B32-EC1-01
  - covers/B32-EC1-02
  - covers/B32-EC1-03
  - covers/B32-EC1-04
  - covers/B32-EC1-05
  - covers/B32-EC1-06
  - covers/B32-EC1-07
  - covers/B32-EC3-01
  - covers/B32-EC3-02
  - covers/B32-EC3-04
  - covers/B32-EC3-05
  - covers/B32-EC3-06
  - covers/B32-EC4-02
  - covers/B32-EC4-03
  - covers/B32-EC4-06
  - covers/B32-EC4-07
  - covers/B32-EC4-11
  - covers/B32-EC5-01
  - covers/B32-EC5-04
  - covers/B32-EE1-01
  - covers/B32-EE1-02
  - covers/B32-EE1-03
  - covers/B32-EE2-03
  - covers/B32-EE3-01
  - covers/B32-EE3-02
  - covers/B32-EI1-01
  - covers/B32-EI1-02
  - covers/B32-EI1-03
  - covers/B32-EI1-05
  - covers/B32-EI2-01
  - covers/B32-EI2-03
  - covers/B32-EI2-04
  - covers/B32-EI2-05
  - covers/B32-EI5-01
---

*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===

# 1. Data Infrastructure Design

> *Nicolas Pichon --- AIA RNCP 38777 / BC03-2 / D1 : Data Infrastructure Design / v33 --- 2027/01/26.*
---

## Sommaire

- [1.0. Contexte](#1.0.%20Contexte)
- [1.1. Vue d'ensemble](#1.1.%20Vue%20d'ensemble)
	- [1.1.1. Objectifs métier](#1.1.1.%20Objectifs%20métier)
	- [1.1.2. Architecture générale](#1.1.2.%20Architecture%20générale)
	- [1.1.3. Pipelines de données](#1.1.3.%20Pipelines%20de%20données)
	- [1.1.4. Volumétrie retenue](#1.1.4.%20Volumétrie%20retenue)
	- [1.1.5. Pile technique](#1.1.5.%20Pile%20technique)
	- [1.1.6. Contrat du producteur temps réel](#1.1.6.%20Contrat%20du%20producteur%20temps%20réel)
- [1.2. Chargement des données historiques](#1.2.%20Chargement%20des%20données%20historiques)
- [1.3. Entraînement du modèle de scoring de fraude](#1.3.%20Entraînement%20du%20modèle%20de%20scoring%20de%20fraude)
- [1.4. Ingestion continue des données temps-réelles avec notification de fraude](#1.4.%20Ingestion%20continue%20des%20données%20temps-réelles%20avec%20notification%20de%20fraude)
	- [1.4.1. Fetching](#1.4.1.%20Fetching)
	- [1.4.2. Processing + Fraud Alerting](#1.4.2.%20Processing%20+%20Fraud%20Alerting)
	- [1.4.3. Ingestion Monitoring + Ops Alerting](#1.4.3.%20Ingestion%20Monitoring%20+%20Ops%20Alerting)
	- [1.4.4. Ingestion de verdicts](#1.4.4.%20Ingestion%20de%20verdicts)
- [1.5. Reporting quotidien](#1.5.%20Reporting%20quotidien)
- [1.6. Purge des données brutes et des journaux](#1.6.%20Purge%20des%20données%20brutes%20et%20des%20journaux)
- [1.7. Montée en charge, haute disponibilité et reprise](#1.7.%20Montée%20en%20charge,%20haute%20disponibilité%20et%20reprise)
	- [1.7.1. Disponibilité attendue](#1.7.1.%20Disponibilité%20attendue)
	- [1.7.2. Point de reprise](#1.7.2.%20Point%20de%20reprise)
	- [1.7.3. Défaillances, détection et reprise](#1.7.3.%20Défaillances,%20détection%20et%20reprise)
	- [1.7.4. Idempotence](#1.7.4.%20Idempotence)
	- [1.7.5. Montée en charge, couche par couche](#1.7.5.%20Montée%20en%20charge,%20couche%20par%20couche)
	- [1.7.6. Architecture cible : haute disponibilité](#1.7.6.%20Architecture%20cible%20haute%20disponibilité)
- [Légendes des diagrammes](#Légendes%20des%20diagrammes)
- [Références](#Références)

---

## 1.0. Contexte 

Ce document présente l'architecture de l'infrastructure de données spécifiée dans \[B32-D0\].
## 1.1. Vue d'ensemble

### 1.1.1. Objectifs métier 

Les deux objectifs métiers posés dans  \[B32-D0\], *B32-G1* et *B32-G2*, sont couverts intégralement par le système : 
- *B32-G1* : une transaction est ingérée, elle est validée, enrichie, scorée, persistée, et l'analyste est notifié en cas de signalement de fraude probable ; 
- *B32-G2* : chaque matin, le métier reçoit un bilan du trafic de la veille, incluant la performance observée du modèle.

### 1.1.2. Architecture générale
<!-- Covers: B32-EE1-02, B32-EE1-03, B32-EI1-05, B32-EC3-02. -->

 ###### Objet
 Présenter les principaux composants de l'infrastructure, processus et bases de données, les flux de données entre eux, les flux de contrôles et les dépendances.  
 
<div style="page-break-after: always;"></div>

#### 1.1.2.1. Architecture logique 
###### Diagramme 
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-0.md]]

> _\> Les numéros portés par les blocs de pipeline ((1) à (5)) renvoient aux diagrammes détaillés des processus (B3-S1 à B3-S5)._

###### Remarques
**R1.** L'ensemble est formé de trois familles de sous-systèmes :
- Pipelines portant des transactions : 
	- *Historical Data Loading*, *Transactions Ingestion*, *Models Training*, *Daily Reporting*, *Data Retention*.
- Bases de données opérationnelles :
	- *Bronze*, *Silver*
- Données transversales : 
	- *Metadata* (*Runs* et *Models Registry*), *Governance Policy*.

**R2.** L'ensemble des processus est organisé autour de la couche de données centrale *Bronze/Silver/Runs/...*

**R3.** La chaîne d'entraînement du modèle de scoring forme un circuit fermé : 
- *Historical Transactions (1)* → *Models Training (2)* → *Models Registry* → *Transactions Ingestion (with scoring) (3b)* + *Verdicts Ingestion (3d)* → improved history → periodical retraining.

**R4.** Le cœur du processus d'ingestion des transactions, qui comprend également la phase de notification en cas de détection de fraude, est composé de deux parties indépendantes  : 
- (3a) (*fetch*) écrit tout de suite les évènements bruts dans le *Bronze* puis passe la main à (3b) ; 
- (3b) (*processing*) reprend les évènements bruts, les traite, prédit un score de fraude et notifie une fraude signalée ; 
**R5.** Le processus de supervision de l'ingestion (3c) (*monitoring*), déclenché toutes les 5 minutes, compare les évènements bruts avec les logs d'exécution dans *Runs* pour repérer les transactions perdues et notifie un canal d'opérateur en cas d'erreur. (3c) est séparé de (3a)/(3b) pour pouvoir signaler leur arrêt : un contrôle placé dans le processus qu'il surveille ne s'exécute plus quand ce processus s'arrête. La séquence peut éventuellement être rejouée à partir de (3b).

#### 1.1.2.2. Architecture physique 
###### Diagramme 
![[diagrams/fraud-2-project--d1-physical-architecture--diagram-0.svg]]


### 1.1.3. Pipelines de données
<!-- Covers: B32-EI1-01, B32-EC3-01. -->

Les objectifs du métier sont réalisés par 6 pipelines de données automatisés et 1 manuel :

|   | Traitement            | Cadence                      | Objet                                                        |
| - | --------------------- | ---------------------------- | ------------------------------------------------------------ |
| ***Entraînement*** | | | |
| | `dag_load_history`    | *manuel*                       | amorçage : jeu d'entraînement et antériorité comportementale |
| | `dag_train`           | hebdomadaire, 3:00           | construction du jeu, entraînement, enregistrement            |
| ***Ingestion*** | | | |
| | `dag_ingest`          | chaque minute                | ingestion, scoring, notification, contrôles                  |
| | `dag_ingest_verdicts` | quotidien, 02:00             | écriture différée du verdict : `label_ts = txn_ts + délai`   |
| ***Rapports*** | | | |
| | `dag_daily`           | quotidien, 06:00             | bilan métier et performance du modèle                        |
| ***Purge*** | | | |
| | `dag_purge`           | hebdomadaire, dimanche 04:00 | purge au-delà de la durée de conservation                    |
| ***Surveillance*** | | | |
| | `dag_watch`           | toutes les 5 min.            | contrôles d'exploitation et signal de vie                    |

### 1.1.4. Volumétrie retenue 
<!-- Covers: B32-EC1-01, B32-EC1-02, B32-EC1-03. -->

| Dimension        | Valeur                                                            | Conséquences |
| ---------------- | ----------------------------------------------------------------- | ------------------------------ |
| **Vélocité**     | 1 appel/minute,<br/>de 0 à n transactions par appel<br/>(limite du producteur : 10 appels/minute) | Traitement par *micro-lots*, sans service de scoring résident |
| **Latence**      | objectif : 95 % des alertes notifiées<br/>en moins de 2 minutes après le paiement | 2 cycles d'ingest. *au plus* ; mesure en §1.4.3 |
| **Volume**       | ≈ 2 730 transactions/jour,<br/>1 296 675 lignes d'historique (`fraudTrain`),<br/>≈ 1,5 Go/an | Base relationnelle *mono-noeud*, non distribuée |
| **Typologie**    | JSON,<br/>horodatage en millisecondes,<br/>22 attributs dont 8 nominatifs | Normalisation des horodatages, pseudonymisation,<br/>règles de validation |
| **Fraudulosité** | 0,43 % sur la plage rejouée,<br/>soit ≈ 12 fraudes/jour | Moins d'une fraude par heure.<br/><br/>Capacité des analystes :<br/>- moyenne : 50 alertes/jour,<br/>- 90e centile : 70 alertes/jour,<br/>- max : 100 / 24 h glissantes (4 min / alerte, 2 p. les jours chargés) |

### 1.1.5. Pile technique
<!-- Covers: B32-EE1-02. -->

Les composants principaux de l'infrastructure sont conteneurisés (*Airflow*, *PostgreSQL*, *MLflow*, producteur temps-réel *FastAPI*, dashboard *Streamlit*).

| Technologie                                 | Rôle                                                                                                                          |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| **Docker&nbsp;Compose**                     | déploiement                                                                                                                   |
| **Airflow**                                 | orchestration des traitements                                                                                                 |
| **Airflow&nbsp;Variables&nbsp;+&nbsp;YAML** | configurations et paramètres des politiques                                                                                   |
| **PostgreSQL**                              | persistance des données structurées :<br/>`raw_events` (JSONB), `transactions`, `ground_truth`, `quarantine`, `pipeline_runs`<br/>trois bases sur un serveur : métier, Airflow, MLflow, chacune avec son propriétaire |
| **MLflow**                                  | registre de modèles                                                                                                           |
| **Parquet**                                 | jeux d'entraînement versionnés                                                                                                |
| **Python**                                  | ingestion, validation, scoring, entraînement                                                                                  |
| **scikit-learn** | modèle de scoring (`HistGradientBoostingClassifier`) |
| **Streamlit**                               | rapport quotidien, pages de notification, vues d'exploitation                                                                 |

###### Justifications

| Technologie             | Justification                                                                     |
| ----------------------- | --------------------------------------------------------------------------------- |
| **Docker&nbsp;Compose** | Reproductibilité                                                                  |
| **Airflow**             | B32-C3 ; reprises, journaux, interface                                             |
| **PostgreSQL**          | volumétrie modeste ; `JSONB` pour la zone brute ; immuabilité par retrait de droits (`REVOKE UPDATE, DELETE, TRUNCATE`) et rôle de purge dédié |
| **MLflow**              | « mise en production » exigée par l'énoncé                                        |
| **Parquet**             | Seconde technologie de stockage ; sert B32-C2                                      |
| **scikit-learn** | `HistGradientBoostingClassifier` accepte les catégories et les valeurs absentes sans prétraitement, et s'entraîne assez vite pour une cadence hebdomadaire |
| **Streamlit**           | Lit directement les données de rapport dans *PostgreSQL*                          |

*Parquet* : permet de versionner les jeux d'entraînement hors de la base.

###### Limite connue : Airflow 2 en fin de vie

La pile repose sur *Airflow* 2.10, repris de la première version du projet et figé au début de celle-ci. La branche 2 d'*Airflow* est en fin de vie depuis le 22 avril 2026 : elle ne reçoit plus de correctif, même de sécurité. *Airflow* 3 est disponible depuis avril 2025.

Trois mesures limitent le risque :

- l'interface d'*Airflow* n'est pas exposée sur Internet : elle n'est joignable que par un tunnel SSH, et le proxy de l'instance ne publie que le tableau de bord ;
- l'image part de la variante allégée officielle (`apache/airflow:slim-2.10.4-python3.11`), sans les connecteurs que les DAG n'utilisent pas, et ses versions sont figées par un relevé complet ;
- les métadonnées d'*Airflow* sont reconstructibles : le journal de référence (`fd_pipeline_runs`) est dans la base métier.

La migration vers *Airflow* 3 n'a pas été entreprise avant le gel du code : elle demande un changement d'architecture (serveur d'API à la place du serveur web, traitement des DAG en service séparé, nouveau SDK des tâches `airflow.sdk`, gestion de l'authentification revue). Dans le code, elle porte surtout sur les imports de contexte des tâches (`get_current_context`), sur `docker-compose.yml` et sur les commandes d'exploitation de `fd-manager` ; la logique métier (`fraud/`, `sql/`) n'en dépend pas. C'est la première évolution de l'architecture cible.

### 1.1.6. Contrat du producteur temps réel
<!-- Covers: B32-EC1-01, B32-EC1-02. -->

###### Objet 
Spécifier ce que le système attend de sa source de transactions temps réel, indépendamment de la façon dont elle est réalisée. Le simulateur de l'énoncé \[R4\] ne respecte pas ce contrat : il tire une transaction au hasard à chaque appel, sans chronologie. Le producteur utilisé pour la démonstration le réalise ; il est décrit avec son code.

###### Interface

| Élément | Contrat |
| ------- | ------- |
| Point d'accès | `GET /current-transactions?since=<instant>` ; `since` en millisecondes epoch UTC, facultatif |
| Accès | en production, réservé au système : chaque appel s'authentifie, un appel sans authentification valide est refusé (403) |
| Contenu | toutes les transactions arrivées dans l'intervalle `] since ; maintenant ]`, de 0 à n, ordonnées par `current_time` |
| Sans `since` | les transactions de la dernière minute |
| Taille de réponse | `limit=<n>`, facultatif : au plus `n` transactions, les plus anciennes, sans jamais séparer deux transactions de la même `current_time` ; le reste se redemande à partir de la dernière reçue. Le défaut est volontairement petit (100) : le client fixe le sien |
| Format | chaîne JSON contenant la forme `split` d'un tableau *pandas* (`columns`, `index`, `data`), forme de l'API du cours |
| Schéma | les attributs d'un paiement par carte (carte, porteur, adresse, marchand, catégorie, montant, positions), l'identifiant `trans_num`, l'étiquette `is_fraud` et `current_time` |
| Encodage temporel | `current_time` : instant d'arrivée de la transaction, en millisecondes epoch UTC |
| État de la source | `GET /status` : description de la source à l'instant de l'appel (facultatif, pour l'exploitation) |

###### Réponses

| Code | Cas d'usage |
| ---- | --- |
| 200 | cas nominal, y compris aucune transaction (tableau vide, colonnes présentes) |
| 422 | `since` plus ancien que la fenêtre de reprise maximale |
| 410 | la source n'a plus de transaction à servir |
| 429 | limite de débit dépassée |

###### Garanties

- **Unicité** : un `trans_num` désigne une seule transaction et n'est jamais servi pour une autre. Le producteur le suffixe du numéro de tour de rejeu, dès le premier (`-r0`, `-r1`…) : un `trans_num` du flux ne se confond jamais avec celui du corpus d'origine.
- **Stabilité** : une transaction garde toujours la même `current_time` ; deux appels sur le même intervalle renvoient les mêmes lignes.
- **Reprise** : un client qui redemande à partir de la dernière `current_time` reçue n'obtient ni perte ni doublon. La fenêtre de reprise est d'**au moins 24 heures**.
- **Débit d'appel** : au moins un appel par minute est accepté (limite : 10 appels par minute).

###### Caractéristiques du flux (B32-EC1-01, B32-EC1-02)

| Dimension | Valeur |
| --------- | ------ |
| Débit | ≈ 2 730 transactions/jour, une toutes les 32 s en moyenne ; plus espacées la nuit (≈ 38 s) que le jour (≈ 25 s) |
| Fraudulosité | ≈ 0,43 %, soit ≈ 12 fraudes/jour |
| Chronologie | jour de la semaine, heure et intervalles entre transactions réalistes |
| Surcharge | sur demande, un débit *k* fois supérieur, sans doublon, pour l'essai de charge (B32-EC1-07) |

###### Variables d'historique

L'historique d'entraînement (`fraudTrain`) s'arrête en juin 2020 ; le flux est daté de décembre 2026. Les variables d'historique du porteur sont cumulées depuis sa première transaction connue, **sans fenêtre de temps** : elles ne sont pas faussées par cet écart. En contrepartie, le modèle n'a pas de variable de vélocité (nombre de transactions de la dernière heure, montant des dernières 24 h), qui serait utile pour détecter une fraude en rafale.

<div style="page-break-after: always;"></div>

## 1.2. Chargement des données historiques
<!-- Covers: B32-EI2-03, B32-EI2-04. -->

###### Objet 
Amorcer le système : charger les transactions historiques libellées pour disposer d'un jeu
d'entraînement et d'un historique comportemental.

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-1.md]]

<div style="page-break-after: always;"></div>

## 1.3. Entraînement du modèle de scoring de fraude
<!-- Covers: B32-EE2-03, B32-EI2-05. -->

###### Objet 
Produire et enregistrer un modèle à partir des transactions et des verdicts connus à partir d'une certaine date de coupure.

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-2.md]]

<div style="page-break-after: always;"></div>

## 1.4. Ingestion continue des données temps-réelles avec notification de fraude

### 1.4.1. Fetching
<!-- Covers: B32-EE1-01, B32-EI1-03. -->

###### Objet 
Récupérer, chaque minute, les transactions arrivées depuis la dernière reçue, et les stocker en l'état dans *Raw Events*.

###### Fonctionnement
- **Point de reprise** : l'instant de reprise (`since`) est la dernière `current_time` enregistrée dans *Raw Events*. Il est relu en base à chaque exécution : la tâche ne conserve aucun état.
- **Rattrapage** : après une interruption, la lecture reprend automatiquement, dans la limite de la fenêtre de reprise du producteur (au moins 24 heures, §1.1.6). Une exécution demande au plus 2 000 transactions (`limit`) ; un long rattrapage prend donc plusieurs exécutions.
- **Doublons** : une transaction déjà reçue n'est pas réécrite (dédoublonnage sur `trans_num`).
- **Réponse vide** : l'absence de nouvelle transaction n'est pas une erreur.
- **Appel en échec** : l'exécution échoue, et la suivante redemande à partir du même instant. Aucune transaction n'est perdue.
- **Réponses signalées** au responsable du pipeline, sur le canal d'exploitation :
	- 422, `since` sorti de la fenêtre de reprise : la lecture reprend au bord de la fenêtre, et le message indique la plage perdue ;
	- 410, fin de la source.

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-1.md]]

<div style="page-break-after: always;"></div>

### 1.4.2. Processing + Fraud Alerting
<!-- Covers: B32-EE3-01, B32-EC5-01, B32-EC4-06. -->

###### Objet 
Traiter les transactions stockées dans *Raw Events*, prédire leur score de fraude et notifier l'analyste des fraudes détectées.

###### Fonctionnement
- **Étapes** : prétraitement, validation, pseudonymisation, enregistrement, calcul et enregistrement des scores, notification. L'exécution est journalisée dans *Runs*.
- **File de lots** : *Raw Events* sert de file, et l'avancement de chaque lot est enregistré dans *Stream Batches*.
- **Typage** : chaque exécution type les lots en attente, du plus ancien au plus récent, et s'arrête au premier échec.
- **Scoring** : elle score ensuite tous les lots typés et non scorés, quelle que soit l'exécution qui les a reçus.
- **Enregistrement** : chaque lot est enregistré séparément.
- **Lot en échec répété** : l'opérateur l'écarte en donnant un motif, et le traitement des lots suivants reprend.

Les règles de prétraitement, de validation, de typage et de pseudonymisation sont décrites dans l'annexe C, avec le test qui vérifie chacune d'elles.

<div style="page-break-after: always;"></div>

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-2.md]]

<div style="page-break-after: always;"></div>

### 1.4.3. Ingestion Monitoring + Ops Alerting
<!-- Covers: B32-EC4-02, B32-EC4-03. -->

###### Objet 
Détecter les erreurs et l'arrêt de l'ingestion, et les signaler au responsable du pipeline.

###### Fonctionnement
- **Méthode** : toutes les 5 minutes, un processus distinct de l'ingestion compare les derniers évènements bruts avec les journaux d'exécution de *Runs*.
- **Contrôles** : fraîcheur, exécutions vides, taux de rejet, invariant de volume, âge du plus ancien lot en attente et espace disque de l'hôte.
- **Notification** : un message est envoyé seulement quand un contrôle change d'état. Le canal est distinct de celui de l'analyste (deux *webhooks* Discord).
- **Arrêt de l'orchestrateur ou de l'hôte** : ces contrôles ne peuvent pas le signaler, car ils y sont exécutés. Deux surveillances extérieures s'en chargent :
	- un signal de vie émis à chaque passage, dont l'absence déclenche une alerte ;
	- une alerte du fournisseur quand l'instance est injoignable.

<div style="page-break-after: always;"></div>

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-3.md]]

<div style="page-break-after: always;"></div>

###### Mesures : temps, volume, erreurs, latence
<!-- Covers: B32-EC3-05. -->

Les quatre dimensions du processus d'ingestion sont mesurées en continu et affichées sur une page du tableau de bord (*Contrôles d'exploitation*). 

** Définitions**

| Dimension | Indicateur | Fenêtre | Repère déclaré | Contrôle associé<br/>(crière d'échec) |
| --------- | ---------- | ------- | -------------- | ---------------- |
| **Temps** | durée d'une exécution d'ingestion | 7 j | coupée à 2 minutes ;<br/>une exécution / min | fraîcheur : 10 minutes sans réussite |
| | durée du rapport quotidien | 7 j | un rapport chaque matin | contrôle d'absence du rapport |
| **Volume** | paiements reçus | 24 h | ≈ 2 730 par jour en moyenne (§1.1.4) | invariant de volume : aucun lot en écart |
| | alertes notifiées | 24 h | 100 au plus sur 24 heures glissantes | alerte retenue, puis envoyée plus tard |
| **Erreurs** | exécutions d'ingestion en échec | 7 j | 10 % d'exécutions vides sur une heure | exécutions vides |
| | lignes rejetées par la validation | 7 j | 5 % des lignes lues sur une heure | taux de rejet |
| **Latence** | paiement → transaction stockée | 24 h | étape intermédiaire | âge de la file : 10 minutes |
| | paiement → transaction scorée | 24 h | étape intermédiaire | idem |
| | **paiement → alerte notifiée** | 24 h | **objectif : p95 sous 2 minutes** (§1.1.4), tenu | idem |

**Mesures**

> _Valeurs relevées le 22 décembre 2026, sur le flux réel._

| Dimension | Indicateur | Mesure | Repère déclaré | Contrôle associé |
| --- | --- | --- | --- | --- |
| **Temps** | durée d'une exécution d'ingestion (7 jours) | médiane 12 s, p95 19 s | coupée à 2 minutes ; une exécution par minute | fraîcheur : 10 minutes sans réussite |
| | durée du rapport quotidien (7 jours) | médiane 14 s, p95 15 s | un rapport chaque matin | contrôle d'absence du rapport |
| **Volume** | paiements reçus (24 heures) | 3 980, soit 166 par heure ; 220 à l'heure la plus chargée | ≈ 2 730 par jour en moyenne (§1.1.4) | invariant de volume : aucun lot en écart |
| | alertes notifiées (24 heures) | 95, aucune retenue | 100 au plus sur 24 heures glissantes | alerte retenue, puis envoyée plus tard |
| **Erreurs** | exécutions d'ingestion en échec (7 jours) | 20 sur 9 875, soit 0,2 % | 10 % d'exécutions vides sur une heure | exécutions vides |
| | lignes rejetées par la validation (7 jours) | 0 sur 20 049 | 5 % des lignes lues sur une heure | taux de rejet |
| **Latence** | paiement → transaction stockée (24 heures) | médiane 33 s, p95 60 s | étape intermédiaire | âge de la file : 10 minutes |
| | paiement → transaction scorée | médiane 41 s, p95 67 s | étape intermédiaire | idem |
| | **paiement → alerte notifiée** | **médiane 44 s, p95 68 s** | **objectif : p95 sous 2 minutes** (§1.1.4), tenu | idem |

- **La latence vient surtout de la cadence** : avec une exécution par minute, un paiement attend en moyenne 30 secondes la suivante. Pour la réduire, il faudrait appeler le producteur plus souvent.
- **La marge de temps** : une exécution médiane occupe 12 des 60 secondes de sa période. Les 48 secondes restantes permettent d'absorber un rattrapage ou un débit plus élevé.
- **Les 20 échecs datent tous du 18 décembre**, jour de la démonstration de panne (registre de modèles arrêté volontairement) et de deux déploiements ; aucun les autres jours. Ils n'ont perdu aucune transaction : les lots concernés sont restés dans la file et ont été repris (§1.4.2). Les exécutions touchées par l'incident du 17 décembre (§1.7) n'y figurent pas : relancées, elles se sont terminées en succès.
- **Aucune ligne n'a été rejetée en 7 jours.** Le refus des lignes défectueuses (champ obligatoire vide, montant ou date illisible, numéro de carte invalide, doublon...) est vérifié par les tests automatisés, un par type de défaut.

###### Ajouter un contrôle
<!-- Covers: B32-EC4-11. -->
Un contrôle est une fonction qui compare une mesure à une limite déclarée. L'ajouter demande :

1. **une mesure** : une colonne de la requête des contrôles, ou un relevé sur l'hôte ;
2. **une limite** déclarée dans `governance.yml`, section `ops` ;
3. **une fonction de contrôle** et son nom dans la liste des contrôles (`fraud/health.py`), et son libellé pour l'affichage.

Le reste ne change pas, car ces éléments lisent la même liste : la tâche de contrôle, la notification au seul changement d'état, l'historique des messages, le tableau de bord et le rapport du matin. **Le pipeline d'ingestion n'est pas touché** : les contrôles lisent son journal depuis un DAG distinct.

Deux ajouts l'ont vérifié, en plus des quatre contrôles d'origine : l'âge de la file (17 décembre 2026) et l'espace disque (18 décembre). Le second, ajouté au lendemain d'un incident, n'a modifié aucune ligne de `dag_ingest`. *Limite* : changer un seuil est une simple configuration ; ajouter un contrôle demande encore d'écrire sa fonction.

<div style="page-break-after: always;"></div>

### 1.4.4. Ingestion de verdicts
<!-- Covers: B32-EI2-01, B32-EI5-01. -->

###### Objet 
Traiter les *verdicts* stockés dans *Raw Events*. 

> On rappelle que dans le cadre de cet exercice, par commodité, la source des verdicts est le producteur de transactions lui-même (les transactions émises par le producteur sont étiquetées à leur création). Dans ce cadre, la date d'émission du verdict est simulée, et fixée à un décalage de 24 heures dans le futur de la date d'émission de la transaction. 

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-4.md]]

<div style="page-break-after: always;"></div>

## 1.5. Reporting quotidien
<!-- Covers: B32-EE3-02, B32-EI1-02. -->

###### Objet 
Produire périodiquement, le matin, un rapport des transactions et des fraudes prédites de la veille.

###### Diagramme 
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-4.md]]

<div style="page-break-after: always;"></div>

## 1.6. Purge des données brutes et des journaux
<!-- Covers: B32-EC4-07. -->

###### Objet 
Appliquer la politique de rétention de la politique de gouvernance : supprimer les évènements plus âgés que la durée de conservation dans *Raw Events* et dans *Quarantine* .

###### Diagramme 
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-5.md]]

<div style="page-break-after: always;"></div>

## 1.7. Montée en charge, haute disponibilité et reprise
<!-- Covers: B32-EC1-04, B32-EC1-06, B32-EC5-04. -->

###### Objet 
Décrire la disponibilité attendue de la configuration réalisée, ses défaillances et la reprise de chacune, puis l'évolution de l'infrastructure en cas de besoin de montée en charge ou de disponibilité.

### 1.7.1. Disponibilité attendue

- **Configuration réalisée** : un seul nœud d'orchestration (Airflow, registre de modèles, tableau de bord), une base PostgreSQL gérée mono-nœud. Pas de haute disponibilité : une panne de l'orchestrateur suspend l'ingestion, l'analyse et les alertes jusqu'à son redémarrage.
- **Tolérance** : une interruption plus courte que la fenêtre de reprise du producteur (au moins 24 heures, §1.1.6) ne perd aucune transaction ; elle retarde seulement les scores et les alertes. Au-delà, la plage perdue est indiquée dans un message au responsable du pipeline (B32-EI4-01).
- **Détection** : une ingestion arrêtée est signalée au responsable du pipeline 10 à 15 minutes après la dernière exécution réussie (§1.4.3) ; l'arrêt du nœud d'orchestration lui-même, par deux surveillances extérieures : le signal de vie qui cesse (environ 15 minutes) et l'alerte du fournisseur sur l'instance injoignable (5 à 10 minutes).
- **Maintenance** : un arrêt volontaire (mise à jour, changement d'hôte) suit la même règle que la panne : arrêter, puis redémarrer, éventuellement ailleurs, dans la fenêtre de reprise.

### 1.7.2. Point de reprise
<!-- Covers: B32-EC3-06. -->

L'instant de reprise (`since`) n'est pas gardé par l'orchestrateur : il est relu à chaque exécution dans *Raw Events*, par source (§1.4.1), et l'écriture y est dédoublonnée sur `trans_num`. Une panne, une pause, un redémarrage ou un **changement d'hôte en cours de flux** relèvent donc du même mécanisme : on arrête, on relance, et le premier appel rattrape l'intervalle sans perte ni doublon. Deux orchestrateurs ne doivent jamais être actifs sur la même base.

### 1.7.3. Défaillances, détection et reprise
<!-- Covers: B32-EC1-05. -->

| Défaillance | Détection | Données perdues | Reprise |
| --- | --- | --- | --- |
| Producteur injoignable ou en erreur | appel en échec, exécution en échec ; alerte de fraîcheur après 10 minutes | aucune, dans la fenêtre de reprise | automatique au premier appel réussi |
| Interruption plus longue que la fenêtre (422) | message au responsable du pipeline : « transactions perdues entre X et Y » | la plage indiquée dans le message | la lecture reprend au bord de la fenêtre ; la perte est rapportée |
| Fin du rejeu du producteur (410) | message au responsable du pipeline, sur transition | aucune | relancer le producteur |
| Orchestrateur arrêté (hôte éteint, scheduler arrêté) | aucune détection interne : le signal de vie cesse (sonde extérieure) ; hôte éteint : alerte du fournisseur | aucune, dans la fenêtre de reprise | redémarrage ; le premier appel rattrape |
| Rapport du matin rattrapé avant la fin du rattrapage du flux | le rapport attend qu'une transaction postérieure à la fin de sa journée soit stockée (nouvel essai toutes les 5 minutes, 6 heures au plus) | aucune | automatique ; au-delà de 6 heures, le rapport manque et le contrôle d'absence le signale |
| Base injoignable | toutes les exécutions en échec ; contrôles en échec, sans message | aucune, dans la fenêtre de reprise | automatique |
| Base gérée perdue ou corrompue | exécutions en échec ; alerte de fraîcheur ou signal de vie absent | depuis le dernier instantané (24 heures au plus) : journal des exécutions, modèle enregistré ; transactions relues chez le producteur | restauration d'un instantané dans une nouvelle instance, puis bascule du système |
| Registre de modèles injoignable | tâche de scoring en échec en moins d'une minute ; âge de la file au-delà de 10 minutes | aucune : transactions stockées et typées, non scorées | automatique : la première exécution après son retour score tous les lots en attente |
| Lot qui échoue à chaque exécution | tâche en échec à chaque exécution ; âge de la file au-delà de 10 minutes | aucune dans *Raw Events* ; les lots suivants attendent | l'opérateur écarte le lot, avec un motif ; la file repart ; ses lignes, non exploitées, sont signalées par l'invariant de volume |
| Disque de l'hôte qui se remplit | contrôle d'espace disque au-delà de 85 %, des jours avant la saturation | aucune ; disque plein : le registre ne sert plus le modèle et le scoring s'arrête | nettoyage des images, ou agrandissement du disque par *Terraform*, sans arrêt de l'instance |
| Échec de validation ou de typage d'un lot | tâche en échec, exécution en échec | aucune dans *Raw Events* | les lots reçus et non traités sont repris dans l'ordre à l'exécution suivante |
| Canal d'alerte injoignable | tâche d'exploitation en échec ; alertes levées mais non notifiées | aucune | renvoi automatique au passage suivant (au moins une fois) |
| Statistiques du planificateur périmées par la croissance du flux | durée des requêtes de contrôle (acceptation de B3-S3 : 5 minutes au lieu de 5 secondes) | aucune | recalcul automatique toutes les 5 000 lignes modifiées sur les tables alimentées par le flux, au lieu de 10 % de la table |
| Base d'*Airflow* perdue ou corrompue | exécutions arrêtées ; alerte de fraîcheur ou signal de vie absent | historique d'*Airflow* depuis le dernier instantané ; aucune donnée métier | restauration du dossier `postgres/` depuis un instantané du volume, puis redémarrage |
| Perte de l'hôte d'orchestration | alerte du fournisseur (instance injoignable) ; signal de vie absent | journaux d'exécution d'Airflow ; aucune donnée métier | recréation de l'hôte, puis redémarrage |

###### Retour d'expérience : le disque système plein (17 décembre 2026)
<!-- Covers: B32-EC3-04. -->

Le jour de la bascule vers l'instance, les exécutions d'ingestion ont échoué pendant une heure et demie, chacune coupée par sa limite de deux minutes pendant le scoring.

- **Cause** : le disque système de l'instance, laissé à sa taille par défaut (7,9 Go utiles, dont 4,7 Go d'images), s'était rempli. Le registre de modèles, qui écrit sur son disque le modèle avant de le servir, répondait par une erreur à chaque demande ; le client réessayait sans le signaler jusqu'à la limite de l'exécution.
- **Origine** : le modèle téléchargé à chaque exécution, une fois par minute, dont chaque copie temporaire restait dans le conteneur de l'ordonnanceur (≈ 400 Mo par nuit).
- **Effet** : six lots reçus et typés, mais ni scorés ni alertés. Aucune transaction perdue ni dupliquée : les lots ont été repris dans l'ordre une fois la place rendue.
- **Correction immédiate** : le disque système porté à 30 Go par *Terraform*, sans arrêt de l'instance (agrandissement en ligne de la partition et du système de fichiers).
- **Corrections durables** :
  - *Raw Events* en file : un registre injoignable n'arrête plus le typage, et le scoring rattrape seul à son retour (§1.4.2) ;
  - le modèle téléchargé une fois par version et gardé sur le volume ; un délai court sur les appels au registre, pour une tâche en échec en moins d'une minute ;
  - deux contrôles de plus : l'âge du plus ancien lot en attente, et l'espace disque, au-delà de 85 % (§1.4.3).
- **Mesure complémentaire** : le téléchargement n'expliquait qu'une part de la durée du scoring ; la moitié venait de l'ouverture du stockage d'objets (6,2 s, l'attente d'un service de métadonnées absent chez ce fournisseur ; 0,3 s une fois désactivé). Le scoring est passé de 12 à 6 secondes.

###### Cas de la perte de l'instance distante

L'état du système est conservé hors de l'instance ; elle exécute seulement les services, et peut être recréée sans perte.

| Élément | Stockage | Perdu avec l'instance ? |
| --- | --- | --- |
| Transactions, scores, alertes, verdicts, journal des exécutions (`fd_pipeline_runs`), point de reprise | base PostgreSQL gérée, sauvegardée par le fournisseur | non |
| Registre des modèles | base gérée (`mlflow`) ; artefacts dans le stockage d'objets, versionné | non |
| Jeux d'entraînement et rapports | stockage d'objets ; sur l'instance, un simple cache | non : rapatriés au besoin (`storage pull`) |
| Code et dépendances | images du registre de conteneurs, étiquetées par commit | non |
| Définition de l'hôte | *Terraform* : instance, adresse, pare-feu, volume, premier démarrage | non |
| Métadonnées d'*Airflow* (historique des exécutions, journaux des tâches), certificat HTTPS | volume de l'instance, détaché d'elle et protégé contre la destruction ; instantanés | non si le volume survit ; sinon l'historique d'*Airflow* seul, reconstructible : le journal de référence est dans la base |
| Secrets (`.env`, comptes du tableau de bord) | poste de l'opérateur, copiés par SSH | non, tant que le poste les garde |

**Recréer l'hôte** : `terraform apply` (nouvelle instance, même adresse, même volume, que le premier démarrage ne reformate pas), `fd-manager deploy`, la connexion au registre et le compte du tableau de bord (ils étaient sur le disque de l'instance), puis `up -Target scw` et la reprise du flux. Le premier appel rattrape la coupure, sans perte tant qu'elle reste dans la fenêtre du producteur. **RTO visé : une heure** pour la recréation complète de l'hôte (non mesuré) ; la seule restauration du volume, essayée le 29 décembre 2026, a interrompu le flux 4 min 31 s ; **RPO nul** pour les données métier dans cette fenêtre. Une réserve : le nom du tableau de bord porte l'identifiant de l'instance et change avec elle, ce qui demande un nouveau certificat ; un domaine propre, en alias, éviterait ce changement.

###### Essai de restauration du volume (29 décembre 2026)

La base d'*Airflow* de l'instance a été remplacée par celle d'un instantané du volume, sans toucher à la base métier.

| Mesure | Résultat |
| --- | --- |
| Instantané restauré | 13:57 |
| Arrêt du flux | de 14:40:02 à 14:44:33, soit 4 min 31 s |
| Historique d'*Airflow* perdu | 43 minutes, l'âge de l'instantané au moment de l'arrêt |
| Données métier perdues | aucune |

- **Vérification de la restauration** : *Airflow* n'a aucune exécution d'ingestion entre 13:57:00 et 14:44:33, alors que le journal de la base métier en garde jusqu'à 14:40:02.
- **Vérification des données** : les transactions datées de l'arrêt sont en base, au même rythme qu'avant et après (12 entre 14:41 et 14:43).
- **Reprise** : au redémarrage, *Airflow* a relancé une exécution qu'il avait oubliée. Son lot, déjà enregistré, n'a pas été réécrit (annexe D, §1.D.4).
- **Limite** : la durée de cette exécution est fausse dans le journal (47 minutes), car elle va du début de la première exécution à la fin de la seconde.

###### Essai de restauration de la base gérée (30 décembre 2026)

L'instantané automatique du jour a été restauré dans une nouvelle instance de base de données, sans toucher à la base en service ni arrêter le flux.

| Mesure | Résultat |
| --- | --- |
| Sauvegarde | un instantané par jour, vers 09:15, gardé 7 jours |
| Instantané restauré | 09:16 |
| Création de l'instance restaurée | 3 min 07 s |
| Dernière transaction restaurée | 09:14:04 |
| Contenu, comparé à l'original | nombre identique de transactions (1 345 192), scores (48 517), alertes (806) et exécutions (21 971) antérieurs à 09:00 ; registre *MLflow* présent |

- **RPO de la base** : 24 heures au plus, l'écart entre deux instantanés. Les transactions manquantes seraient relues chez le producteur, qui les garde 5 jours ; le journal des exécutions et un modèle enregistré depuis l'instantané seraient perdus.
- **RTO de la base** : 3 min 07 s pour retrouver les données. La bascule du système sur la base restaurée (adresse, certificat, déploiement) n'a pas été exécutée, donc pas mesurée.
- **Accès** : la liste des adresses autorisées n'est pas reprise de l'original. L'instance restaurée accepte à sa création toutes les adresses (`0.0.0.0/0`), protégée par les seuls mots de passe : restreindre cette liste est la première action à faire. Pendant l'essai, elle a été limitée au poste de l'opérateur ; une bascule demanderait d'y ajouter l'instance *Airflow*.
- **Limite** : un instantané reste dans la même région que la base. La perte de la région n'est pas couverte.

###### Essai de restauration d'un objet du bucket (30 décembre 2026)

Un objet de contrôle a été créé, supprimé, puis récupéré grâce au versionnement du bucket.

- **Suppression** : l'objet disparaît de la liste, mais un marqueur le masque seulement ; sa version reste dans le bucket.
- **Récupération** : le retrait du marqueur rend l'objet, avec la même version et la même taille.
- **Perte** : aucune, tant que la version elle-même n'est pas supprimée. La clé du système a des droits de lecture et d'écriture sur les objets, pas de suppression (droits déclarés ; le refus n'a pas été testé).
- **Limite** : la console ne liste pas les objets supprimés ; il faut connaître leur nom, ou interroger l'API. Toutes les versions restent dans la même région.

### 1.7.4. Idempotence

Une haute disponibilité relance des tâches après un échec partiel, parfois sur une autre machine, et peut exécuter deux fois la même tâche en même temps. Chaque processus doit donc pouvoir être rejoué sans doublon. Le tableau ci-dessous en fait la synthèse ; l'annexe D la détaille tâche par tâche, avec les cas qui ne sont pas idempotents et leurs preuves.

| Situation | Garantie | Mécanisme |
| --- | --- | --- |
| Tâche relancée après un échec partiel | même état final | contraintes d'unicité, avec `ON CONFLICT` sauf pour la zone brute (`COPY`, qui échoue sur un doublon) ; lot brut identifié par l'exécution et vérifié avant écriture ; chargement historique refusé s'il a déjà eu lieu ; jeu d'entraînement réutilisé si sa recette est inchangée ; rapport du jour remplacé |
| Deux exécutions simultanées de la même tâche | pas de doublon | les contraintes d'unicité de la base empêchent le doublon : l'une des deux écritures attend l'issue de l'autre, puis échoue ou n'ajoute rien (montré sur la base réelle par `check_concurrency`, sans rien valider) ; chaque DAG est limité à une exécution à la fois (`max_active_runs=1`), ce qui écarte les rares cas qui le supposent (enregistrement d'un modèle, purge) |
| Rejeu d'un lot ancien | même état final, dans l'ordre | les lots en attente sont traités du plus ancien au plus récent : les variables d'historique d'un porteur restent calculées dans l'ordre de ses transactions |
| Effet extérieur (notification) | au moins une fois | l'envoi précède l'enregistrement ; `txn_id` permet au destinataire d'écarter un doublon ; « exactement une fois » est impossible avec un canal extérieur |
| Lecture de la source | sans effet | `GET` sans état chez le producteur |

### 1.7.5. Montée en charge, couche par couche

Le pipeline peut avoir à absorber trois sortes de variations : de volume, de source et de format.

| Variation | Ce qui est réalisé | Ce qui reste à faire |
| --- | --- | --- |
| **Volume** | de 0 à 2 000 transactions par exécution d'ingestion (limite réglable) ; 1 296 675 lignes chargées pour l'historique | voir l'essai de charge et les limites ci-dessous |
| **Source** | deux sources : le fichier historique et l'API du producteur ; chaque ligne de *Raw Events* porte la sienne | un récupérateur par nouvelle source |
| **Format : encodage** | CSV (historique) et JSON (flux), ramenés au même schéma par la validation et le typage | une fonction de lecture par nouvel encodage |
| **Format : structure** | données structurées (CSV, tables) et semi-structurées (JSON) ; la zone brute garde chaque ligne en JSON, sans schéma imposé à l'entrée | données non structurées (texte libre, image, son) : aucune source n'en fournit. Le fichier irait dans le stockage d'objets, sa référence et ses métadonnées dans *Raw Events* |

###### Essai de charge (30 décembre 2026)
<!-- Covers: B32-EC1-07. -->

Le producteur a servi jusqu'à dix flux en même temps, sur l'installation en service. L'ingestion a ensuite été arrêtée 37 minutes à ce débit, puis relancée.

| Mesure | Débit normal | 3 flux | 10 flux |
| --- | --- | --- | --- |
| Durée de la mesure | 24 h | 53 min | 20 min |
| Transactions par minute | 2,0 | 4,2 | 15,0 |
| Durée d'une exécution, médiane | 12,6 s | 13,1 s | 14,1 s |
| Durée d'une exécution, p95 | 14,9 s | 14,7 s | 16,1 s |
| Paiement → alerte, p95 | 65 s | 64 s | 61 s |
| Exécutions en échec, transactions non scorées | 0 | 0 | 0 |

- **Durée presque constante** : le scoring, étape la plus longue, prend 6 à 7 secondes quel que soit le nombre de transactions. Le volume allonge surtout le typage et le calcul des variables.
- **Rattrapage** : à la reprise, les 522 transactions en retard ont été traitées en un lot de 21 secondes. Dès l'exécution suivante, les lots étaient redevenus petits.
- **Aucune perte** : le nombre de transactions reçues a été comparé à celui que le producteur devait servir : 221 pour 221 à trois flux, 522 pour 522 au rattrapage. L'arrêt a coûté du délai, pas des données : ces 522 transactions ont attendu jusqu'à 37 minutes, au-delà de l'objectif de 2 minutes.
- **Surveillance** : l'absence du signal de vie a été signalée 15 minutes après le dernier signal, et la fraîcheur est revenue à la normale 5 minutes après la reprise.
- **Plus gros lots observés** : 1 495 transactions en 57 secondes et 1 812 en 56 secondes, au redémarrage des 14 et 15 décembre, sur l'hôte précédent.
- **Portée de l'essai** : le débit varie selon le jour et l'heure. À la même heure, dix flux représentent environ onze fois le débit de base, et trois flux 2,8 fois. Les essais sont courts et les alertes peu nombreuses (3 à 5).

###### Les limites, dans l'ordre où elles seraient atteintes

1. **Les analystes** : 100 alertes au plus sur 24 heures. Le débit normal en produit de 53 à 95 par jour (mesures des 30 et 22 décembre) : la limite serait atteinte avant deux fois ce débit, bien avant celles du système. Au-delà, les alertes sont retenues, puis envoyées plus tard ; il faudrait relever le seuil du modèle ou renforcer l'équipe.
2. **Une exécution par minute, de 2 000 transactions au plus** : les plus gros lots occupent déjà presque toute la minute. Au-delà d'environ 1 800 transactions par minute (extrapolation), le retard ne se résorberait plus.
3. **L'ordre global des traitements** : il interdit de traiter plusieurs lots en parallèle. Ordonner par porteur lèverait cette limite (ligne « Traitement » du tableau ci-dessous).

###### Évolution par couche

| Couche | Configuration réalisée | En cas de besoin | Déjà prêt |
| --- | --- | --- | --- |
| Sources | une source temps réel, un récupérateur | un récupérateur par source, dimensionné pour elle, avec son propre point de reprise | oui : *Raw Events* porte la source, le point de reprise est lu par source |
| *Raw Events* | zone brute | file d'attente entre récupération et traitement : en surcharge, la récupération suit le producteur, le traitement prend du retard puis rattrape ; la surcharge retarde le traitement, sans perte de transaction | oui, avec le traitement des lots en attente |
| Traitement (validation, typage, variables, scoring) | un traitement, ordre global | plusieurs traitements, chacun sur une partition de porteurs, l'ordre étant respecté dans la partition | non : le calcul des variables impose aujourd'hui l'ordre global |
| Orchestration | un scheduler, exécution des tâches dans le scheduler | plusieurs workers (exécuteur Celery ou Kubernetes), plusieurs schedulers coordonnés par la base | à condition que les métadonnées d'Airflow soient sur une base partagée |
| Registre de modèles | un serveur | plusieurs serveurs derrière un répartiteur | oui : son état est dans la base et le stockage d'objets |
| Tableau de bord | sur le nœud d'orchestration, derrière le proxy ; lit les rapports sur le volume de l'hôte, où *Airflow* les écrit, sans aucune clé du stockage d'objets | hors du nœud (conteneur sans serveur) : lit les rapports dans le stockage d'objets, avec une clé en lecture seule limitée aux rapports | presque : le tableau de bord va déjà chercher dans le stockage d'objets un rapport absent ; il reste à lui donner la clé, la racine distante et la bibliothèque d'accès (`pyarrow`) |
| Base | PostgreSQL géré, un nœud | instance plus grande, haute disponibilité, réplique en lecture pour le tableau de bord | oui, côté fournisseur |
| Notifications | envoi au moins une fois | file d'envoi dédiée | oui dans le principe : les alertes levées et non notifiées forment déjà cette file |
| Surveillance | contrôles exécutés par l'orchestrateur ; signal de vie vers une sonde extérieure ; alerte du fournisseur sur l'instance | supervision des services eux-mêmes (sondes HTTP, métriques des conteneurs) | oui pour l'hôte et l'orchestrateur |

### 1.7.6. Architecture cible : haute disponibilité

La configuration réalisée a un point de panne unique, accepté (l'instance, une base mono-nœud, une zone) : à ≈ 2 730 transactions par jour, une coupure d'une heure ne perd rien et retarde seulement scores et alertes. Si l'exigence change, l'évolution se ferait ainsi, sans réécrire la logique métier :

- **sortir les services de l'instance** : le tableau de bord d'abord, en conteneur sans serveur lisant les rapports dans le stockage d'objets (ligne « Tableau de bord » ci-dessus), puis le serveur *MLflow* ;
- **plusieurs ordonnanceurs *Airflow*** sur une base de métadonnées partagée et gérée, sur des instances de zones différentes ; les tâches sur des workers ;
- **base gérée en haute disponibilité** : un nœud de secours prend le relais si le nœud principal tombe. Le fournisseur propose cette option pour le type d'instance utilisé ; elle s'active sur l'instance existante, sans retour possible vers un seul nœud. Une réplique en lecture servirait le tableau de bord ;
- **surveillance extérieure à l'hôte** : en place pour l'hôte et l'orchestrateur (alerte du fournisseur sur l'instance injoignable, signal de vie de `dag_watch`, qui ne peut pas signaler la panne de la machine qui l'exécute) ; à étendre aux services eux-mêmes ;
- **secrets dans un coffre** (le gestionnaire de secrets du fournisseur) plutôt que dans un fichier `.env` : aujourd'hui, ils sont en clair sur le disque du poste de l'opérateur et de l'instance (lisibles par `root` seul), copiés par SSH, sans journal d'accès, et chaque rotation se fait à la main dans les deux fichiers ; un coffre les délivre au démarrage des services, trace qui les lit et rend la rotation centrale ;
- **instantanés du volume automatisés** : réguliers (hebdomadaires, par exemple), avec une rotation qui garde les plus récents, déclenchés hors de l'instance par une identité limitée à cet usage ; ils ne sauvegardent que des données reconstructibles (métadonnées d'*Airflow*, certificat) et raccourcissent la reconstruction de l'hôte ; aujourd'hui, ils sont déclenchés à la main par l'opérateur ;
- **gamme d'instances avec engagement de service** (la gamme DEV1 n'en a pas), et l'état *Terraform* dans un stockage partagé.

Cette évolution est possible parce que chaque processus peut déjà être rejoué sans doublon (tableau d'idempotence ci-dessus).

---

<div style="page-break-after: always;"></div>

## Légendes des diagrammes

###### Liens
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-legends.svg|200]]

###### Couleurs
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-legends-2.svg]]

###### Formes
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-legends-3.svg]]

---

## Références

#### Spécifications
- \[B32-D0\] [*Automatic Fraud Detection Project* Introduction](fraud-2-project--d0-requirements.pdf)
#### Ressources
- \[R3\] [Fraudulent Payments full dataset](https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv)
- \[R4\] [Real-time payment API](https://huggingface.co/spaces/sdacelo/real-time-fraud-detection)
