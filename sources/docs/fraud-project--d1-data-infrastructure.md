---
version: v19
locale: fr
tags:
  - _RNCP38777
  - _2026
  - aia
  - aia/bc03
  - fraud-project
  - fraud-project/step-1
  - fraud-project/data-infrastructure/design
---

*AUTOMATIC FRAUD DETECTION* PROJECT
===

# 1. Data Infrastructure Design

> *Nicolas Pichon --- AIA RNCP 38777 / BC03 / Data Infrastructure Design / v19 --- 2026/11/16.*
---
## 1.0. Contexte 

Ce document présente l'architecture de l'infrastructure de données spécifiée dans \[B32-D0\].
## 1.1. Vue d'ensemble

#### 1.1.1. Objectifs métier 

Les deux objectifs métiers posés dans  \[B32-D0\], *B32-G1* et *B32-G2*, sont couverts intégralement par le système : 
- *B32-G1* : une transaction est ingérée, elle est validée, enrichie, scorée, persistée, et l'analyste est notifié en cas de signalement de fraude probable ; 
- *B32-G2* : chaque matin, le métier recoit un bilan du traffic de la veille, incluant la performance observée du modèle.

#### 1.1.2. Pipelines automatisés

Pour couvrir les objectifs du métier et les automatiser, on a mis en place 6 pipelines de données dont 5 sont automatisés :

| Traitement            | Cadence                      | Objet                                                        |
| --------------------- | ---------------------------- | ------------------------------------------------------------ |
| `dag_load_history`    | manuel                       | amorçage : jeu d'entraînement et antériorité comportementale |
| `dag_ingest`          | chaque minute                | ingestion, scoring, notification, contrôles                  |
| `dag_ingest_verdicts` | quotidien, 02:00             | écriture différée du verdict : `label_ts = txn_ts + délai`   |
| `dag_train`           | hebdomadaire, 3:00           | construction du jeu, entraînement, enregistrement            |
| `dag_daily`           | quotidien, 06:00             | bilan métier et performance du modèle                        |
| `dag_purge`           | hebdomadaire, dimanche 04:00 | purge au-delà de la durée de conservation                    |

### 1.1.3. Volumétrie retenue 

| Dimension        | Valeur                                                            | Conséquences |
| ---------------- | ----------------------------------------------------------------- | ------------------------------ |
| **Vélocité**     | 1 appel/minute, de 0 à n transactions par appel (limite du producteur : 10 appels/minute) | Traitement par *micro-lots*, sans service de scoring résident |
| **Volume**       | ≈ 2 730 transactions/jour, 1 296 675 lignes d'historique (`fraudTrain`), ≈ 1,5 Go/an | Base relationnelle *mono-noeud*, non distribuée |
| **Typologie**    | JSON, horodatage en millisecondes, 22 attributs dont 8 nominatifs | Normalisation des horodatages, pseudonymisation, règles de validation |
| **Fraudulosité** | 0,43 % sur la plage rejouée, soit ≈ 12 fraudes/jour | Moins d'une fraude par heure : sous la capacité de l'analyste (60 alertes / 24 h) |

### 1.1.4. Pile technique

Les composants principaux de l'infrastructure sont conteneurisés (*Airflow*, *PostgreSQL*, *MLflow*, producteur temps-réel *FastAPI*, dashboard *Streamlit*) mais le système complet n'est encore déployé que *localement* (*on-premise*).

| Technologie                                 | Rôle                                                                                                                          |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| **Docker&nbsp;Compose**                     | déploiement                                                                                                                   |
| **Airflow**                                 | orchestration des traitements                                                                                                 |
| **Airflow&nbsp;Variables&nbsp;+&nbsp;YAML** | configurations et paramètres des politiques                                                                                   |
| **PostgreSQL**                              | persistence des données structurées :<br/>`raw_events` (JSONB), `transactions`, `ground_truth`, `quarantine`, `pipeline_runs` |
| **MLflow**                                  | registre de modèles                                                                                                           |
| **Parquet**                                 | jeux d'entraînement versionnés                                                                                                |
| **Python**                                  | ingestion, validation, scoring, entraînement                                                                                  |
| **Streamlit**                               | rapport quotidien, pages de notification, vues d'exploitation                                                                 |

###### Justifications

| Technologie             | Justification                                                                     |
| ----------------------- | --------------------------------------------------------------------------------- |
| **Docker&nbsp;Compose** | Reproductibilité                                                                  |
| **Airflow**             | B32-C3 ; reprises, journaux, interface                                             |
| **PostgreSQL**          | volumétrie modeste ; `JSONB` pour la zone brute ; déclencheurs pour l'immuabilité |
| **MLflow**              | « mise en production » exigée par l'énoncé                                        |
| **Parquet**             | Seconde technologie de stockage ; sert B32-C2                                      |
| **scikit-learn**        | modèle : `sklearn.ensemble.HistGradientBoostingClassifier`                        |
| **Streamlit**           | Lit directement les données de rapport dans *PostgreSQL*                          |

*Parquet* : permet de versionner les jeux d'entraînement hors de la base.

<div style="page-break-after: always;"></div>

### 1.1.5. Architecture générale

 *Object :* présenter les principaux composants de l'infrastructure, processus et bases de données, les flux de données entre eux, les flux de contrôles et les dépendances.  
 
###### Diagramme 
![[diagrams/fraud-project--data-infrastructure--diagram-0.md]]

> _\> Les numéros portés par les blocs de pipeline ((1) à (5)) renvoient aux diagrammes détaillés des processus (B3-S1 à B3-S5)._

###### Remarques
**R1.** L'ensemble est formé de trois familles de sous-systèmes :
- Pipelines portant des transactions : 
	- *Historical Data Loading*, *Transactions Ingestion*, *Models Training*, *Daily Reporting*, *Data Retention*.
- Bases de données opérationnelles :
	- *Bronze*, *Silver*
- Données transversales : 
	- *Metadata* (*Runs* et *Models Registry*), *Governance Policy*.

**R2.** L'ensemble des processus est organisé autour de la couche de données centrale *Bronze//Silver/Runs*

**R3.** Le flux de transactions passant par le modèle est presque fermé : 
- *Historical Transactions (1)* → *Models Training (2)* → *Models Registry* → *Transactions Ingestion (3b)* → potential retraining.

**R4.** Le processus d'ingestion, qui comprend également la phase de notification en cas de détection de fraude, est décomposé en 3 sous-processus virtuels pour clarifier les flux de données : (3a) écrit tout de suite les évènements bruts dans le *Bronze* avec de passer la main à (3b) ; (3b) reprend les évènements bruts, les traite, prédit un score de fraude, notifie une fraude détectée, puis passe la main à (3c) ; (3c) compare les évènements bruts avec les logs d'exécution dans *Runs* pour repérer les transactions perdues et notifie un canal d'opérateur en cas d'erreur. La séquence peut éventuellement être rejoué à partir de (3b).

### 1.1.6. Source temps réel : le producteur

*Objet :* décrire la source des transactions temps réel. Le simulateur de l'énoncé \[R4\] tire une ligne au hasard à chaque appel : la date, l'heure et le jour qu'il annonce ne disent rien de la transaction. On le remplace par un producteur propre, dérivé de son code, qui **rejoue `fraudTest` \[R3\] dans l'ordre chronologique**.

###### Correspondance temporelle

| Élément | Valeur |
| ------- | ------ |
| Décalage | `D = T0 − S0`, un nombre entier de semaines : jour de la semaine, heure et intervalles entre transactions de 2020 conservés |
| Plage de base | `fraudTest` du 22 juin au 20 septembre 2020 (13 semaines), rejouée à partir du lundi 21 décembre 2026 |
| Réserve | les 14 semaines suivantes, servies seulement pendant un essai de charge |
| Fin de la base | arrêt signalé (410) ou nouveau tour, avec des identifiants suffixés (`-r1`, `-r2`…) |

###### Typologie (B32-EC1-01)

| Dimension | Valeur |
| --------- | ------ |
| Interface | HTTP, `GET /current-transactions?since=<instant>` ; état du rejeu sur `GET /status` |
| Format | chaîne JSON contenant la forme `split` d'un tableau *pandas* (forme de l'API du cours) |
| Cardinalité | de 0 à n transactions par appel : toutes celles dues depuis `since` |
| Schéma | les 22 attributs de `fraudTest`, sans ses deux horodatages, plus `current_time` ; `is_fraud` conservé, source des verdicts |
| Encodage temporel | `current_time` : date d'origine + `D`, en millisecondes epoch UTC ; les dates de `fraudTest` sont lues comme de l'UTC |
| Débit | ≈ 2 730 transactions/jour sur la plage de base, une toutes les 32 s en moyenne ; plus espacées la nuit (≈ 38 s) que le jour (≈ 25 s) |

###### Propriétés

- **Sans état et idempotent** : la réponse ne dépend que de `since`, de l'heure et du facteur de charge ; une transaction porte toujours le même `trans_num` et la même `current_time`.
- **Reprise par le client** : le consommateur redemande à partir de la dernière `current_time` reçue ; il ne reçoit aucun doublon et rattrape seul une interruption de 24 h au plus.
- **Surcharge ×k** : `k − 1` flux tirés de la réserve se superposent au flux de base, sans jamais servir deux fois la même transaction ; ×15 possible au début du rejeu, ×2 à la fin (B32-EC1-07).

###### Limite : des variables sans fenêtre de temps

L'historique du système est `fraudTrain` : il s'arrête en juin 2020, le rejeu commence en décembre 2026. Les variables d'historique du porteur sont cumulées depuis sa première transaction connue, **sans fenêtre de temps** : elles ne sont pas faussées par cet écart de six ans. En contrepartie, le modèle n'a pas de variable de vélocité (nombre de transactions de la dernière heure, montant des dernières 24 h), qui serait la parade naturelle à une fraude en rafale. L'ajouter demanderait de recalculer l'historique à la date rejouée.

<div style="page-break-after: always;"></div>

## 1.2. Chargement des données historiques

*Object :* amorcer le système : charger les transactions historiques libellées pour disposer d'un jeu
d'entraînement et d'un historique comportemental.

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-1.md]]

<div style="page-break-after: always;"></div>

## 1.3. Entrainement du modèle de scoring de fraude

*Object :* produire et enregistrer un modèle à partir des transactions et des verdicts connus à partir d'une certaine date de coupure.

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-2.md]]

<div style="page-break-after: always;"></div>

## 1.4. Ingestion continue des données temps-réelles avec notification de fraude

### 1.4.1. Fetching
*Objet :* Récupérer, à chaque exécution, toutes les transactions arrivées depuis la dernière reçue, et les stocker en l'état dans le magasin *Raw Events*. L'instant de reprise (`since`) est la dernière `current_time` enregistrée dans *Raw Events*, relue en base : la tâche reste sans état et rattrape seule une interruption (24 h au plus). Une transaction déjà reçue n'est pas réécrite (dédoublonnage sur `trans_num`) : un rejeu de la tâche ne produit pas de doublon.

###### Diagramme
![[step-1/diagrams/fraud-project--data-infrastructure--diagram-3-1.md]]

<div style="page-break-after: always;"></div>

### 1.4.2. Processing + Fraud Alerting
*Objet :* Récupérer les dernières transactions de *Raw Events* par lot, les prétraiter, les valider, les pseudonomiser, les enregistrer, prédire les scores de fraude, enregistrer les scores, journaliser la séance d'exécution dans *Runs*, notifier en cas de détection de fraude.

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-3-2.md]]

<div style="page-break-after: always;"></div>

### 1.4.3. Checking + Ops Alerting
*Objet :* détecter les erreurs d'ingestion en comparant les derniers évènements bruts avec les journaux d'exécution de *Runs*.

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-3-3.md]]

<div style="page-break-after: always;"></div>

### 1.4.4. Ingestion de verdicts

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-3-4.md]]

<div style="page-break-after: always;"></div>

## 1.5. Reporting quotidien
*Objet :* produire périodiquement, le matin, un rapport des transactions et des fraudes prédites de la veille.

###### Diagramme 
![[diagrams/fraud-project--data-infrastructure--diagram-4.md]]

<div style="page-break-after: always;"></div>

## 1.6. Purge des données brutes et des journaux

*Objet :* appliquer la politique de rétention de la politique de gouvernance : supprimer les évènements plus âgés que la durée de conservation dans *Raw Events* et dans *Quarantine* .

###### Diagramme 
![[diagrams/fraud-project--data-infrastructure--diagram-5.md|700]]

---

<div style="page-break-after: always;"></div>

## Légendes des diagrammes
###### Liens
![[diagrams/fraud-project--data-infrastructure--diagram-legends.svg|200]]

###### Couleurs
![[diagrams/fraud-project--data-infrastructure--diagram-legends-2.svg]]

###### Formes
![[diagrams/fraud-project--data-infrastructure--diagram-legends-3.svg]]

---

## Références

#### Spécifications
- \[B32-D0\] [*Automatic Fraud Detection Project* Introduction](fraud-project--d0-introduction.pdf)
#### Ressources
- \[R3\] [Fraudulent Payments full dataset](https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv)
- \[R4\] [Real-time payment API](https://huggingface.co/spaces/sdacelo/real-time-fraud-detection)
