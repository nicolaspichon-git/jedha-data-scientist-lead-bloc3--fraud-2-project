---
version: v20
locale: fr
block: B32
lot: B32-L8
tags:
  - _RNCP38777
  - _2026
  - aia
  - aia/bc03
  - fraud-project
  - fraud-project/step-1
  - fraud-project/data-infrastructure/design
  - covers/B32-EC1-01
  - covers/B32-EC1-02
  - covers/B32-EC1-03
  - covers/B32-EC3-01
  - covers/B32-EC3-02
  - covers/B32-EC4-02
  - covers/B32-EC4-03
  - covers/B32-EC4-06
  - covers/B32-EC4-07
  - covers/B32-EC5-01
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

*AUTOMATIC FRAUD DETECTION* PROJECT
===

# 1. Data Infrastructure Design

> *Nicolas Pichon --- AIA RNCP 38777 / BC03 / Data Infrastructure Design / v20 --- 2027/01/26.*
---
## 1.0. Contexte 

Ce document présente l'architecture de l'infrastructure de données spécifiée dans \[B32-D0\].
## 1.1. Vue d'ensemble

#### 1.1.1. Objectifs métier 

Les deux objectifs métiers posés dans  \[B32-D0\], *B32-G1* et *B32-G2*, sont couverts intégralement par le système : 
- *B32-G1* : une transaction est ingérée, elle est validée, enrichie, scorée, persistée, et l'analyste est notifié en cas de signalement de fraude probable ; 
- *B32-G2* : chaque matin, le métier recoit un bilan du traffic de la veille, incluant la performance observée du modèle.

#### 1.1.2. Pipelines automatisés
<!-- Covers: B32-EI1-01, B32-EC3-01. -->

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
<!-- Covers: B32-EC1-01, B32-EC1-02, B32-EC1-03. -->

| Dimension        | Valeur                                                            | Conséquences |
| ---------------- | ----------------------------------------------------------------- | ------------------------------ |
| **Vélocité**     | 1 appel/minute, de 0 à n transactions par appel (limite du producteur : 10 appels/minute) | Traitement par *micro-lots*, sans service de scoring résident |
| **Volume**       | ≈ 2 730 transactions/jour, 1 296 675 lignes d'historique (`fraudTrain`), ≈ 1,5 Go/an | Base relationnelle *mono-noeud*, non distribuée |
| **Typologie**    | JSON, horodatage en millisecondes, 22 attributs dont 8 nominatifs | Normalisation des horodatages, pseudonymisation, règles de validation |
| **Fraudulosité** | 0,43 % sur la plage rejouée, soit ≈ 12 fraudes/jour | Moins d'une fraude par heure. Capacité des analystes : 50 alertes/jour en moyenne, 70 au 90e centile, 100 au plus sur 24 h glissantes (4 min par alerte ; 2 analystes les jours chargés) |

### 1.1.4. Pile technique
<!-- Covers: B32-EE1-02. -->

Les composants principaux de l'infrastructure sont conteneurisés (*Airflow*, *PostgreSQL*, *MLflow*, producteur temps-réel *FastAPI*, dashboard *Streamlit*) mais le système complet n'est encore déployé que *localement* (*on-premise*).

| Technologie                                 | Rôle                                                                                                                          |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| **Docker&nbsp;Compose**                     | déploiement                                                                                                                   |
| **Airflow**                                 | orchestration des traitements                                                                                                 |
| **Airflow&nbsp;Variables&nbsp;+&nbsp;YAML** | configurations et paramètres des politiques                                                                                   |
| **PostgreSQL**                              | persistence des données structurées :<br/>`raw_events` (JSONB), `transactions`, `ground_truth`, `quarantine`, `pipeline_runs`<br/>trois bases sur un serveur : métier, Airflow, MLflow, chacune avec son propriétaire |
| **MLflow**                                  | registre de modèles                                                                                                           |
| **Parquet**                                 | jeux d'entraînement versionnés                                                                                                |
| **Python**                                  | ingestion, validation, scoring, entraînement                                                                                  |
| **Streamlit**                               | rapport quotidien, pages de notification, vues d'exploitation                                                                 |

###### Justifications

| Technologie             | Justification                                                                     |
| ----------------------- | --------------------------------------------------------------------------------- |
| **Docker&nbsp;Compose** | Reproductibilité                                                                  |
| **Airflow**             | B32-C3 ; reprises, journaux, interface                                             |
| **PostgreSQL**          | volumétrie modeste ; `JSONB` pour la zone brute ; immuabilité par retrait de droits (`REVOKE UPDATE, DELETE, TRUNCATE`) et rôle de purge dédié |
| **MLflow**              | « mise en production » exigée par l'énoncé                                        |
| **Parquet**             | Seconde technologie de stockage ; sert B32-C2                                      |
| **scikit-learn**        | modèle : `sklearn.ensemble.HistGradientBoostingClassifier`                        |
| **Streamlit**           | Lit directement les données de rapport dans *PostgreSQL*                          |

*Parquet* : permet de versionner les jeux d'entraînement hors de la base.

<div style="page-break-after: always;"></div>

### 1.1.5. Architecture générale
<!-- Covers: B32-EE1-02, B32-EE1-03, B32-EI1-05, B32-EC3-02. -->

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

**R4.** Le processus d'ingestion, qui comprend également la phase de notification en cas de détection de fraude, est décomposé en 3 sous-processus virtuels pour clarifier les flux de données : (3a) écrit tout de suite les évènements bruts dans le *Bronze* avec de passer la main à (3b) ; (3b) reprend les évènements bruts, les traite, prédit un score de fraude et notifie une fraude détectée ; (3c), déclenché indépendamment toutes les 5 minutes, compare les évènements bruts avec les logs d'exécution dans *Runs* pour repérer les transactions perdues et notifie un canal d'opérateur en cas d'erreur. (3c) est séparé de (3a)/(3b) pour pouvoir signaler leur arrêt : un contrôle placé dans le processus qu'il surveille ne s'exécute plus quand ce processus s'arrête. La séquence peut éventuellement être rejoué à partir de (3b).

### 1.1.6. Contrat du producteur temps réel
<!-- Covers: B32-EC1-01, B32-EC1-02. -->

*Objet :* spécifier ce que le système attend de sa source de transactions temps réel, indépendamment de la façon dont elle est réalisée. Le simulateur de l'énoncé \[R4\] ne respecte pas ce contrat : il tire une transaction au hasard à chaque appel, sans chronologie. Le producteur utilisé pour la démonstration le réalise ; il est décrit avec son code.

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

| Code | Cas |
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

###### Remarque : des variables sans fenêtre de temps

L'historique d'entraînement (`fraudTrain`) s'arrête en juin 2020 ; le flux est daté de décembre 2026. Les variables d'historique du porteur sont cumulées depuis sa première transaction connue, **sans fenêtre de temps** : elles ne sont pas faussées par cet écart. En contrepartie, le modèle n'a pas de variable de vélocité (nombre de transactions de la dernière heure, montant des dernières 24 h), qui serait la parade naturelle à une fraude en rafale.

<div style="page-break-after: always;"></div>

## 1.2. Chargement des données historiques
<!-- Covers: B32-EI2-03, B32-EI2-04. -->

*Object :* amorcer le système : charger les transactions historiques libellées pour disposer d'un jeu
d'entraînement et d'un historique comportemental.

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-1.md]]

<div style="page-break-after: always;"></div>

## 1.3. Entrainement du modèle de scoring de fraude
<!-- Covers: B32-EE2-03, B32-EI2-05. -->

*Object :* produire et enregistrer un modèle à partir des transactions et des verdicts connus à partir d'une certaine date de coupure.

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-2.md]]

<div style="page-break-after: always;"></div>

## 1.4. Ingestion continue des données temps-réelles avec notification de fraude

### 1.4.1. Fetching
<!-- Covers: B32-EE1-01, B32-EI1-03. -->
*Objet :* Récupérer, à chaque exécution, toutes les transactions arrivées depuis la dernière reçue, et les stocker en l'état dans le magasin *Raw Events*. L'instant de reprise (`since`) est la dernière `current_time` enregistrée dans *Raw Events*, relue en base : la tâche reste sans état et rattrape seule une interruption (24 h au plus). Une transaction déjà reçue n'est pas réécrite (dédoublonnage sur `trans_num`) : un rejeu de la tâche ne produit pas de doublon. Une exécution demande au plus 2 000 transactions (`limit`) : un rattrapage se fait en plusieurs exécutions, chacune repartant de la dernière reçue. Aucune transaction due n'est pas une erreur ; un appel en échec fait échouer l'exécution sans rien perdre, la suivante redemandant à partir du même instant. Deux réponses de la source sont signalées au responsable du pipeline sur le canal d'exploitation : un `since` sorti de la fenêtre de reprise (422), où la lecture reprend au bord de la fenêtre et les transactions perdues entre les deux sont nommées, et la fin de la source (410).

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-3-1.md]]

<div style="page-break-after: always;"></div>

### 1.4.2. Processing + Fraud Alerting
<!-- Covers: B32-EE3-01, B32-EC5-01, B32-EC4-06. -->
*Objet :* Récupérer les dernières transactions de *Raw Events* par lot, les prétraiter, les valider, les pseudonomiser, les enregistrer, prédire les scores de fraude, enregistrer les scores, journaliser la séance d'exécution dans *Runs*, notifier en cas de détection de fraude.

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-3-2.md]]

<div style="page-break-after: always;"></div>

### 1.4.3. Ingestion Monitoring + Ops Alerting
<!-- Covers: B32-EC4-02, B32-EC4-03. -->
*Objet :* détecter les erreurs d'ingestion en comparant les derniers évènements bruts avec les journaux d'exécution de *Runs*, toutes les 5 minutes, indépendamment de l'ingestion (y compris son arrêt complet). Seuls les changements d'état des contrôles sont notifiés au responsable du pipeline, sur un canal distinct de celui de l'analyste (deux *webhooks* Discord).

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-3-3.md]]

<div style="page-break-after: always;"></div>

### 1.4.4. Ingestion de verdicts
<!-- Covers: B32-EI2-01, B32-EI5-01. -->

###### Diagramme
![[diagrams/fraud-project--data-infrastructure--diagram-3-4.md]]

<div style="page-break-after: always;"></div>

## 1.5. Reporting quotidien
<!-- Covers: B32-EE3-02, B32-EI1-02. -->
*Objet :* produire périodiquement, le matin, un rapport des transactions et des fraudes prédites de la veille.

###### Diagramme 
![[diagrams/fraud-project--data-infrastructure--diagram-4.md]]

<div style="page-break-after: always;"></div>

## 1.6. Purge des données brutes et des journaux
<!-- Covers: B32-EC4-07. -->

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
