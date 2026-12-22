---
version: v26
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
  - covers/B32-EC1-06
  - covers/B32-EC3-01
  - covers/B32-EC3-02
  - covers/B32-EC3-05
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

> *Nicolas Pichon --- AIA RNCP 38777 / BC03-2 / D1 : Data Infrastructure Design / v26 --- 2027/01/26.*
---
## 1.0. Contexte 

Ce document présente l'architecture de l'infrastructure de données spécifiée dans \[B32-D0\].
## 1.1. Vue d'ensemble

### 1.1.1. Objectifs métier 

Les deux objectifs métiers posés dans  \[B32-D0\], *B32-G1* et *B32-G2*, sont couverts intégralement par le système : 
- *B32-G1* : une transaction est ingérée, elle est validée, enrichie, scorée, persistée, et l'analyste est notifié en cas de signalement de fraude probable ; 
- *B32-G2* : chaque matin, le métier recoit un bilan du traffic de la veille, incluant la performance observée du modèle.

### 1.1.2. Pipelines automatisés
<!-- Covers: B32-EI1-01, B32-EC3-01. -->

Pour couvrir les objectifs du métier et les automatiser, on a mis en place 6 pipelines de données dont 5 sont automatisés :

| Traitement            | Cadence                      | Objet                                                        |
| --------------------- | ---------------------------- | ------------------------------------------------------------ |
| ***Entrainement***    |                              |                                                              |
| `dag_load_history`    | manuel                       | amorçage : jeu d'entraînement et antériorité comportementale |
| `dag_train`           | hebdomadaire, 3:00           | construction du jeu, entraînement, enregistrement            |
| ***Ingestion***       |                              |                                                              |
| `dag_ingest`          | chaque minute                | ingestion, scoring, notification, contrôles                  |
|                       |                              |                                                              |
| `dag_ingest_verdicts` | quotidien, 02:00             | écriture différée du verdict : `label_ts = txn_ts + délai`   |
| ***Rapports***        |                              |                                                              |
| `dag_daily`           | quotidien, 06:00             | bilan métier et performance du modèle                        |
| ***Purge***           |                              |                                                              |
| `dag_purge`           | hebdomadaire, dimanche 04:00 | purge au-delà de la durée de conservation                    |
| ***Surveillance***    |                              |                                                              |
| `dag_watch`           | toutes les 5 min.            | ...                                                          |

### 1.1.3. Volumétrie retenue 
<!-- Covers: B32-EC1-01, B32-EC1-02, B32-EC1-03. -->

| Dimension        | Valeur                                                            | Conséquences |
| ---------------- | ----------------------------------------------------------------- | ------------------------------ |
| **Vélocité**     | 1 appel/minute, de 0 à n transactions par appel (limite du producteur : 10 appels/minute) | Traitement par *micro-lots*, sans service de scoring résident |
| **Latence**      | objectif : 95 % des alertes notifiées en moins de 2 minutes après le paiement | Deux cycles d'ingestion au plus ; mesure en §1.4.3 |
| **Volume**       | ≈ 2 730 transactions/jour, 1 296 675 lignes d'historique (`fraudTrain`), ≈ 1,5 Go/an | Base relationnelle *mono-noeud*, non distribuée |
| **Typologie**    | JSON, horodatage en millisecondes, 22 attributs dont 8 nominatifs | Normalisation des horodatages, pseudonymisation, règles de validation |
| **Fraudulosité** | 0,43 % sur la plage rejouée, soit ≈ 12 fraudes/jour | Moins d'une fraude par heure. Capacité des analystes : 50 alertes/jour en moyenne, 70 au 90e centile, 100 au plus sur 24 h glissantes (4 min par alerte ; 2 analystes les jours chargés) |

### 1.1.4. Pile technique
<!-- Covers: B32-EE1-02. -->

Les composants principaux de l'infrastructure sont conteneurisés (*Airflow*, *PostgreSQL*, *MLflow*, producteur temps-réel *FastAPI*, dashboard *Streamlit*) ~~mais le système complet n'est encore déployé que *localement* (*on-premise*)~~.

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

###### Limite connue : Airflow 2 en fin de vie

La pile repose sur *Airflow* 2.10, repris de la première version du projet et figé au début de celle-ci. La branche 2 d'*Airflow* est en fin de vie depuis le 22 avril 2026 : elle ne reçoit plus de correctif, même de sécurité. *Airflow* 3 est disponible depuis avril 2025.

Le risque est contenu, sans être nul :

- l'interface d'*Airflow* n'est pas exposée sur Internet : elle n'est joignable que par un tunnel SSH, et le proxy de l'instance ne publie que le tableau de bord ;
- l'image part de la variante allégée officielle (`apache/airflow:slim-2.10.4-python3.11`), sans les connecteurs que les DAG n'utilisent pas, et ses versions sont figées par un relevé complet ;
- les métadonnées d'*Airflow* sont reconstructibles : le journal qui fait foi (`fd_pipeline_runs`) est dans la base métier.

La migration vers *Airflow* 3 n'a pas été entreprise avant le gel du code : ce n'est pas une mise à jour mais un changement d'architecture (serveur d'API à la place du serveur web, traitement des DAG en service séparé, nouveau SDK des tâches `airflow.sdk`, gestion de l'authentification revue). Dans le code, elle porte surtout sur les imports de contexte des tâches (`get_current_context`), sur `docker-compose.yml` et sur les commandes d'exploitation de `fd-manager` ; la logique métier (`fraud/`, `sql/`) n'en dépend pas. C'est la première évolution de l'architecture cible.

<div style="page-break-after: always;"></div>

### 1.1.5. Architecture générale
<!-- Covers: B32-EE1-02, B32-EE1-03, B32-EI1-05, B32-EC3-02. -->

 *Object :* présenter les principaux composants de l'infrastructure, processus et bases de données, les flux de données entre eux, les flux de contrôles et les dépendances.  
 
#### 1.1.5.1. Architecture logique 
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

**R3.** La chaîne d'entrainement du modèle de scoring forme un circuit fermé : 
- *Historical Transactions (1)* → *Models Training (2)* → *Models Registry* → *Transactions Ingestion (with scoring) (3b)* + *Verdicts Ingestion (3d)* → improved history → periodical retraining.

**R4.** Le coeur du processus d'ingestion des transactions, qui comprend également la phase de notification en cas de détection de fraude, est composé de deux parties indépendantes  : 
- (3a) (*fetch*) écrit tout de suite les évènements bruts dans le *Bronze* puis passe la main à (3b) ; 
- (3b) (*processing*) reprend les évènements bruts, les traite, prédit un score de fraude et notifie une fraude signalée ; 
**R5.** Le processus de supervision de l'ingestion (3c) (*monitoring*), déclenché toutes les 5 minutes, compare les évènements bruts avec les logs d'exécution dans *Runs* pour repérer les transactions perdues et notifie un canal d'opérateur en cas d'erreur. (3c) est séparé de (3a)/(3b) pour pouvoir signaler leur arrêt : un contrôle placé dans le processus qu'il surveille ne s'exécute plus quand ce processus s'arrête. La séquence peut éventuellement être rejoué à partir de (3b).

#### 1.1.5.2. Architecture physique 
###### Diagramme 
![[diagrams/fraud-2-project--d1-physical-architecture--diagram-0.svg]]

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
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-1.md]]

<div style="page-break-after: always;"></div>

## 1.3. Entrainement du modèle de scoring de fraude
<!-- Covers: B32-EE2-03, B32-EI2-05. -->

*Object :* produire et enregistrer un modèle à partir des transactions et des verdicts connus à partir d'une certaine date de coupure.

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-2.md]]

<div style="page-break-after: always;"></div>

## 1.4. Ingestion continue des données temps-réelles avec notification de fraude

### 1.4.1. Fetching
<!-- Covers: B32-EE1-01, B32-EI1-03. -->
*Objet :* Récupérer, à chaque exécution, toutes les transactions arrivées depuis la dernière reçue, et les stocker en l'état dans le magasin *Raw Events*. L'instant de reprise (`since`) est la dernière `current_time` enregistrée dans *Raw Events*, relue en base : la tâche reste sans état et rattrape seule une interruption (24 h au plus). Une transaction déjà reçue n'est pas réécrite (dédoublonnage sur `trans_num`) : un rejeu de la tâche ne produit pas de doublon. Une exécution demande au plus 2 000 transactions (`limit`) : un rattrapage se fait en plusieurs exécutions, chacune repartant de la dernière reçue. Aucune transaction due n'est pas une erreur ; un appel en échec fait échouer l'exécution sans rien perdre, la suivante redemandant à partir du même instant. Deux réponses de la source sont signalées au responsable du pipeline sur le canal d'exploitation : un `since` sorti de la fenêtre de reprise (422), où la lecture reprend au bord de la fenêtre et les transactions perdues entre les deux sont nommées, et la fin de la source (410).

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-1.md]]

<div style="page-break-after: always;"></div>

### 1.4.2. Processing + Fraud Alerting
<!-- Covers: B32-EE3-01, B32-EC5-01, B32-EC4-06. -->
*Objet :* Récupérer les dernières transactions de *Raw Events* par lot, les prétraiter, les valider, les pseudonomiser, les enregistrer, prédire les scores de fraude, enregistrer les scores, journaliser la séance d'exécution dans *Runs*, notifier en cas de détection de fraude. *Raw Events* sert de file : chaque exécution reprend les lots reçus et non traités, les type du plus ancien au plus récent en s'arrêtant au premier échec, et score tous les lots typés et non scorés, quelle que soit l'exécution qui les a reçus ; chaque lot est enregistré seul, et l'avancement de chacun est tenu dans *Stream Batches*. Un lot qui échoue à chaque exécution est écarté par l'opérateur, avec un motif, et la file repart. Les règles de prétraitement, de validation, de typage et de pseudonymisation sont spécifiées en annexe C, avec le test qui vérifie chacune d'elles.

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-2.md]]

<div style="page-break-after: always;"></div>

### 1.4.3. Ingestion Monitoring + Ops Alerting
<!-- Covers: B32-EC4-02, B32-EC4-03. -->
*Objet :* détecter les erreurs d'ingestion en comparant les derniers évènements bruts avec les journaux d'exécution de *Runs*, toutes les 5 minutes, indépendamment de l'ingestion (y compris son arrêt complet). Seuls les changements d'état des contrôles sont notifiés au responsable du pipeline, sur un canal distinct de celui de l'analyste (deux *webhooks* Discord). Six contrôles : fraîcheur, exécutions vides, taux de rejet, invariant de volume, âge du plus ancien lot en attente et espace disque de l'hôte. L'arrêt de l'orchestrateur ou de l'hôte, que ces contrôles ne peuvent pas signaler puisqu'ils y tournent, l'est par deux veilleurs extérieurs : un signal de vie émis à chaque passage, dont l'absence alerte, et une alerte du fournisseur sur l'instance injoignable.

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-3.md]]

###### Mesures : temps, volume, erreurs, latence
<!-- Covers: B32-EC3-05. -->
Les quatre dimensions du processus d'ingestion sont mesurées en continu et affichées sur une même page du tableau de bord (*Contrôles d'exploitation*). Valeurs relevées le 22 décembre 2026, sur le flux réel.

| Dimension | Indicateur | Mesure | Repère déclaré | Contrôle associé |
| --- | --- | --- | --- | --- |
| **Temps** | durée d'une exécution d'ingestion (7 jours) | médiane 12 s, p95 19 s | coupée à 2 minutes ; une exécution par minute | fraîcheur : 10 minutes sans réussite |
| | durée du rapport quotidien (7 jours) | médiane 14 s, p95 15 s | un rapport chaque matin | contrôle d'absence du rapport |
| **Volume** | paiements reçus (24 heures) | 3 980, soit 166 par heure ; 220 à l'heure la plus chargée | ≈ 2 730 par jour en moyenne (§1.1.3) | invariant de volume : aucun lot en écart |
| | alertes notifiées (24 heures) | 95, aucune retenue | 100 au plus sur 24 heures glissantes | alerte retenue, puis envoyée plus tard |
| **Erreurs** | exécutions d'ingestion en échec (7 jours) | 20 sur 9 875, soit 0,2 % | 10 % d'exécutions vides sur une heure | exécutions vides |
| | lignes rejetées par la validation (7 jours) | 0 sur 20 049 | 5 % des lignes lues sur une heure | taux de rejet |
| **Latence** | paiement → transaction stockée (24 heures) | médiane 33 s, p95 60 s | étape intermédiaire | âge de la file : 10 minutes |
| | paiement → transaction scorée | médiane 41 s, p95 67 s | étape intermédiaire | idem |
| | **paiement → alerte notifiée** | **médiane 44 s, p95 68 s** | **objectif : p95 sous 2 minutes** (§1.1.3), tenu | idem |

- **La latence vient surtout de la cadence, pas du calcul** : avec une exécution par minute, un paiement attend en moyenne 30 secondes la suivante. Réduire le temps de calcul n'y changerait presque rien ; il faudrait appeler le producteur plus souvent.
- **La marge de temps** : une exécution médiane occupe 12 des 60 secondes de sa période. C'est elle qui absorbe un rattrapage ou un débit plus élevé.
- **Les 20 échecs datent tous du 18 décembre**, jour de la démonstration de panne (registre de modèles arrêté volontairement) et de deux déploiements ; aucun les autres jours. Ils n'ont perdu aucune transaction : les lots concernés sont restés dans la file et ont été repris (§1.4.2). Les exécutions touchées par l'incident du 17 décembre (§1.7) n'y figurent pas : relancées, elles se sont terminées en succès.
- **Aucun rejet en 7 jours montre que le flux est propre (mais pas que la validation fonctionne).** Le refus des lignes défectueuses (champ obligatoire vide, montant ou date illisible, numéro de carte invalide, doublon...) est établi par les tests automatisés, un par type de défaut.

###### Ajouter un contrôle
<!-- Covers: B32-EC4-11. -->
Un contrôle est une fonction qui juge un fait mesuré par rapport à une limite déclarée. L'ajouter demande :

1. **un fait** : une colonne de la requête des contrôles, ou une mesure de l'hôte ;
2. **une limite** déclarée dans `governance.yml`, section `ops` ;
3. **une fonction de jugement** et son nom dans la liste des contrôles (`fraud/health.py`), et son libellé pour l'affichage.

Le reste suit sans modification, parce que tout parcourt la même liste : la tâche de contrôle, la notification au seul changement d'état, l'historique des messages, le tableau de bord et le rapport du matin. **Le pipeline d'ingestion n'est pas touché** : les contrôles lisent son journal depuis un DAG distinct.

Deux ajouts l'ont vérifié, en plus des quatre contrôles d'origine : l'âge de la file (17 décembre 2026) et l'espace disque (18 décembre). Le second, ajouté au lendemain d'un incident, n'a modifié aucune ligne de `dag_ingest`. *Limite* : changer un seuil est une simple configuration ; ajouter un contrôle demande encore d'écrire sa fonction.

<div style="page-break-after: always;"></div>

### 1.4.4. Ingestion de verdicts
<!-- Covers: B32-EI2-01, B32-EI5-01. -->

###### Diagramme
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-3-4.md]]

<div style="page-break-after: always;"></div>

## 1.5. Reporting quotidien
<!-- Covers: B32-EE3-02, B32-EI1-02. -->
*Objet :* produire périodiquement, le matin, un rapport des transactions et des fraudes prédites de la veille.

###### Diagramme 
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-4.md]]

<div style="page-break-after: always;"></div>

## 1.6. Purge des données brutes et des journaux
<!-- Covers: B32-EC4-07. -->

*Objet :* appliquer la politique de rétention de la politique de gouvernance : supprimer les évènements plus âgés que la durée de conservation dans *Raw Events* et dans *Quarantine* .

###### Diagramme 
![[diagrams/fraud-2-project--d1-data-infrastructure--diagram-5.md|700]]

<div style="page-break-after: always;"></div>

## 1.7. Montée en charge, haute disponibilité et reprise
<!-- Covers: B32-EC1-04, B32-EC1-06, B32-EC5-04. -->
*Objet :* énoncer la disponibilité attendue de la configuration réalisée, recenser ses défaillances et la reprise de chacune, et dire comment l'infrastructure monterait en charge ou en disponibilité si le besoin l'exigeait : ce qui est déjà prêt, ce qui manquerait.

###### Disponibilité attendue (B32-EC1-04)
- **Configuration réalisée** : un seul nœud d'orchestration (Airflow, registre de modèles, tableau de bord), une base PostgreSQL gérée mono-nœud. Pas de haute disponibilité : une panne de l'orchestrateur suspend l'ingestion, l'analyse et les alertes jusqu'à son redémarrage.
- **Tolérance** : une interruption plus courte que la fenêtre de reprise du producteur (au moins 24 heures, §1.1.6) ne perd aucune transaction ; elle retarde seulement les scores et les alertes. Au-delà, la plage perdue est nommée et signalée (B32-EI4-01).
- **Détection** : une ingestion arrêtée est signalée au responsable du pipeline 10 à 15 minutes après la dernière exécution réussie (§1.4.3) ; l'arrêt du nœud d'orchestration lui-même, par deux veilleurs extérieurs : le signal de vie qui cesse (environ 15 minutes) et l'alerte du fournisseur sur l'instance injoignable (5 à 10 minutes).
- **Maintenance** : un arrêt volontaire (mise à jour, changement d'hôte) suit la même règle que la panne : arrêter, puis redémarrer, éventuellement ailleurs, dans la fenêtre de reprise.

###### Le point de reprise rend l'orchestrateur sans état
L'instant de reprise (`since`) n'est pas gardé par l'orchestrateur : il est relu à chaque exécution dans *Raw Events*, par source (§1.4.1), et l'écriture y est dédoublonnée sur `trans_num`. Une panne, une pause, un redémarrage ou un **changement d'hôte en cours de flux** relèvent donc du même mécanisme : on arrête, on relance, et le premier appel rattrape l'intervalle sans perte ni doublon. Une seule règle : jamais deux orchestrateurs actifs sur la même base.

###### Défaillances, détection et reprise (B32-EC1-06)

| Défaillance | Détection | Données perdues | Reprise |
| --- | --- | --- | --- |
| Producteur injoignable ou en erreur | appel en échec, exécution en échec ; alerte de fraîcheur après 10 minutes | aucune, dans la fenêtre de reprise | automatique au premier appel réussi |
| Interruption plus longue que la fenêtre (422) | message au responsable du pipeline : « transactions perdues entre X et Y » | la plage nommée | la lecture reprend au bord de la fenêtre ; la perte est rapportée |
| Fin du rejeu du producteur (410) | message au responsable du pipeline, sur transition | aucune | relancer le producteur |
| Orchestrateur arrêté (hôte éteint, scheduler arrêté) | aucune détection interne : le signal de vie cesse (sonde extérieure) ; hôte éteint : alerte du fournisseur | aucune, dans la fenêtre de reprise | redémarrage ; le premier appel rattrape |
| Rapport du matin rattrapé avant la fin du rattrapage du flux | le rapport attend qu'une transaction postérieure à la fin de sa journée soit stockée (nouvel essai toutes les 5 minutes, 6 heures au plus) | aucune | automatique ; au-delà de 6 heures, le rapport manque et le contrôle d'absence le signale |
| Base injoignable | toutes les exécutions en échec ; contrôles en échec, sans message | aucune, dans la fenêtre de reprise | automatique |
| Registre de modèles injoignable | tâche de scoring en échec en moins d'une minute ; âge de la file au-delà de 10 minutes | aucune : transactions stockées et typées, non scorées | automatique : la première exécution après son retour score tous les lots en attente |
| Lot qui échoue à chaque exécution | tâche en échec à chaque exécution ; âge de la file au-delà de 10 minutes | aucune dans *Raw Events* ; les lots suivants attendent | l'opérateur écarte le lot, avec un motif ; la file repart ; ses lignes, non exploitées, sont signalées par l'invariant de volume |
| Disque de l'hôte qui se remplit | contrôle d'espace disque au-delà de 85 %, des jours avant la saturation | aucune ; disque plein : le registre ne sert plus le modèle et le scoring s'arrête | nettoyage des images, ou agrandissement du disque par *Terraform*, sans arrêt de l'instance |
| Échec de validation ou de typage d'un lot | tâche en échec, exécution en échec | aucune dans *Raw Events* | les lots reçus et non traités sont repris dans l'ordre à l'exécution suivante |
| Canal d'alerte injoignable | tâche d'exploitation en échec ; alertes levées mais non notifiées | aucune | renvoi automatique au passage suivant (au moins une fois) |
| Statistiques du planificateur périmées par la croissance du flux | durée des requêtes de contrôle (acceptation de B3-S3 : 5 minutes au lieu de 5 secondes) | aucune | recalcul automatique toutes les 5 000 lignes modifiées sur les tables alimentées par le flux, au lieu de 10 % de la table |
| Perte de l'hôte d'orchestration | alerte du fournisseur (instance injoignable) ; signal de vie absent | journaux d'exécution d'Airflow ; aucune donnée métier | recréation de l'hôte, puis redémarrage |

###### Retour d'expérience : le disque système plein (17 décembre 2026)
Le jour de la bascule vers l'instance, les exécutions d'ingestion ont échoué pendant une heure et demie, chacune coupée par sa limite de deux minutes pendant le scoring.

- **Cause** : le disque système de l'instance, laissé à sa taille par défaut (7,9 Go utiles, dont 4,7 Go d'images), s'était rempli. Le registre de modèles, qui écrit sur son disque le modèle avant de le servir, répondait par une erreur à chaque demande ; le client réessayait en silence jusqu'à la limite de l'exécution.
- **Ce qui l'a rempli** : le modèle téléchargé à chaque exécution, une fois par minute, dont chaque copie temporaire restait dans le conteneur de l'ordonnanceur (≈ 400 Mo par nuit).
- **Effet** : six lots reçus et typés, mais ni scorés ni alertés. Aucune transaction perdue ni dupliquée : les lots ont été repris dans l'ordre une fois la place rendue.
- **Correction immédiate** : le disque système porté à 30 Go par *Terraform*, sans arrêt de l'instance (agrandissement en ligne de la partition et du système de fichiers).
- **Corrections durables** :
  - *Raw Events* en file : un registre injoignable n'arrête plus le typage, et le scoring rattrape seul à son retour (§1.4.2) ;
  - le modèle téléchargé une fois par version et gardé sur le volume ; un délai court sur les appels au registre, pour une tâche en échec en moins d'une minute ;
  - deux contrôles de plus : l'âge du plus ancien lot en attente, et l'espace disque, au-delà de 85 % (§1.4.3).
- **Ce que la mesure a corrigé** : le téléchargement n'expliquait qu'une part de la durée du scoring ; la moitié venait de l'ouverture du stockage d'objets (6,2 s, l'attente d'un service de métadonnées absent chez ce fournisseur ; 0,3 s une fois désactivé). Le scoring est passé de 12 à 6 secondes.

###### Cas de la perte de l'instance distante :
L'état du système est conservé hors de l'instance ; elle n'est qu'un hôte d'exécution, et peut être recréée sans perte.

| Élément | Stockage | Perdu avec l'instance ? |
| --- | --- | --- |
| Transactions, scores, alertes, verdicts, journal des exécutions (`fd_pipeline_runs`), point de reprise | base PostgreSQL gérée, sauvegardée par le fournisseur | non |
| Registre des modèles | base gérée (`mlflow`) ; artefacts dans le stockage d'objets, versionné | non |
| Jeux d'entraînement et rapports | stockage d'objets ; sur l'instance, un simple cache | non : rapatriés au besoin (`storage pull`) |
| Code et dépendances | images du registre de conteneurs, étiquetées par commit | non |
| Définition de l'hôte | *Terraform* : instance, adresse, pare-feu, volume, premier démarrage | non |
| Métadonnées d'*Airflow* (historique des exécutions, journaux des tâches), certificat HTTPS | volume de l'instance, détaché d'elle et protégé contre la destruction ; instantanés | non si le volume survit ; sinon l'historique d'*Airflow* seul, reconstructible : le journal qui fait foi est dans la base |
| Secrets (`.env`, comptes du tableau de bord) | poste de l'opérateur, copiés par SSH | non, tant que le poste les garde |

**Recréer l'hôte** : `terraform apply` (nouvelle instance, même adresse, même volume, que le premier démarrage ne reformate pas), `fd-manager deploy`, la connexion au registre et le compte du tableau de bord (ils étaient sur le disque de l'instance), puis `up -Target scw` et la reprise du flux. Le premier appel rattrape la coupure, sans perte tant qu'elle reste dans la fenêtre du producteur. **RTO visé : une heure** (mesure en L4) ; **RPO nul** pour les données métier dans cette fenêtre. Une réserve : le nom du tableau de bord porte l'identifiant de l'instance et change avec elle, ce qui demande un nouveau certificat ; un domaine propre, en alias, l'en affranchirait.

###### Idempotence, condition de la haute disponibilité (B32-EC5-04)
Une haute disponibilité relance des tâches après un échec partiel, parfois sur une autre machine, et peut exécuter deux fois la même tâche en même temps. Chaque processus doit donc pouvoir être rejoué sans doublon. Le tableau ci-dessous en fait la synthèse ; l'annexe D la détaille tâche par tâche, avec les cas qui ne sont pas idempotents et leurs preuves.

| Situation | Garantie | Mécanisme |
| --- | --- | --- |
| Tâche relancée après un échec partiel | même état final | `ON CONFLICT` sur toutes les écritures ; lot brut identifié par l'exécution et vérifié avant écriture ; chargement historique refusé s'il a déjà eu lieu ; jeu d'entraînement réutilisé si sa recette est inchangée ; rapport du jour remplacé |
| Deux exécutions simultanées de la même tâche | pas de doublon | les contraintes d'unicité de la base, et non les vérifications préalables, tranchent : l'une des deux écritures attend l'issue de l'autre, puis échoue ou n'ajoute rien (montré sur la base réelle par `check_concurrency`, sans rien valider) ; chaque DAG est limité à une exécution à la fois (`max_active_runs=1`), ce qui écarte les rares cas qui le supposent (enregistrement d'un modèle, purge) |
| Rejeu d'un lot ancien | même état final, dans l'ordre | les lots en attente sont traités du plus ancien au plus récent : les variables d'historique d'un porteur restent calculées dans l'ordre de ses transactions |
| Effet extérieur (notification) | au moins une fois | l'envoi précède l'enregistrement ; `txn_id` permet au destinataire d'écarter un doublon ; « exactement une fois » est impossible avec un canal extérieur |
| Lecture de la source | sans effet | `GET` sans état chez le producteur |

###### Montée en charge, couche par couche

| Couche | Configuration réalisée | En cas de besoin | Déjà prêt |
| --- | --- | --- | --- |
| Sources | une source, un récupérateur | un récupérateur par source, dimensionné pour elle, avec son propre point de reprise | oui : *Raw Events* porte la source, le point de reprise est lu par source |
| *Raw Events* | zone brute | file d'attente entre récupération et traitement : en surcharge, la récupération suit le producteur, le traitement prend du retard puis rattrape ; la surcharge coûte du délai, pas de transaction | oui, avec le traitement des lots en attente |
| Traitement (validation, typage, variables, scoring) | un traitement, ordre global | plusieurs traitements, chacun sur une partition de porteurs, l'ordre étant respecté dans la partition | non : le calcul des variables impose aujourd'hui l'ordre global |
| Orchestration | un scheduler, exécution des tâches dans le scheduler | plusieurs workers (exécuteur Celery ou Kubernetes), plusieurs schedulers coordonnés par la base | à condition que les métadonnées d'Airflow soient sur une base partagée |
| Registre de modèles | un serveur | plusieurs serveurs derrière un répartiteur | oui : son état est dans la base et le stockage d'objets |
| Tableau de bord | sur le nœud d'orchestration, derrière le proxy ; lit les rapports sur le volume de l'hôte, où *Airflow* les écrit, sans aucune clé du stockage d'objets | hors du nœud (conteneur sans serveur) : lit les rapports dans le stockage d'objets, avec une clé en lecture seule limitée aux rapports | presque : le tableau de bord va déjà chercher dans le stockage d'objets un rapport absent ; il reste à lui donner la clé, la racine distante et la bibliothèque d'accès (`pyarrow`) |
| Base | PostgreSQL géré, un nœud | instance plus grande, haute disponibilité, réplique en lecture pour le tableau de bord | oui, côté fournisseur |
| Notifications | envoi au moins une fois | file d'envoi dédiée | oui dans le principe : les alertes levées et non notifiées forment déjà cette file |
| Surveillance | contrôles exécutés par l'orchestrateur ; signal de vie vers une sonde extérieure ; alerte du fournisseur sur l'instance | supervision des services eux-mêmes (sondes HTTP, métriques des conteneurs) | oui pour l'hôte et l'orchestrateur |

###### Architecture cible : haute disponibilité
La configuration réalisée assume un point de panne unique (l'instance, une base mono-nœud, une zone) : à ≈ 2 730 transactions par jour, une coupure d'une heure ne perd rien et retarde seulement scores et alertes. Le jour où l'exigence change, le chemin est tracé, sans réécrire la logique métier :

- **sortir les services de l'instance** : le tableau de bord d'abord, en conteneur sans serveur lisant les rapports dans le stockage d'objets (ligne « Tableau de bord » ci-dessus), puis le serveur *MLflow* ;
- **plusieurs ordonnanceurs *Airflow*** sur une base de métadonnées partagée et gérée, sur des instances de zones différentes ; les tâches sur des workers ;
- **base gérée en haute disponibilité** (nœud de secours, bascule automatique), et une réplique en lecture pour le tableau de bord ;
- **surveillance extérieure à l'hôte** : en place pour l'hôte et l'orchestrateur (alerte du fournisseur sur l'instance injoignable, signal de vie de `dag_watch`, qui ne peut pas signaler la panne de la machine qui l'exécute) ; à étendre aux services eux-mêmes ;
- **secrets dans un coffre** (le gestionnaire de secrets du fournisseur) plutôt que dans un fichier `.env` : aujourd'hui, ils sont en clair sur le disque du poste de l'opérateur et de l'instance (lisibles par `root` seul), copiés par SSH, sans journal d'accès, et chaque rotation se fait à la main dans les deux fichiers ; un coffre les délivre au démarrage des services, trace qui les lit et rend la rotation centrale ;
- **instantanés du volume automatisés** : réguliers (hebdomadaires, par exemple), avec une rotation qui garde les plus récents, déclenchés hors de l'instance par une identité limitée à cet usage ; ils ne protègent que le reconstructible (métadonnées d'*Airflow*, certificat) et raccourcissent la reconstruction de l'hôte ; aujourd'hui, ils sont déclenchés à la main par l'opérateur ;
- **gamme d'instances avec engagement de service** (la gamme DEV1 n'en a pas), et l'état *Terraform* dans un stockage partagé.

Ce chemin ne tient que parce que chaque processus est rejouable sans doublon (tableau d'idempotence ci-dessus) : c'est la condition, déjà remplie, de toute exécution répétée ou concurrente.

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
