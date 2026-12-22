---
version: v21
locale: fr
block: B32
lot: B32-L0
tags:
  - _RNCP38777
  - _2026
  - aia
  - aia/bc03-2
  - fraud-2-project
  - fraud-2-project/step-0
  - fraud-2-project/requirements
---

*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===

# 0. Introduction

> *Nicolas Pichon --- AIA RNCP 38777 / BC03-2 / D0 : Requirements / v21 --- 2027/01/26.*
---

## 0.1. Contexte

Ce document présente l'exercice de réalisation d'un pipeline de données pour l'apprentissage machine dans le contexte de détection automatique de fraude bancaire spécifié dans \[R2\].

## 0.2. Enoncé

Reprise de l'énoncé de l'exercice présenté dans \[R2\].

### 0.2.1. Contexte
Dans le cadre de la détection des transactions bancaires frauduleuses par des algorithmes prédictifs basés sur l'apprentissage automatique, il s'agit de prédire les paiements frauduleux en temps réel et d'y réagir de manière appropriée.

### 0.2.2. Objectifs de l'exercice
###### B32-G1. Détection de fraude et notification
Le métier doit être notifié dès qu'une fraude est détectée (une simple notification suffit).
###### B32-G2. Vérification quotidienne des paiements et des fraudes
Le métier doit pouvoir vérifier chaque matin tous les paiements et toutes les fraudes survenus la veille

### 0.2.6. Sources de données
Sources de données utilisables (mais non obligatoires) :

- Un jeu de données de paiements frauduleux pour l'entrainement du modèle : 
	- [https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv](https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv) \[R3\].
- Un simulateur de production de transactions en temps réel :
	- [https://huggingface.co/spaces/sdacelo/real-time-fraud-detection](https://huggingface.co/spaces/sdacelo/real-time-fraud-detection) \[R4\].

Cette API permet de récupèrer des transactions de paiement en temps réel (5 appels / minute au plus). ~~Utilisez-la pour produire des prédictions en temps réel.~~

### 0.2.7. Livrables

#### 0.2.7.1. Synopsis

| #      | Livrable (fr)                            | Deliverable (en)            |
| ------ | ---------------------------------------- | --------------------------- | 
| B32-D1 | Diagramme de l'infrastructure de données | Data Infrastructure Diagram |
| B32-D2 | Code source                              | Source Code |
| B32-D3 | Capture vidéo                            | Video Capture |

#### 0.2.7.2. Descriptions détaillées

**B32-D1 :** Le schéma de l'infrastructure construite et sa justification (on peut s'inspirer du diagramme en annexe A).

**B32-D2 :** Le code source de tous les éléments nécessaires à la construction de votre infrastructure

**B32-D3 :**.Une capture vidéo de votre infrastructure en fonctionnement sur un exemple. 

---

<div style="page-break-after: always;"></div>

## 0.3. Compréhension
Cette section identifie et formule explicitement les exigences induites par les fiches de référence \[R1\] et \[R2\]. 

### 0.3.1. Identification des acteurs
Les cas d'usage B32-G1 et B32-G2 permettent d'identifier les principaux acteurs qui participent à l'infrastructure à réaliser.

| Acteur                   | Rôle                                    | Activités                                         |
| ------------------------ | --------------------------------------- | ------------------------------------------------- |
| *Analyste de fraude*     | Destinataire des alertes de fraude (B32-G1) | Être prévenu assez tôt pour agir sur un cas isolé |
| *Responsable métier*     | Destinataire des rapports (B32-G2)          | Consulter la vue consolidée de la veille          |
| *Système de paiement*    | Source des transactions                 | S/O                                               |
| *Exploitant du pipeline* | Garant du service                       | S'assurer que la chaîne fonctionne                |

### 0.3.2. Identification des exigences 
Les exigences suivantes sont extraites ou déduites de la fiche de projet \[R2\].
#### 0.3.2.1. Exigences explicites

| #          | Exigence                                                                                                                         | Source    | Objectif       | Type |
| ---------- | -------------------------------------------------------------------------------------------------------------------------------- | --------- | -------------- | ---- |
|            | **B32-C1 : Concevoir**                                                                                                           |           |                |      |
| B32-EE1-01 | Prédire les paiements frauduleux en *temps réel* (1)                                                                             | §1        | B32-G1         | F    |
| B32-EE1-02 | Présenter un schéma de l'infrastructure réalisée et la justifier                                                                 | §4        | B32-D1         | L    |
| B32-EE1-03 | Architecture minimale acceptable : un élément qui collecte et qui stocke, un élément<br/>qui consomme, un processus *ETL/ELT*        | §5.2      | ---            | CA/A |
|            | **B32-C2 : Réaliser**                                                                                                            |           |                |      |
| B32-EE2-01 | Présenter le code source de tous les éléments nécessaires à la construction de<br/>l'infrastructure                                  | §4        | B32-D2         | L    |
| B32-EE2-02 | Le *preprocessing* doit être réutilisable (4)                                                                                    | §5.1      | B32-G1         | CA/A |
| B32-EE2-03 | Réalisation minimale acceptable : entraîner un algorithme, le mettre en<br/>production, stocker les données temps réel dans une base | §5.2      | B32-G1/<br/>B32-G2 | CA/A |
|            | **B32-C3 : Automatiser**                                                                                                         |           |                |      |
| B32-EE3-01 | Notifier le métier dès qu'une fraude est détectée (2)                                                                            | §2/B32-G1 | B32-G1         | F    |
| B32-EE3-02 | Rapporter au métier, chaque matin, l'ensemble des transactions et des fraudes de<br/>la veille (3)                                   | §2/B32-G2 | B32-G2         | F    |
|            | **Autres livrables**                                                                                                             |           |                |      |
| B32-EE0-01 | Présenter une capture vidéo de l'infrastructure en fonctionnement<br/>sur un exemple                                                 | §4        | B32-D3         | L    |
> _Légendes : F : fonctionnelle, L : livrable, CA : critère d'acceptation, A : architecturale._

###### Remarques

- (1) B32-EE1-01 : dans le contexte, et au vu des capacités de l'API de démonstration \[R4\] (5 appels / minute au plus), il s'agit de "quasi temps réel", c'est-à-dire d'une cadence de consommation comprise entre quelques secondes et quelques minutes.
- (2) B32-EE3-01 : un canal de notification "simple" est acceptable. Une sortie standard ou une entrée de journal ne sont pas des canaux de notification, à proprement parler. A priori, les canaux de notifications les plus simples sont : e-mail (SMPT) ou Webhook.
- (3) B32-EE3-02 : implique une production *automatique* des rapports. Implique, par ricochet, que les transactions perdues à la suite d'une requête échouée ne seront jamais rapportées. En contre-partie, on rapporte les évènements d'échec. (\*) On ne peut pas vérifier la justesse des réponses émises par l'API (hors du périmètre de l'exercice). On ne peut que comparer les réponses émises la veille (et conservées dans cet objectif) avec le contenu du rapport matinal.
- (4) B32-EE2-02 : dans le contexte, le "preprocessing" concerne la transformation des données d'entrée du *service* de scoring (i.e. les données transmises par la requête de transaction) en *features* attendus par le modèle. En effet, le calcul des features doit être réalisés au moins deux fois : d'une part, sur les données historiques, pour l'entrainement du modèle prédictif, d'autre part, sur les données temps-réelles, pour la détection de fraude à la volée.
- (5) B32-EE2-02, B32-EE2-03, B32-EE1-03 sont des *critères d'acceptation*, et, en ce sens, ce sont encore des exigences, mais de type non fonctionnelles.

#### 0.3.2.2. Exigences implicites

| #          | Exigence                                                                                                                                          | Source                | Objectif      | Type |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------- | ------------- | ---- |
|            | **B32-C1 : Concevoir**                                                                                                                            |                       |               |      |
| B32-EI1-01 | Prendre en compte au moins deux cadences de traitement distinctes                                                                                 | B32-G1 (4)            | B32-G1/<br/>B32-G2 | A    |
| B32-EI1-02 | Définir le domaine horaire d'une *journée*                                                                                                        | B32-G2 (5)            | B32-G2        | F    |
| B32-EI1-03 | La cadence d'interrogation temp-réelle doit se situer entre 1 et 5 appels<br/>par minute (7)                                                              | B32-EE1-01/<br/>R4         | B32-G1        | A    |
| B32-EI1-04 | Paramétriser les durées supérieures au temps de la démonstration :<br/>délai de verdict, durée de conservation, période de réentraînement         | B32-EI4-02            | B32-D3        | A    |
| B32-EI1-05 | Séparer les processus de collecte et de consommation des données                                                                                  | B32-EE1-03            | B32-G1/<br/>B32-G2 | A    |
|            | **B32-C2 : Réaliser**                                                                                                                             |                       |               |      |
| B32-EI2-01 | B32-G1 et B32-G2 impliquent une source de vérité-terrain<br/>pour les décisions de fraude (1)                                                     | B32-G1/<br/>B32-G2 (2)     | B32-G1/<br/>B32-G2 | A    |
| B32-EI2-02 | *Persister* les prédictions du modèle                                                                                                             | B32-EE2-03 (3)        | B32-G2        | A    |
| B32-EI2-03 | Disposer d'un jeu de données de transactions étiquetée contenant<br/>un historique conséquent d'évènements pour l'entrainement<br/>du modèle prédictif      | B32-EE2-03/<br/>B32-EI2-05 | B32-G1        | A    |
| B32-EI2-04 | Disposer d’une antériorité de transactions suffisante pour que les<br/>features d’antériorité soient calculables dès la première transaction<br/>temps réel | B32-G1/<br/>B32-EE2-02     | B32-G1        | A    |
| B32-EI2-05 | Le modèle prédictif doit être un artefact persistant et retrouvable                                                                                 | B32-EE2-03            | B32-G1        | A    |
| B32-EI2-06 | L'infrastructure doit être reconstructible par un tiers (9)                                                                                         | B32-EE2-01            | ---           | A    |
|            | **B32-C4 : Surveiller**                                                                                                                             |                       |               |      |
| B32-EI4-01 | Rapporter les transactions perdues entre l'ingestion et le rapport<br/>quotidien                                                                        | B32-G2 (6)            | B32-G2        | F    |
| B32-EI4-02 | L'infrastructure en fonctionnement doit être observable (8)                                                                                         | B32-EE0-01            | B32-D3        | F    |
|            | **B32-C5 : Contrôler et corriger**                                                                                                                  |                       |               |      |
| B32-EI5-01 | Le verdict de fraude dans la source de vérité-terrain doit être daté de<br/>sa date de connaissance, postérieure à celle de la transaction (10)     | B32-G2/<br/>B32-EI2-01     | B32-G2        | F    |
> _Légendes : F : fonctionnelle, A : architecturale._

###### Remarques
- (1) B32-EI2-01 : bien que la fiche de projet ne définisse pas de source de *vérité-terrain* pour les paiements fournis par l'API de démonstration \[R4\], il s'avère que les transactions transmises par l'API sont étiquetées frauduleuse/légitime. On prendre donc comme hypothèse qu'une source de *vérité-terrain* est disponible (quitte à construire un harnais hors système qui consomme effectivement les données retournées par l'API \[R4\] mais qui détache les verdicts de fraude des transactions, et qui les postdate pour simuler le décalage calendaire du verdict,  avant d'injecter séparément dans le système les transactions non étiquetées et les verdicts de fraude associés).
- (2) B32-EI2-01/Source : B32-G2 : « the payments and frauds that *happened*  ; B32-G1 : entrainement du modèle prédictif
- (3) B32-EI2-02/Source : extension de l'exigence de persistence B32-EE2-03 aux scores et aux décisions.
- (4) B32-EI1-01/Source : B32-G1 implique un processus *continu* de consommation des transactions, tandis que B32-G2 relève d'un processus  d'agrégation *périodique*.
- (5) B32-EI1-02/Source : B32-G2 : _« during the previous day »_ implique un découpage horaire et une décision de fuseau.
- (6) B32-EI4-01/Source : B32-G2 implique la collecte de _toutes_ les transactions entrées la veille.
- (7) B32-EI1-03 : Voir remarque (1). C'est la limite de l'API de démonstration \[R4\] et la contrainte de "quasi temps réel" qui définit l'intervalle de cadence ciblé.
- (8) B32-EI4-02 : implique de tracer les processus à démontrer de manière visible : reception des notifications, affichage des rapports, journalisation des exécutions.
- (9) B32-EI2-06 : implique de documenter les configurations, les dépendances et les ordonnancements, dans un document d'installation, complémentaire du schéma d'infrastructure livré en B32-D1.
- (10) B32-EI5-01 : le délai entre une transaction et la connaissance de son verdict est fixé à **24 heures** (décidé le 4 décembre 2026 ; paramètre `verdicts.delay_days`, conformément à B32-EI1-04). Justification :
	- *Ce que le délai représente* : le temps de confirmer ou d'infirmer une alerte. L'alerte part en quasi temps réel (B32-G1) ; l'analyste la traite dans la journée, en joignant le porteur en cas de doute ; au plus tard, le métier revoit chaque matin les paiements de la veille (B32-G2). Vingt-quatre heures couvrent ce cycle.
	- *Ce qu'il exclut* : les contestations tardives, par exemple celles d'un porteur qui découvre une opération sur son relevé plusieurs semaines après. Elles sont hors périmètre : une transaction non contestée dans les 24 heures est comptée légitime.
	- *Conséquence assumée* : le rappel mesuré est optimiste. Une fraude révélée après 24 heures n'est jamais comptée comme manquée.
	- *Effet sur l'entraînement* : le délai fixe la largeur de la *bande aveugle*, les transactions des dernières 24 heures avant une date de coupure, dont le verdict n'est pas encore connu et qui ne servent donc ni à l'entraînement ni à l'évaluation. Sur l'historique, cela représente 2 467 transactions et 23 fraudes. Avec 30 jours, un mois entier serait perdu à chaque réentraînement (83 525 transactions et 490 fraudes).
	- *Un seul délai partout* : les verdicts historiques sont postdatés de 24 heures au chargement, comme ceux du flux. Un mode de démonstration (5 minutes) existe pour la captation vidéo (B32-D3), sans changer cette règle.


### 0.3.3. Identification des exigences complémentaires

Les exigences précédentes ne couvrent pas complètement les exigences de compétence spécifiées dans \[R1\] (cf. annexe ci-dessous). Les exigences ci-dessous complètent les exigences issues de \[R2\] pour couvrir complètement les compétences B32-C1 à B32-C5, en les prologeant éventuellement pour couvrir l'exploitation du pipeline.

| #           | Exigence                                                                                                                                                                             | Source                                      | Type |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------- | ---- |
|             | **B32-C1 : Concevoir**                                                                                                                                                               |                                             |      |
| B32-EC1-01  | Définir la typologie de chaque source et de chaque magasin : format, schéma,<br/>encodage, cardinalité, encodage temporel                                                            | B32-C1                                      | D/A  |
| B32-EC1-02  | Chiffrer le débit de transactions attendu et fixer un objectif de latence entre<br/>l’arrivée d’une transaction et sa notification                                                   | B32-C1/<br/>B32-EE1-02                      | D/A  |
| B32-EC1-03  | Chiffrer la volumétrie de stockage par magasin en régime établi<br/>(débit × durée de conservation), distinctement du débit                                                          | B32-C1                                      | D/A  |
| B32-EC1-04  | Énoncer les contraintes et normes opérationnelles retenues comme hypothèses :<br/>disponibilité attendue, fenêtre de maintenance, conformité applicable                              | B32-C1                                      | D    |
| B32-EC1-05  | Sauvegarder les magasins à une fréquence déclarée, tester leur restauration,<br/>et déclarer les objectifs de perte et de reprise (RPO, RTO)                                         | B32-EC1-04                                  | F/D  |
| B32-EC1-06  | Documenter les cas de défaillance du système et, pour chacun, sa détection,<br/>les données perdues et la reprise proposée                                                           | B32-EC1-04                                  | D    |
| B32-EC1-07  | Démontrer la tenue du pipeline à un débit multiple du débit nominal,<br/>par un essai de charge mesuré                                                                               | B32-EC1-03/<br/>B32-EI1-03                  | DM   |
|             | **B32-C2 : Réaliser**                                                                                                                                                                |                                             |      |
| B32-EC2-01  | Mettre en œuvre au moins deux magasins de natures ou de technologies<br/>distinctes, et au moins un flux de transformation de l'un vers l'autre                                      | B32-C2                                      | A    |
| B32-EC2-02  | Implémenter les transformations du pipeline en code versionné                                                                                                                        | B32-C2                                      | A    |
| B32-EC2-03  | Tenir une matrice de traçabilité des exigences → emplacement du code                                                                                                                 | B32-C2                      | D    |
| B32-EC2-04  | Fournir un guide d'exploitation et de dépannage : démarrer, vérifier, arrêter,<br/>diagnostiquer les pannes probables                                                                | B32-EI2-06                                  | D    |
| B32-EC2-05  | Appliquer un vérificateur de style et des conventions de code, contrôlés<br/>automatiquement                                                                                         | B32-EC2-02/<br/>B32-EE2-02                       | A    |
| B32-EC2-06  | Documenter chaque module et chaque fonction publique par un commentaire<br/>d'en-tête : son rôle en une phrase, puis la raison des choix non évidents ;<br/>commenter les sections complexes | B32-EC2-05                                  | D    |
| B32-EC2-07  | Nommer modules, fonctions et variables de façon explicite, selon les conventions<br/>du langage (PEP 8 pour Python)                                                                  | B32-EC2-05                                  | A    |
| B32-EC2-08  | Organiser le code en modules à responsabilité unique : orchestration séparée<br/>du code métier, requêtes SQL en fichiers, aucune logique métier dans les DAG                        | B32-EC2-02/<br/>B32-EE2-02                       | A    |
|             | **B32-C3 : Automatiser**                                                                                                                                                             |                                             |      |
| B32-EC3-01  | Déclencher chaque flux par un ordonnanceur, sans intervention manuelle,<br/>et déclarer la cadence de chacun                                                                         | B32-C3/<br/>B32-EI1-01                           | A    |
| B32-EC3-02  | Exprimer explicitement les dépendances entre tâches et entre flux : ordre<br/>d'exécution et conditions de démarrage                                                                 | B32-C3                                      | D    |
| B32-EC3-03  | Déclarer et implémenter une politique de reprise en fonction de la nature de<br/>chaque tâche : nombre d'essais, délai, comportement terminal en cas d'échec<br/>définitif           | B32-C3/<br/>B32-EE3-02                           | F    |
| B32-EC3-04  | Mesurer la durée de chaque exécution, et justifier au moins une décision<br/>d'optimisation par cette mesure                                                                         | B32-C3                                      | A/D  |
| B32-EC3-05  | Mesurer et afficher, pour chaque flux, la durée médiane et p95 des exécutions,<br/>le débit, et la latence de bout en bout entre l'arrivée d'une transaction<br/>et sa notification  | B32-EC1-02/<br/>B32-EC3-04                       | F    |
| B32-EC3-06  | Reprendre automatiquement une ingestion interrompue à l'endroit de l'arrêt,<br/>sans perte ni doublon                                                                                | B32-EC3-03/<br/>B32-EC5-04/<br/>B32-EC5-05/<br/>B32-EI4-01 | F    |
|             | **B32-C4 : Surveiller**                                                                                                                                                              |                                             |      |
| B32-EC4-01  | Journaliser chaque exécution dans un magasin interrogeable : début, fin,<br/>état, volumes lus / valides / rejetés, durée                                                            | B32-C4                                      | F    |
| B32-EC4-02  | Alerter en cas d'échec ou d'anomalie du pipeline, sur un canal distinct de<br/>la notification de fraude                                                                             | B32-C4/<br/>B32-EE3-01                           | F    |
| B32-EC4-03  | Détecter les absences : exécution manquante, exécution à zéro ligne,<br/>fraîcheur dépassée                                                                                          | B32-C4                                      | F    |
| B32-EC4-04  | Surveiller la qualité dans le temps long : taux de rejet, fraîcheur,<br/>complétude                                                                                                  | B32-C4                                      | F    |
| B32-EC4-05  | Formaliser une politique de gouvernance écrite : données personnelles<br/>identifiées, pseudonymisation ou minimisation, rôles et droits, durées de<br/>conservation                 | B32-C4                                      | D    |
| B32-EC4-09  | Répondre à une demande d'exercice des droits d'une personne concernée :<br/>accès, rectification et effacement des données d'un porteur, chaque demande<br/>étant journalisée        | B32-EC4-05                                  | F    |
| B32-EC4-10  | Définir et outiller la gestion d'une violation de données : détection, qualification,<br/>notification sous 72 h, correction                                                         | B32-EC4-05                                  | D/F  |
| B32-EC4-06  | Pseudonymiser ou minimiser les données personnelles dans les magasins<br/>exploités                                                                                                  | B32-C4/<br/>B32-EC4-05                           | F    |
| B32-EC4-07  | Appliquer les durées de conservation par un traitement effectif, et tracer<br/>les suppressions                                                                                      | B32-C4/<br/>B32-EC4-05                           | F    |
| B32-EC4-08A | Externaliser les secrets                                                                                                                                                             | B32-C4                                      | A    |
| B32-EC4-08B | Restreindre les accès aux magasins par rôle                                                                                                                                          | B32-C4/<br/>B32-EC4-05                           | F    |
| B32-EC4-11  | Permettre l'ajout d'un contrôle de surveillance par configuration,<br/>sans modifier le code du pipeline                                                                             | B32-EC4-03/<br/>B32-EC4-04                       | A    |
| B32-EC4-12  | Chiffrer les données au repos et en transit                                                                                                                                          | B32-EC4-08A/<br/>B32-EC4-08B                     | A    |
| B32-EC4-13  | Tracer les accès aux magasins : qui, quand, quel magasin                                                                                                                             | B32-EC4-01/<br/>B32-EC4-07                       | F    |
| B32-EC4-14  | Présenter les indicateurs d'exploitation du pipeline sur un tableau de bord<br/>accessible à l'exploitant et au métier                                                               | B32-EI4-02/<br/>B32-EE3-02                       | F    |
|             | **B32-C5 : Contrôler et corriger**                                                                                                                                                   |                                             |      |
| B32-EC5-01  | Valider chaque enregistrement entrant : schéma, types, valeurs nulles,<br/>doublons, valeurs aberrantes                                                                              | B32-C5                                      | F    |
| B32-EC5-02  | Valider la cohérence *entre champs* d'un même enregistrement                                                                                                                         | B32-C5                                      | F    |
| B32-EC5-03  | Définir et implémenter le sort d'un enregistrement invalide : rejet journalisé,<br/>quarantaine motivée, ou correction documentée                                                    | B32-C5                                      | F    |
| B32-EC5-04  | Garantir l'idempotence des processus d'ingestion : un rejeu ne doit pas produire<br/>de doublon                                                                                      | B32-C5/<br/>B32-EI4-01                           | F    |
| B32-EC5-05  | Permettre le rejeu d'une plage de données déjà ingérée depuis les données<br/>conservées, sans réinterroger la source                                                                | B32-C5                                      | F    |
| B32-EC5-06  | Provoquer une erreur et montrer sa détection et son traitement dans la capture<br/>vidéo                                                                                             | B32-C5/<br/>B32-EE0-01                           | L    |
|             | **Autres sources**                                                                                                                                                                   |                                             |      |
| B32-EC0-01  | Héberger le code sur *GitHub*                                                                                                                                                        | R1/<br/>B32-D2                                   | L    |
| B32-EC0-02  | Démontrer l'infrastructure dans une configuration déployée, cloud ou on-premise                                                                                                      | R1/<br/>B32-D3/<br/>B32-EE0-01                        | DM   |
| B32-EC0-03  | Structurer le dossier de sorte que les compétences B32-C1..B32-C5 <br/>soient localisables par une référence explicite                                                               | R1                                          | D    |

> _Légendes : F : fonctionnelle, L : livrable, A : architecturale, D : documentaire, DM : démonstration._

###### Remarques
- B32-EC1-04 : adapte système aux contraintes et aux normes opérationnelles de l'entreprise.
- B32-EC2-01 : réalise le transfert et la transformation des données entre différentes bases (complète B32-EE2-03 / B32-EE1-03).
- B32-EC2-02 : exclue les outils de développement graphiques ou _no-code_ pour coder le pipeline (la tolérance au _no-code_ dans \[R2, §5.1] porte l'algorithme de prédiction). 
- B32-EC2-03 : prouve l'adéquation du système aux spécifications du cahier des charges (\[R1\]+\[R2\]).
- B32-EC3-03 : le traitement des échecs est contenu dans l’exigence d’automatisation (un pipeline automatisé doit être capable de reprendre son exécution après un échec sans qu’un humain le intervienne).
- B32-EC3-04 : prouve la clause finale de B32-C3 (optimiser les performances de l'infrastructure).
- B32-EC4-03 : un pipeline arrêté est indiscernable d'une absence de fraude, et aucun contrôle portant sur les données traitées ne peut capturer cet évènement. 
- B32-EC4-04 : marque la frontière entre B32-C4 (surveiller dans la durée) et B32-C5 (contrôler et corriger).
- B32-EC4-07/B32-EC5-05 : la durée de conservation est aussi la fenêtre de rejeu (le rejeu a besoin des données brutes que la rétention supprime).
- B32-EC4-08A : pas d'identifiant ou de clé en clair dans le code versionné.
- B32-EC0-02 : précise B32-EE0-01 : \[R1\] dit « en production », ce qui exclut la démonstration depuis un carnet interactif (*notebook*) tout en acceptant l'_on-premise_. 

---

<div style="page-break-after: always;"></div>

## 0.4. Périmètre

Cette section explicite les fonctionnalités à construire, les contraintes à vérifier et la documentation à produire.
Elle précise également les limites des périmètres fonctionnel et architectural de l'infrastructure à réaliser.

### 0.4.1. Identification des fonctionnalités à construire

Fonctionnalités à construire. D'après §0.3.

| #         | Fonctionnalité                                                                                                           | C/&nbsp;R1\|R2 | C/ B32-D0     |
| --------- | ------------------------------------------------------------------------------------------------------------------------ | -------------- | ------------- |
|           | **Ingestion**                                                                                                            |                |               |
| B32-F02-1 | Interroger le simulateur \[R4\] en quasi-temps réel et récupérer les<br/>nouvelles transactions                              | B32-G1         | B32-EE1-01/<br/>B32-EI1-03 |
| B32-F02-2 | Charger l'historique des transactions \[R3\]                                                                             |                | B32-EI2-03/<br/>B32-EI2-04 |
| B32-F02-3 | Dissocier la transaction de son verdict (et anti-dater ce dernier)                                                       |                | B32-EI2-01/<br/>B32-EI5-01 |
|           | **Stockage**                                                                                                             |                |               |
| B32-F03-1 | Conserver les données brutes, sans changement (en *append-only*)                                                         | B32-C2/<br/>B32-C5  | B32-EC5-05    |
| B32-F03-2 | Stocker les transactions *typées*, leurs features et leur prédiction                                                     | B32-C2         | B32-EE2-03/<br/>B32-EI2-02 |
| B32-F03-3 | Répartir les données sur plusieurs bases ou emplacements distincts                                                       | B32-C2         | B32-EC2-01    |
|           | **Transformation**                                                                                                       |                |               |
| B32-F04-1 | Calculer les features à l'ingestion et les persister sur la transaction,<br/>de sorte que l'entraînement et le scoring lisent les mêmes sources | | B32-EE2-02/<br/>B32-EI2-04 |
| B32-F04-2 | Garantir que le calcul des features par ligne et leur rétro-calcul par<br/>lot produisent les mêmes valeurs                  | B32-C5         | B32-EE2-02    |
|           | **Modèle**                                                                                                               |                |               |
| B32-F05-1 | Entraîner un modèle de scoring sur des verdicts connus à la<br/>date de *coupure*                                            |                | B32-EI5-01/<br/>B32-EI2-03 |
| B32-F05-2 | Enregistrer le modèle, sa version et ses métriques, et le mettre<br/>à disposition du pipeline                               |                | B32-EE2-03/<br/>B32-EI2-05 |
|           | **B32-G1**                                                                                                               |                |               |
| B32-F06-1 | Scorer chaque nouvelle transaction et appliquer le seuil de décision<br/>une seule fois                                      | B32-G1         | B32-EE1-01    |
| B32-F06-2 | Notifier l'analyste de fraude sur les transactions prédites frauduleuses                                                 | B32-G1         | B32-EE3-01    |
|           | **B32-G2**                                                                                                               |                |               |
| B32-F07-1 | Produire chaque matin le bilan des paiements et des fraudes de la veille,<br/>sur fenêtre calendaire                         | B32-G2         | B32-EE3-02/<br/>B32-EI1-02 |
| B32-F07-2 | Confronter les scores aux verdicts échus pour mesurer le rappel et la<br/>précision réellement observés, par version de modèle | B32-C4       | B32-EI5-01/<br/>B32-EI2-02 |
| B32-F07-3 | Restituer la répartition des rejets par motif                                                                            | B32-C4/<br/>B32-C5  | B32-EC4-04/<br/>B32-EC5-03 |
| B32-F07-4 | Comparer les volumes de transactions entrées avec les volumes de<br/>transaction rapportées et rapporter l’écart             |                | B32-EI4-01    |
|           | **Automatisation**                                                                                                       |                |               |
| B32-F08-1 | Orchestrer les traitements à des cadences distinctes, sans intervention manuelle                                         | B32-C3         | B32-EI1-01/<br/>B32-EC3-01 |
| B32-F08-2 | Exprimer les dépendances entre traitements par des conditions de garde<br/>sur l'historique d'exécution                      | B32-C3         | B32-EC3-02    |
| B32-F08-3 | Appliquer une politique de reprise : essais, délai, comportement terminal                                                |                | B32-EC3-03    |
|           | **Qualité**                                                                                                              |                |               |
| B32-F09-1 | Valider les données entrantes : schéma, types, valeurs nulles, doublons,<br/>valeurs aberrantes                              | B32-C5         | B32-EC5-01    |
| B32-F09-2 | Valider la cohérence entre colonnes, et non seulement chaque colonne<br/>isolément                                       | B32-C5         | B32-EC5-02    |
| B32-F09-3 | Mettre en quarantaine les enregistrements rejetés, avec leur motif                                                       | B32-C5         | B32-EC5-03    |
| B32-F09-4 | Rejouer le traitement depuis la zone brute (par lot, sans produire de doublon)                                           | B32-C5         | B32-EC5-04/<br/>B32-EC5-05 |
|           | **Monitoring**                                                                                                           |                |               |
| B32-F10-1 | Journaliser les exécutions : volumes lus, valides, rejetés, état, durée,<br/>santé du transport                              | B32-C4         | B32-EC4-01    |
| B32-F10-2 | Détecter les absences : exécution vide, fraîcheur dépassée, exécutions manquantes                                        | B32-C4         | B32-EC4-03    |
| B32-F10-3 | Alerter l'exploitant sur un canal spécifique (distinct de celui de l'analyste de fraude)                                 | B32-C4         | B32-EC4-02    |
| B32-F10-4 | Exposer l’état courant de l’infrastructure en marche                                                                     |                | B32-EI4-02    |
|           | **Gouvernance**                                                                                                          |                |               |
| B32-F11-1 | Pseudonymiser l'identifiant porteur (sans recopier les données d'identité dans<br/>la couche exploitée) (a)                  | B32-C4         | B32-EC4-06    |
|           | **Sécurité**                                                                                                             |                |               |
| B32-F12-1 | Gérer les secrets                                                                                                        | B32-C4         | B32-EC4-08A   |
| B32-F12-2 | Gérer les accès par rôle                                                                                                 | B32-C4         | B32-EC4-08B   |
| B32-F12-3 | Purger les données brutes au-delà de la durée de conservation et tracer la purge                                         | B32-C4         | B32-EC4-07    |
|           | **Démontrabilité**                                                                                                       |                |               |
| B32-F13-1 | Paramétriser les durées qui dépassent celle de la démonstration (délai de<br/>verdict, rétention)                            |                | B32-EE0-01/<br/>B32-EI1-04 |
> _Légende : C/ R1|R2 : couvre un élément de R1 ou de R2, C/ B32-D0 : couvre une exigence B32-D0 (EE, EI, EC)_

###### Remarques
- (a) On suppose qu'une requête de transaction contient nécessairement les informations suivantes : nom, prénom, rue, date de naissance, profession, coordonnées du domicile, numéro de carte bancaire (tokenisé ou non).

### 0.4.2. Contraintes à vérifier

Propriétés d'assemblage à vérifier. D'après §0.3.

| #       | Vérification                                                                                                                      | Constatée sur | Couvre     |
| ------- | --------------------------------------------------------------------------------------------------------------------------------- | ------------- | ---------- |
| B32-K01 | Les trois éléments de l'architecture minimale (collecte/stockage, consommation,<br/>processus *ETL/ELT*) sont identifiables et nommés | Schéma B32-D1 | B32-EE1-03 |
| B32-K02 | Les processus de collecte et de consommation sont distincts                                                                       | Schéma B32-D1 | B32-EI1-05 |
| B32-K03 | Les transformations du pipeline sont définies par du code versionné (*SQL*, *Python*, ...)                              | Dépôt de code | B32-EC2-02 |
| B32-K04 | Un tiers reconstruit l'infrastructure depuis B32-D2 et le document d'installation                                      | Reconstruction<br/>effective | B32-EI2-06 |
| B32-K05 | La démonstration démontre une configuration déployée                                                                       | Capture vidéo<br/>B32-D3 | B32-EC0-02 |

### 0.4.3. Documents à produire

Artefacts documentaires à produire.  D'après §0.3.

| #       | Artefact | Contenu                                                                            | Couvre     |
| ------- | -------- | ---------------------------------------------------------------------------------- | ---------- |
| B32-H01 | B32-D1   | Le schéma de l'infrastructure et sa justification                                  | B32-EE1-02 |
| B32-H02 | B32-D1   | Typologie de chaque source et de chaque magasin                                    | B32-EC1-01 |
| B32-H03 | B32-D1   | Débit attendu et objectif de latence                                               | B32-EC1-02 |
| B32-H04 | B32-D1   | Volumétrie de stockage par magasin                                                 | B32-EC1-03 |
| B32-H05 | B32-D1   | Contraintes et normes opérationnelles retenues en hypothèse                        | B32-EC1-04 |
| B32-H06 | B32-D1   | Décision d'optimisation argumentée par les durées mesurées _(alimentée par B32-F10-1)_ | B32-EC3-04 |
| B32-H07 | B32-D1   | Dépendances entre tâches et flux, exposées _(réalisées par B32-F08-2)_             | B32-EC3-02 |
| B32-H08 | B32-D1   | Matrice de traçabilité exigence → infrastructure → code                            | B32-EC2-03 |
| B32-H09 | B32-D1/Annexe | Gouvernance : données personnelles, pseudonymisation, rôles, conservation     | B32-EC4-05 |
| B32-H10 | B32-D2   | Le code source de tous les éléments nécessaires                                    | B32-EE2-01 |
| B32-H11 | B32-D2   | Hébergement sur GitHub                                                             | B32-EC0-01 |
| B32-H12 | B32-D3   | La capture vidéo de l'infrastructure en fonctionnement                             | B32-EE0-0  |
| B32-H13 | B32-D3   | Erreur provoquée en B32-D3, sa détection et son traitement                         | B32-EC5-06 |

### 0.4.4. Eléments d'architecture écartés

D'après \[R2\].

- Un déploiement *cloud* :
	- Raison : le déploiement *on-premise* est accepté                                                                    
- Le simulateur temps réel \[R4\] tel quel :
	- Raison : il tire une transaction au hasard à chaque appel, sans chronologie, et relit tout le jeu de données à chaque fois. Il est remplacé par un producteur dérivé de son code, qui rejoue `fraudTest` \[R3\] dans l'ordre chronologique ; son contrat est spécifié dans B32-D1, §1.1.6.
- Un service de scoring *synchrone* avec blocage des paiements frauduleux :
	- Raison : Le métier demande simplement une notification. On n'a aucune exigence sur le chemin critique du paiement : service résident, pas de haute disponibilité synchrone, budget de latence temps-réelle.  
- Un bus d'évènement asynchrone (ex: *Kafka*+*Debezium*)
	- Raison : 1 producteur, 1 consommateur, 1 appel par minute, ≈ 2 730 transactions/jour : le projet n'est pas dimensionné pour un découplage OLTP/OLAP.
- Un orchestrateur des magasins de features (ex: *Feast*)
	- Le magasin de features *online* est justifié par l'existence d'un scoring synchrone à haute disponibilité. En contre-partie, B32-F04-1 garantie la cohérence des features d'entrainement et de features de scoring temps-réel.
- Des outils de transformation et de validation spécifiques (ex: *dbt*, *Great Expectations*) 
	- Raison : du code SQL et une fonction de validation explicite couvrent B32-C2 et B32-C5 correctement à l'échelle de l'exercice et de la démonstration.
- Des entrepôts distribués (ex: *Spark*, *BigQuery*) : 
	- Raison : le volume de transactions de 4 Go / an est trop faible pour justifier un environnement distribué à court terme.                                                                                   
### 0.4.5. Autres limites

- *Performances du modèle prédictif* : basique, conformément aux recommandations de la fiche de projet \[R2\] (qui précise plusieurs fois que la performance du modèle prédictif est secondaire par rapport à la réalisation des pipelines).
- Le *verdict postdaté* est simulé par le harnais (car on n'a pas d'enquête réelle pour alimenter la vérité-terrain).
- *Délai de verdict de 24 heures* : les fraudes révélées plus tard ne sont pas prises en compte, le rappel mesuré est donc optimiste (voir §0.3.2.2, remarque (10)).
- *Disponibilité des données* : pas de stratégie de réplication ni de reprise après sinistre.
- *Authentification* : pas d'authentification des consommateurs pour accéder aux rapports quotidiens et aux notifications.

---

<div style="page-break-after: always;"></div>

## Annexe A : Exemple d'infrastructure à réaliser

![[diagrams/fraud-project--data-infrastructure-example-1-diagram-1.svg]]

---

<div style="page-break-after: always;"></div>

## Annexe B : Compétences à démontrer

Compétences à démontrer dans le réalisation de l'exercice. D'après \[R1\].

| #      | Compétence |
| ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| B32-C1 | **Concevoir** un système de gestion de données temps réel adapté aux contraintes et normes opérationnelles de l'entreprise, pour gérer efficacement la vélocité, le volume des flux, et la typologie des données.  |
| B32-C2 | **Etablir** un pipeline de données à travers des processus ETL/ELT pour le transfert et la transformation des données entre différentes bases, en utilisant des outils de programmation, afin de répondre aux spécifications du cahier des charges. |
| B32-C3 | **Automatiser** les flux de données dans le pipeline, en utilisant des outils spécifiques ou de la programmation, afin d'optimiser les performances de l'infrastructure de données. |
| B32-C4 | **Surveiller** les flux de données pour assurer la qualité et le respect de la politique de gouvernance, en vue de maintenir les normes, la sécurité et la confidentialité dans les pipelines de données.  |
| B32-C5 | **Développer** des procédures de contrôle qualité et de correction des erreurs dans les pipelines de données, afin de garantir la qualité des données. |

---

<div style="page-break-after: always;"></div>

## Annexe C : Couverture des exigences par le périmètre

Couverture des exigences générales (§0.3) par les exigences détaillées (§0.4).

| #           | Énoncé                                                                       | B32-D0 §0.4 |
| ----------- | ---------------------------------------------------------------------------- | ----------- |
| B32-EC0-01  | Héberger le code sur *GitHub*                                                | B32-H11     |
| B32-EC0-02  | Démontrer l'infrastructure dans une configuration déployée [...]             | B32-K05     |
| B32-EC0-03  | Structurer le dossier de sorte que les compétences soient localisables [...] | —           |
| B32-EC1-01  | Définir la typologie de chaque source et de chaque magasin [...]             | B32-H02     |
| B32-EC1-02  | Chiffrer le débit de transactions attendu et fixer un objectif de latence  [...] | B32-H03 |
| B32-EC1-03  | Chiffrer la volumétrie de stockage par magasin en régime établi [...]        | B32-H04     |
| B32-EC1-04  | Énoncer les contraintes et normes opérationnelles retenues comme hypothèses [...] | B32-H05 |
| B32-EC1-05  | Sauvegarder les magasins à une fréquence déclarée, tester leur restauration [...] | —      |
| B32-EC1-06  | Documenter les cas de défaillance du système [...]                           | —           |
| B32-EC1-07  | Démontrer la tenue du pipeline à un débit multiple du débit nominal [...]    | —           |
| B32-EC2-01  | Mettre en œuvre au moins deux magasins [...]                                 | B32-F03-3   |
| B32-EC2-02  | Implémenter les transformations du pipeline en code versionné                | B32-K03     |
| B32-EC2-03  | Tenir une matrice de traçabilité des exigences → emplacement du code         | B32-H08     |
| B32-EC2-04  | Fournir un guide d'exploitation et de dépannage  [...]                       | —           |
| B32-EC2-05  | Appliquer un vérificateur de style et des conventions de code  [...]         | —           |
| B32-EC2-06  | Documenter chaque module et chaque fonction publique  [...]                  | —           |
| B32-EC2-07  | Nommer modules, fonctions et variables de façon explicite [...]              | —           |
| B32-EC2-08  | Organiser le code en modules à responsabilité unique  [...]                  | —           |
| B32-EC3-01  | Déclencher chaque flux par un ordonnanceur, sans intervention manuelle [...] | B32-F08-1   |
| B32-EC3-02  | Exprimer explicitement les dépendances entre tâches et entre flux  [...]     | B32-F08-2,<br/>B32-H07 |
| B32-EC3-03  | Déclarer et implémenter une politique de reprise [...]                       | B32-F08-3   |
| B32-EC3-04  | Mesurer la durée de chaque exécution [...]                                   | B32-H06     |
| B32-EC3-05  | Mesurer et afficher, pour chaque flux, la durée médiane  [...]               | —           |
| B32-EC3-06  | Reprendre automatiquement une ingestion interrompue  [...]                   | —           |
| B32-EC4-01  | Journaliser chaque exécution dans un magasin interrogeable  [...]            | B32-F10-1   |
| B32-EC4-02  | Alerter en cas d'échec ou d'anomalie du pipeline [...]                       | B32-F10-3   |
| B32-EC4-03  | Détecter les absences [...]                                                  | B32-F10-2   |
| B32-EC4-04  | Surveiller la qualité dans le temps long  [...]                              | B32-F07-3   |
| B32-EC4-05  | Formaliser une politique de gouvernance écrite  [...]                        | B32-H09     |
| B32-EC4-06  | Pseudonymiser ou minimiser les données personnelles   [...]                  | B32-F11-1   |
| B32-EC4-07  | Appliquer les durées de conservation par un traitement effectif  [...]       | B32-F12-3   |
| B32-EC4-08A | Externaliser les secrets                                                     | B32-F12-1   |
| B32-EC4-08B | Restreindre les accès aux magasins par rôle                                  | B32-F12-2   |
| B32-EC4-09  | Répondre à une demande d'exercice des droits d'une personne concernée  [...] | —           |
| B32-EC4-10  | Définir et outiller la gestion d'une violation de données  [...]             | —           |
| B32-EC4-11  | Permettre l'ajout d'un contrôle de surveillance par configuration  [...]     | —           |
| B32-EC4-12  | Chiffrer les données au repos et en transit                                  | —           |
| B32-EC4-13  | Tracer les accès aux magasins : qui, quand, quel magasin                     | —           |
| B32-EC4-14  | Présenter les indicateurs d'exploitation du pipeline  [...]                  | —           |
| B32-EC5-01  | Valider chaque enregistrement entrant [...]                                  | B32-F09-1   |
| B32-EC5-02  | Valider la cohérence *entre champs* d'un même enregistrement                 | B32-F09-2   |
| B32-EC5-03  | Définir et implémenter le sort d'un enregistrement invalide  [...]           | B32-F07-3,<br/>B32-F09-3 |
| B32-EC5-04  | Garantir l'idempotence des processus d'ingestion  [...]                      | B32-F09-4 |
| B32-EC5-05  | Permettre le rejeu d'une plage de données déjà ingérée  [...]                | B32-F03-1,<br/>B32-F09-4 |
| B32-EC5-06  | Provoquer une erreur [...]                                                   | B32-H13   |
| B32-EE0-01  | Présenter une capture vidéo de l'infrastructure en fonctionnement [...]      | B32-F13-1,<br/>B32-H12   |
| B32-EE1-01  | Prédire les paiements frauduleux en *temps réel* [...]                       | B32-F02-1,<br/>B32-F06-1 |
| B32-EE1-02  | Présenter un schéma de l'infrastructure réalisée et la justifier             | B32-H01   |
| B32-EE1-03  | Architecture minimale acceptable [...]                                       | B32-K01   |
| B32-EE2-01  | Présenter le code source de tous les éléments nécessaires  [...]             | B32-H10   |
| B32-EE2-02  | Le *preprocessing* doit être réutilisable [...]                              | B32-F04-1,<br/>B32-F04-2 |
| B32-EE2-03  | Réalisation minimale acceptable  [...]                                       | B32-F03-2,<br/>B32-F05-2|
| B32-EE3-01  | Notifier le métier dès qu'une fraude est détectée [...                       | B32-F06-2 |
| B32-EE3-02  | Rapporter au métier l'ensemble des transactions et des fraudes [...]         | B32-F07-1 |
| B32-EI1-01  | Prendre en compte au moins deux cadences de traitement distinctes            | B32-F08-1 |
| B32-EI1-02  | Définir le domaine horaire d'une *journée*                                   | B32-F07-1 |
| B32-EI1-03  | La cadence d'interrogation temp-réelle doit se situer entre [...]            | B32-F02-1 |
| B32-EI1-04  | Paramétriser les durées supérieures au temps de la démonstration  [...]      | B32-F13-1 |
| B32-EI1-05  | Séparer les processus de collecte et de consommation des données             | B32-K02   |
| B32-EI2-01  | B32-G1 et B32-G2 impliquent une source de vérité-terrain [...]               | B32-F02-3 |
| B32-EI2-02  | *Persister* les prédictions du modèle                                        | B32-F03-2,<br/>B32-F07-2 |
| B32-EI2-03  | Disposer d'un jeu de données de transactions étiquetée  [...]                | B32-F02-2,<br/>B32-F05-1 |
| B32-EI2-04  | Disposer d’une antériorité de transactions suffisante  [...]                 | B32-F02-2,<br/>B32-F04-1 |
| B32-EI2-05  | Le modèle prédictif doit être un artefact persistant et retrouvable          | B32-F05-2 |
| B32-EI2-06  | L'infrastructure doit être reconstructible par un tiers [...]                | B32-K04   |
| B32-EI4-01  | Rapporter les transactions perdues[...]                                      | B32-F07-4 |
| B32-EI4-02  | L'infrastructure en fonctionnement doit être observable [...]                | B32-F10-4 |
| B32-EI5-01  | Le verdict de fraude dans la source de vérité-terrain doit être daté [...]   | B32-F02-3,<br/>B32-F05-1,<br/>B32-F07-2 |

---

<div style="page-break-after: always;"></div>

## Références
- \[R1\] [Jedha Certification - AIA/BC03](https://app.jedha.co/certifications/rncp38777bc03)
- \[R2\] [Automatic Fraud Detection Project](https://app.jedha.co/course/etl-with-airflow-lds/automatic-fraud-detection-project-lds)
- \[R3\] [Fraudulent Payments full dataset](https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv)
- \[R4\] [Real-time payment API](https://huggingface.co/spaces/sdacelo/real-time-fraud-detection)
