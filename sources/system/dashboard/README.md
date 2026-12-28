*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===
`system/dashboard/` :  `README`
---

# Guide d'utilisation du dashboard

Explications des champs du tableau de bord pour chaque page. 

> Rappel : le tableau de bord ne calcule aucune décision. Il affiche ce que le pipeline enregistre.

###### Conventions :
- Les dates sont à l'heure de Paris. 
- Le code couleur du bandeau en entête de chaque page suit la convention suivante :
    - *vert* : tout va bien ;
    - *bleu* : une information ;
    - *orange* : un point à surveiller ;
    - *rouge*  : un problème à traiter.

---

## Analyse

### 1. Rapports

###### Le sélecteur de journée : 
Sélectionne la date de la journée couverte par le rapport. Par défaut, c'est la date du rapport le plus récent.

> *Attention* : selon le mode de fonctionnement du système, une *journée* est comptée à partir de 00:00:00 (mode *nominal*) ou de 12:00:00 (mode *demo*). Par exemple, la journée couverte du 22/11 en mode *demo* s'étend du 22/11 à 12:00:00 au 23/11 à 11:59:59.

###### Les bandeaux d'entête :
- les matins **sans rapport**, sur toute la série et pas seulement le jour choisi ;
- l'état du document :
  - vert, « conforme à son empreinte » ;
  - rouge, « modifié après sa production » ;
  - rouge, « introuvable sur le disque » ;
- orange, si le document n'est pas lu au même chemin que celui où il a été écrit.

###### Les indicateurs :
Lus dans la ligne `fd_reports` du jour :

| Champ | Signification |
|---|---|
| Paiements | transactions de la journée couverte |
| Alertes | paiements de cette journée jugés frauduleux par le modèle |
| Verdicts échus | verdicts connus pour ces paiements au moment du rapport |
| En attente de verdict | paiements dont on ne sait pas encore s'ils étaient frauduleux (le verdict arrive 24 heures après le paiement) |
| Modèle | version du modèle qui a levé les alertes (« aucune alerte, aucun modèle à nommer » s'il n'y en a pas) |
| Seuil | score à partir duquel le modèle lève une alerte |
| Connaissance au | instant où les informations du rapport ont été arrêtées, 06:00 le lendemain |
| Produit le | instant où le rapport a été écrit |

**En dessous**, le rapport complet, tel que le métier le reçoit.

### 2. Alertes de fraude

###### Le sélecteur de période : 
Un jour ou une plage, 92 jours au plus. Par défaut, aujourd'hui.

###### Les bandeaux d'entête :
- rouge, si des alertes ont échoué à l'envoi ;
- orange, si le **plafond de notification** est atteint. Les alertes suivantes sont levées mais pas envoyées : cette limite est voulue, ce n'est pas une panne ;
- bleu, s'il n'y a aucune alerte.

###### Les indicateurs :

| Champ | Signification |
|---|---|
| Alertes de la période | nombre d'alertes levées |
| Notifiées | celles qui ont été envoyées à l'analyste |
| Non notifiées | levées mais pas encore envoyées (échec, ou plafond atteint) |
| Notifiées sur 24 h glissantes | « x / 100 » : ce qui a été envoyé sur les dernières 24 heures, face au plafond |

**Note sous les indicateurs** : le canal déclaré, et le nombre d'alertes en attente toutes journées confondues.

###### Le tableau des alertes :

Les alertes triées par perte attendue décroissante, comme dans le rapport :

| Colonne | Signification |
|---|---|
| Date et heure | moment du paiement |
| Montant | montant du paiement |
| Commerçant, Catégorie | où et quoi |
| Score | probabilité de fraude donnée par le modèle |
| Seuil | seuil en vigueur au moment du scoring |
| × habituel | montant divisé par le montant moyen du porteur : « 16,9 » veut dire 17 fois sa dépense habituelle |
| Perte attendue | score × montant, l'ordre de priorité pour l'analyste |
| Notifiée le | moment de l'envoi, ou « non » |
| Canal | canal qui a effectivement reçu l'alerte ; vide si elle n'est pas partie |
| Tentatives | nombre d'essais d'envoi |
| Dernière erreur | motif du dernier échec d'envoi |
| Modèle | version du modèle qui a décidé |
| Transaction | identifiant de la transaction (`trans_num:n`) |

Le pseudonyme du porteur n'apparaît pas : l'analyste n'en a pas besoin.

## Exploitation

### 3. Contrôles d'exploitation

L'état du pipeline temps réel sur les 60 dernières minutes. Ce sont les mêmes contrôles que ceux que `dag_watch` lance toutes les 5 minutes.

###### Les bandeaux d'entête :
- rouge, un par contrôle en alerte ;
- orange, si un changement d'état n'est pas encore notifié. Si ce bandeau dure, le DAG ne tourne plus ;
- vert, si tout est bon.

###### Les indicateurs :

| Champ | Signification |
|---|---|
| Dernière réussite | temps écoulé depuis la dernière exécution réussie : c'est la fraîcheur |
| Exécutions terminées | exécutions de `dag_ingest` sur la fenêtre |
| En échec | celles qui ont échoué |
| Vides | celles qui n'ont lu aucune transaction |
| Lignes lues | transactions reçues du simulateur |
| Lignes rejetées | celles écartées par la validation |

###### Le tableau des contrôles :
Une ligne d'information par contrôle :
- **Contrôle** : le nom du contrôle ;
- **État** : ALERTE ou ok ;
- **Constat** : ce que le contrôle a mesuré ;
- **Seuil déclaré** : la limite fixée dans `governance.yml` ;
- **Dernier état notifié** : le dernier état envoyé sur le canal d'exploitation ;
- **Depuis** : depuis quand cet état dure.

Les six contrôles, puis le signal du producteur :

| Contrôle | Ce qu'il surveille | Seuil |
|---|---|---|
| Freshness check | plus aucune exécution réussie | 10 min sans réussite |
| Empty run | trop d'exécutions vides | 10 % des exécutions |
| Rejection rate | trop de lignes rejetées | 5 % des lignes lues |
| Volume invariant | un lot où lues ≠ valides + rejetées | 0 lot |
| Backlog | un lot qui attend trop longtemps d'être typé ou scoré | 10 min d'attente |
| Disk usage | le disque système ou le volume de données qui se remplit | 85 % occupés |
| Producer stream | *pas un contrôle* : le dernier signal du producteur, transactions perdues (422) ou fin du rejeu (410), enregistré par `dag_ingest` | --- |

**Le tableau « Dernières exécutions »** liste les 30 dernières : Début, Durée (s), État, Lues, Valides, Rejetées, Exécution (identifiant Airflow).

###### Performance de la chaîne (B32-L3) :
Débit, latence et durées, sur deux fenêtres glissantes, à l'horloge du serveur PostgreSQL.

- **Débit**, sur les 24 dernières heures : paiements du flux, moyenne par heure, heure la plus chargée.
- **Latence de bout en bout**, sur les mêmes 24 heures : pour chaque étape, le nombre de transactions et le délai depuis l'heure du paiement (`txn_ts`), en médiane et au 95ᵉ centile :

| Étape | Instant lu |
|---|---|
| Paiement → stockée | `fd_transactions.ingested_at` |
| Paiement → scorée | premier `fd_scores.scored_at`, quelle que soit la version du modèle |
| Paiement → alerte levée | `fd_frauds.raised_at` |
| Paiement → alerte notifiée | `fd_frauds.notified_at` ; au-delà de la capacité déclarée (100 sur 24 h glissantes, `scoring.alert_capacity_per_day`), l'alerte est retenue et ce délai ne mesure plus la vitesse de la chaîne |

- **Durée des exécutions**, sur 7 jours : par DAG, nombre d'exécutions, échecs, médiane et 95ᵉ centile des exécutions **réussies**, puis durée et heure de fin de la **dernière** réussite, plus parlante que les centiles pour un DAG quotidien ou hebdomadaire. Pas de maximum : une exécution relancée compte de son premier démarrage à sa dernière fin, et un *Clear* le lendemain se lirait comme une journée. Seuls les DAG qui tiennent le journal `fd_pipeline_runs` y figurent (`dag_ingest`, `dag_daily`, `dag_purge`, `dag_load_history`) ; les durées de `dag_train`, `dag_ingest_verdicts` et `dag_watch` sont dans Airflow.

Requêtes : `sql/dashboard/run_durations.sql`, `sql/dashboard/stream_latency.sql`.

###### Historique (B32-L3) :
Trois graphiques, heure par heure, sur 24 heures, 7 jours (par défaut) ou depuis le début du flux. Ils sont calculés à partir des dates que le pipeline enregistre déjà.

- **Volume** : paiements par heure.
- **Latence depuis le paiement** : stockage (médiane et p95) et notification de l'alerte (médiane seule : une heure compte trop peu d'alertes pour un p95). Trait pointillé : l'objectif de 2 minutes (D1 §1.1.4).
- **Durée des exécutions de `dag_ingest`** : médiane et p95 des réussites. Une exécution de plus de 2 minutes, limite du DAG, a été relancée après coup : elle est écartée, et comptée sous le graphique.

Les délais sont en échelle **logarithmique** : une panne dure des heures, une exécution normale quelques secondes. L'heure en cours est exclue, et une heure sans donnée interrompt la courbe. Le scoring n'y figure pas : le relire pour chaque transaction serait trop lent sur plusieurs semaines.

Requêtes : `sql/dashboard/stream_history.sql`, `sql/dashboard/run_history.sql`.

### 4. Alertes d'exploitation

Ce que le canal d'exploitation a envoyé, d'après son journal.

L'état présent est sur la page « Contrôles d'exploitation ».

###### Les bandeaux d'entête :
- rouge, pour tout contrôle encore en alerte, même si l'alerte a été envoyée avant la période ;
- bleu, s'il n'y a aucun message. Le canal n'envoie un message qu'aux changements d'état : l'absence de message n'indique pas une panne.

###### Les indicateurs :
- Messages envoyés, Passages en alerte, Retours au vert, Incident le plus long.

###### Le tableau :
Historique des messages envoyés :
- **Envoyé le** : moment de l'envoi ;
- **Contrôle** : le contrôle concerné ;
- **Devenu** : ALERTE ou ok ;
- **Constat** : la mesure qui a déclenché le changement ;
- **Durée de l'incident** : remplie sur un retour au vert, du message d'alerte à celui de retour ;
- **Canal** : le canal utilisé ;
- **Exécution** : l'exécution qui a envoyé le message : `dag_watch` pour un contrôle, `dag_ingest` pour un signal du producteur.

## Suivi

### 5. Rejets de validation

###### Les bandeaux d'entête :
- orange, si le taux de rejet du flux dépasse 5 % : la forme des données reçues a changé ;
- orange, si un motif n'est pas dans le vocabulaire déclaré ;
- bleu, si rien n'a été rejeté.

###### Les indicateurs :
| Indicateur | Signification |
| -- | --- |
| Lignes rejetées | lignes mises en quarantaine sur la période |
| Motifs relevés | nombre total de motifs : une ligne peut en avoir plusieurs |
| Lots touchés | lots d'ingestion qui contenaient au moins un rejet |
| Taux de rejet du flux | rejetées / lues, pour le seul flux temps réel |

###### Le tableau par motif :
Regroupement des évènements de rejet par *motif* :
- **Classe** : la famille de défaut (schéma, type, valeur, cohérence…) ;
- **Motif** : le libellé lisible ;
- **Code** : le code technique, par exemple celui de l'acte 4 de la vidéo ;
- **Motifs** : nombre d'occurrences de ce motif ;
- **Lignes** : nombre de lignes concernées ;
- **Lots** : nombre de lots concernés.

La colonne « Lignes » ne s'additionne pas, puisqu'une ligne compte une fois par motif. Le contenu des lignes rejetées n'est jamais affiché.

### 6. Performances du modèle

###### Sélecteur « Période de réception des verdicts » : 
Les 30 derniers jours par défaut. On regarde les verdicts reçus pendant la période sélectionnée. Ceux-ci portent sur des paiements effectués 24 heures plus tôt (5 minutes en mode de *démonstration*).

###### Les bandeaux d'entête :
- *orange*, si la référence est indisponible. 
    - dans ce cas, le remède est `.\fd-manager.ps1 reference` ;
- *bleu*, si aucun verdict n'est reçu ;
- *bleu*, si plusieurs versions du modèle ont décidé de ces paiements ; le détail est dans le tableau par version.

###### Les indicateurs :
- *Verdicts reçus*, *Fraudes confirmées*, *Fraudes manquées* (non alertées mais frauduleuses), *Fausses alertes* (alertées mais légitimes).

- *note* : la note sous le bandeau des chiffres rappelle quels paiements sont jugés et nomme la recette de référence.

###### Tableau de comparaison : 
Le tableau de comparaison, observé contre mesuré sur le jeu de test (B3-M5) :
- **Fraudes retrouvées (rappel)** : 
    - la part des vraies fraudes que le modèle a alertées ;
- **Alertes justes (précision)** : 
    - la part des alertes qui étaient de vraies fraudes ;
- **Part de fraudes** : 
    - le taux de base. Les deux colonnes ne se comparent que si cette part est voisine.

###### Matrice de confusion :
La matrice croise les paiements alertés ou non avec les fraudes confirmées ou non. Ses quatre cases donnent les vrais et faux positifs et les vrais et faux négatifs.

##### [Performances] jour par jour :
- La courbe du rappel et de la précision observés.
- Section non affichée si il n'existe pas de verdicts établis sur les transactions de la période sélectionnée.

###### [Performances] par version du modèle : 
- Table rapportant pour chaque version de modèle : la recette, les verdicts, les fraudes, le rappel et la précision observés.
- Les versions de modèle rapportées sont les versions qui ont scoré des transaction de la période sélectionnée.
- Section non affichée si il n'existe pas de verdicts établis sur les transaction de la période sélectionnée.
