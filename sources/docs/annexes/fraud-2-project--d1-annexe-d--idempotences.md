---
version: v05
locale: fr
block: B32
lot: B32-L4
tags:
  - _RNCP38777
  - _2026
  - aia
  - aia/bc03-2
  - fraud-2-project
  - fraud-2-project/step-1
  - fraud-2-project/data-infrastructure
  - fraud-2-project/data-infrastructure/design
  - fraud-2-project/data-infrastructure/design/idempotence
  - covers/B32-EC5-04
  - covers/B32-EC5-05
---

*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===
# 1. Data Infrastructure Design
## Appendices
### 1.D. Appendix D : Idempotences

> *Nicolas Pichon --- AIA RNCP 38777 / BC03-2 / D1 / Annexe D : Idempotences / v05 --- 2027/01/26.*
---

#### 1.D.0. Contexte

Ce document annexe détaille, tâche par tâche, ce qui se passe quand une tâche de la chaîne est relancée ou exécutée deux fois en même temps. La section §1.7 de \[B32-D1\] en donne la synthèse, situation par situation. Elle en fait la condition de la haute disponibilité.

Deux cas de figure distincts se présentent :

- **les relances** : une tâche échoue après avoir écrit une partie de son travail, puis elle est rejouée, par une nouvelle tentative d'*Airflow* ou par l'opérateur (*Clear*). Les deux exécutions se suivent ;
- **les exécutions concurrentes** : deux exécutions de la même tâche écrivent au même instant. Une vérification faite avant d'écrire ne suffit pas : les deux exécutions voient « absent » et écrivent toutes les deux. Seule une contrainte vérifiée par la base au moment de l'écriture empêche le doublon.

###### Ce qui limite la concurrence aujourd'hui
Chaque *DAG* est déclaré avec `max_active_runs=1` : *Airflow* n'en lance jamais deux exécutions à la fois, et cette règle tient aussi avec plusieurs ordonnanceurs, coordonnés par leur base de métadonnées. Une exécution concurrente ne peut donc venir que d'un second *Airflow* branché sur la même base métier, ce que l'exploitation interdit, ou d'un outil lancé à la main à côté du *DAG* (`tools/ingest_once.py`, `tools/daily_report.py`). Les tableaux ci-dessous décrivent les effets d'une telle exécution.

###### Un jeu d'exécution *Airflow* est identifié par le couple `(dag_id, run_id)` 
`run_id` est unique pour un *DAG* donné ; il est construit à partir de la date logique : `scheduled__2026-12-16T05:00:00+00:00` peut désigner en même temps une exécution de `dag_ingest` et une exécution de `dag_daily`. Toute clé tirée d'un jeu d'exécution (le journal des exécutions, l'identifiant d'un lot) et toute référence à un jeu d'exécution (état des contrôles, journal du canal d'exploitation, journal des purges) portent donc les deux identifiants (`dag` + `run`). 

L'identifiant de *run* généré par *Airflow* est conservé d'une relance à l'autre.


#### 1.D.1. Les mécanismes mis en place
<!-- Covers: B32-EC5-04. -->

Cette section présente les mécanismes d'idempotence mis en œuvre dans le système pour permettre aux processus *Airflow* d'être relancés à l'identique sans effets de bord. Tous les mécanismes présentés ne sont pas idempotents au sens strict (i.e. résultats identiques à arguments identiques) : certains évitent seulement un doublon, refusent un second passage ou permettent de terminer un travail interrompu.

##### 1.D.1.0. Synopsis

| # | Dénomination |
| --- | --- | 
| M01 | Identifier les lots dans le contexte de l'exécution | 
| M02 | Contraindre l'unicité des données métiers et des évènements par SQL  |
| M03 | Remplacer à l'écriture |
| M04 | Enregistrer l'état de la file de lots |
| M05 | Horodater en fonction de la plage d'exécution | 
| M06 | Identifier un contenu ou une recette par son empreinte  |
| M07 | Refuser explicitement un second passage | 
| M08 | Notifier au moins une fois  | 
| M09 | Recalculer à l'identique  | 
| M10 | Marquer l'avancement d'une suppression  | 

##### 1.D.1.1. M01 : Identifier les lots dans le contexte de l'exécution
- **Principes :** 
	1. Dériver l'identifiant de lot de l'identifiant d'exécution ;
	2. Vérifier la présence du lot dans la zone brute avant l'écriture d'un lot.
- **Détails :** `batch_id = uuid5 of (dag_id, run_id)`.
	- Rappel : `uuid5(namespace, text)` fabrique un identifiant unique en calculant une empreinte associée au couple (`namespace`, `text`) (la fonction est donc idempotente : les mêmes arguments retournent la même valeur). 
- **Conséquences :** comme l'identifiant *Airflow* du *run* est conservé lors d'une réexécution, les identifiants des lots ingérés par ce *run* sont également conservés et retrouvés en base. En conséquence de quoi les lots du *run* ne sont pas ajoutés en base une seconde fois.
- **Applications :** `raw.batch_id_for`, `raw.write_batch`.

##### 1.D.1.2. M02 : Contraindre l'unicité des données métiers et des évènements par SQL
- **Principe :** Contraindre l'unicité des données clés par le schéma SQL
- **Détails :** `PRIMARY KEY` ou `UNIQUE()`, associés aux instructions `COPY` ou `INSERT ON CONFLICT DO NOTHING`. 
- **Conséquences :** la seconde écriture d'une même ligne n'ajoute rien : `INSERT` l'ignore, `COPY` échoue avec une erreur.
- **Applications :** `fd_raw_events (batch_id, line_no)`, `fd_quarantine (batch_id, line_no, reason_code)`, `fd_transactions (txn_id)`, `fd_ground_truth (txn_id)`, `fd_scores (txn_id, model_version)`, `fd_frauds (txn_id)`, `fd_stream_batches (batch_id)`, `fd_datasets (recipe_digest)`

##### 1.D.1.3. M03 : Remplacer à l'écriture
- **Principe :** Remplacer la ligne existante au lieu d'en ajouter une.
- **Détails :** `ON CONFLICT DO UPDATE`.
- **Conséquences :** il n'y a jamais deux lignes pour une même clé, et la dernière écriture fait foi. Le contenu n'est identique que si la tâche recalcule les mêmes valeurs (M05, M09) ; les horodatages d'écriture changent.
- **Applications :** `fd_pipeline_runs (dag_id, run_id)`, `fd_reports (report_date)`, `fd_ops_state (control)`.

##### 1.D.1.4. M04 : Enregistrer l'état de la file de lots
- **Principe :** Enregistrer l'état d'une file de lots pour être en mesure de reprendre le traitement de la file au premier lot restant.
- **Détails :** typer les lots du plus ancien au plus récent, arrêter au premier échec, marquer le lot `typed_at` ou `scored_at` dans la même transaction que le travail.
- **Conséquences :** chaque lot n'est traité qu'une fois.                         
- **Applications :** `backlog.drain`, `fd_stream_batches`

##### 1.D.1.5. M05 : Horodater en fonction de la plage d'exécution  
- **Principe :** Calculer les dates du traitement à partir de la plage de l'exécution, sans lire l'horloge.
- **Détails :** une relance du dag relit le même instant.
- **Applications :** `dag_daily`, `dag_train`, `dag_purge`.

##### 1.D.1.6. M06 : Identifier un contenu ou une recette par son empreinte
- **Principe :** Calculer l'empreinte du contenu ou de la recette, et réutiliser l'objet déjà enregistré avec la même empreinte.
- **Détails :** même recette -> même jeu ; même empreinte -> même modèle.
- **Applications :** datasets (`build_or_reuse`), models (`register_model`).

##### 1.D.1.7. M07 : Refuser explicitement un second passage
- **Principe :** Arrêter la tâche avec une erreur si l'exécuter à nouveau fausserait les données.
- **Applications :** `raw.refuse_second_load` (refuse si l'historique est déjà chargé), `features.apply_batch` (refuse le lot si des transactions _postérieures_ sont déjà en base).

##### 1.D.1.8. M08 : Notifier au moins une fois
- **Principe :** Accepter qu'un message parte deux fois pour être sûr qu'il parte.
- **Détails :** envoyer avant d'enregistrer l'envoi. 
- **Conséquences :** une erreur d'enregistrement après l'envoi de la notification se traduit par un nouvel envoi au cycle suivant (alternative plus acceptable que l'absence d'envoi).
- **Applications :** notifications à l'analyste, transitions d'exploitation, signal de vie.

##### 1.D.1.9. M09 : Recalculer à l'identique
- **Principe :** Refaire le calcul complet à partir des mêmes données.
- **Détails :** le calcul ne dépend que des données d'entrée ; l'aléatoire introduit dans l'entraînement est fixé par une graine constante.
- **Conséquences :** la seconde écriture du résultat est identique à la première.
- **Applications :** `features.apply_batch`, `features.backfill` (variables), `train.fit_and_evaluate` (modèle).

##### 1.D.1.10. M10 : Marquer l'avancement d'une suppression
- **Principe :** Écrire une marque d'avancement spécifique au lot avant de commencer la suppression, et compléter la marque en fin de traitement.
- **Détails :** la purge supprime un lot par tranches, chaque tranche étant validée séparément. La marque d'avancement est écrite dans le journal des exécutions avant la première tranche, et complétée après la dernière.
- **Conséquences :** un lot partiellement supprimé n'a plus son empreinte d'origine. Sans la marque, la purge refuserait de reprendre le lot qu'elle considèrerait comme altéré. Ce mécanisme est différent du mécanisme *M04* (*file de lots*), dans lequel la marque d'avancement est validée en même temps que la tâche concernée et où un lot interrompu est repris en entier.
- **Applications :** `runs.mark_purging`, `runs.mark_purged`, `fd_pipeline_runs (digests)`.

#### 1.D.2. Tâche par tâche
<!-- Covers: B32-EC5-04. -->

**Lecture des colonnes.** *Écrit* : ce que la tâche modifie. *Relance* : l'état après une relance, comparé à une exécution unique. *Concurrence* : ce qui arriverait si deux exécutions écrivaient en même temps.

##### 1.D.2.1. `dag_ingest` (chaque minute)

| Tâche                    | Écrit                               | Relance                                                                                                                                                                                                                 | Concurrence                                                                                                                                                                                                                                                                                                                                         |
| ------------------------ | ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `poll`                   | zone brute, journal, file des lots  | même lot (M01) : rien d'écrit. Si la première tentative avait écrit, les transactions reçues entre-temps attendent l'exécution suivante, qui repart de la dernière transaction stockée. Aucune transaction n'est perdue | **même exécution** : la contrainte de la zone brute fait échouer l'une des deux (M02, montré par `check_concurrency`). **Deux exécutions différentes** : même `since`, donc les mêmes transactions dans deux lots bruts ; aucun doublon plus loin (M02 sur `txn_id`), et le contrôle `volume_invariant` signale le second lot, vide en transactions |
| `validate`               | quarantaine                         | même quarantaine (M02)                                                                                                                                                                                                  | idem (M02)                                                                                                                                                                                                                                                                                                                                          |
| `type_and_feature`       | transactions, variables, `typed_at` | les lots déjà typés sont sortis de la file ; le lot interrompu est repris en entier, sa transaction ayant été annulée (M04)                                                                                             | aucune transaction en double (M02) ; les variables sont recalculées à l'identique (M09)                                                                                                                                                                                                                                                             |
| `score_batch`            | scores, `scored_at`                 | les lots scorés sont sortis de la file (M04) ; un score déjà écrit n'est pas réécrit (M02)                                                                                                                              | aucun score en double (M02)                                                                                                                                                                                                                                                                                                                         |
| `raise_and_notify_fraud` | alertes, `notified_at`              | aucune alerte en double (M02) ; une alerte envoyée dont l'enregistrement a échoué est renvoyée (M08)                                                                                                                    | **un message peut partir deux fois** (M08) ; le destinataire l'écarte par son `txn_id`                                                                                                                                                                                                                                                              |
| `close_run`              | journal                             | remplacé (M03)                                                                                                                                                                                                          | remplacé (M03)                                                                                                                                                                                                                                                                                                                                      |

##### 1.D.2.2. `dag_ingest_verdicts` (chaque nuit)

| Tâche | Écrit | Relance | Concurrence |
| --- | --- | --- | --- |
| `write` | verdicts | seuls les verdicts manquants sont écrits, relus de la zone brute (M02) | aucun verdict en double (M02) |

##### 1.D.2.3. `dag_daily` (chaque matin)

| Tâche | Écrit | Relance | Concurrence |
| --- | --- | --- | --- |
| `wait_for_ingestion` | rien | sans effet | sans effet |
| `open_run`, `close_run` | journal | remplacé (M03) | remplacé (M03) |
| `produce` | document du jour, `fd_reports` | même fenêtre (M05), document et enregistrement remplacés (M03) ; même contenu tant que les données de la fenêtre n'ont pas changé, sinon leur version à jour | un seul enregistrement (M03) ; le dernier document écrit l'emporte |

##### 1.D.2.4. `dag_train` (hebdomadaire)

| Tâche | Écrit | Relance | Concurrence |
| --- | --- | --- | --- |
| `resolve_cut_off`, `resolve_features`, `guard` | rien | même date de coupure (M05) | sans effet |
| `build_dataset` | jeu d'entraînement, `fd_datasets` | même recette, jeu réutilisé (M06) | un seul enregistrement (M02 sur l'empreinte de recette) |
| `fit_model` | modèle et manifeste, à côté du jeu | même ajustement (graine fixée), fichiers réécrits à l'identique (M09) | idem |
| `register_model` | registre *MLflow*, référence en base | même empreinte : aucune nouvelle version (M06) | **réserve** : la comparaison précède l'enregistrement, et le registre n'a pas de contrainte d'unicité ; deux exécutions simultanées enregistreraient deux versions du même modèle. Sans conséquence sur les scores (même modèle) ; écarté par `max_active_runs=1` |

##### 1.D.2.5. `dag_watch` (toutes les 5 minutes)

| Tâche | Écrit | Relance | Concurrence |
| --- | --- | --- | --- |
| `check` | rien | sans effet | sans effet |
| `raise_and_notify_ops` | état des contrôles | seul un changement par rapport à l'état enregistré est envoyé, et l'état n'est enregistré qu'après l'envoi (M03) : un envoi échoué est retenté à l'exécution suivante (M08) | **une transition peut être annoncée deux fois** (M08) |
| `signal_alive` | rien en base (appel de la sonde extérieure) | un signal de plus, sans effet | idem |

##### 1.D.2.6. `dag_purge` (hebdomadaire, le dimanche)

| Tâche                    | Écrit                                                            | Relance                                                                                     | Concurrence                                                                                                                                                                                              |
| ------------------------ | ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `open_run`, `close_run`  | journal                                                          | remplacé (M03)                                                                              | remplacé (M03)                                                                                                                                                                                           |
| `dry_run`, `check_share` | rien                                                             | sans effet                                                                                  | sans effet                                                                                                                                                                                               |
| `delete`                 | **suppression** des lots au-delà de la conservation, `fd_purges` | même limite (M05) ; un lot à moitié supprimé porte sa marque et la relance le termine (M10) | **à éviter** : deux purges supprimeraient les mêmes lots ; écarté par `max_active_runs=1`, et la tâche n'est jamais retentée automatiquement (un échec de suppression doit être examiné par l'opérateur) |

##### 1.D.2.7. `dag_load_history` (manuel, une fois)

| Tâche | Écrit | Relance | Concurrence |
| --- | --- | --- | --- |
| `preflight` | rien | refuse un second chargement (M07) ; le rejeu d'un lot existant passe par sa configuration (`batch_id`) | les deux refusent ou passent ensemble ; écarté par `max_active_runs=1` |
| `fetch_csv`, `write_raw` | zone brute | même lot (M01) ; en rejeu, la source n'est pas interrogée | contrainte de la zone brute (M02) |
| `validate` | quarantaine | idem (M02) | idem (M02) |
| `type_and_pseudonymize` | transactions | idem (M02) | idem (M02) |
| `backfill_features` | variables | recalculées à l'identique (M09) | idem |
| `write_ground_truth` | verdicts | idem (M02) | idem (M02) |
| `close_run` | journal, empreintes | remplacé (M03) ; les empreintes d'un rejeu se comparent à celles du chargement | remplacé (M03) |

##### 1.D.2.8. Actions de l'opérateur

| Action | Relance | Concurrence |
| --- | --- | --- |
| *Clear* d'une tâche de `dag_ingest` | les tableaux ci-dessus ; la file reprend seule | --- |
| `fd-manager set-aside` | un lot déjà écarté est refusé | un seul écart enregistré |
| Restauration de la base d'*Airflow* | *Airflow* peut relancer une exécution qu'il a oubliée : même `run_id`, donc même lot (M01), rien n'est réécrit ; la ligne du journal est remplacée (M03) et sa durée est fausse | sans objet : la pile est arrêtée pendant la restauration |

#### 1.D.3. Cas non idempotents acceptés

| Cas | Justification |
| --- | --- |
| Notifications à l'analyste et transitions d'exploitation : **au moins une fois** | « Exactement une fois » est impossible avec un canal extérieur : un envoi réussi dont l'enregistrement échoue doit être soit renvoyé, soit oublié. Oublier une alerte de fraude coûte plus cher que la recevoir deux fois ; `txn_id`, ou la transition, sert de clé de doublon |
| Signal de vie | Un appel de plus ne change rien : la sonde n'alerte qu'en l'absence de signal |
| `register_model` exécuté deux fois en même temps | Deux versions du même modèle, sans effet sur les scores ; la concurrence est écartée par `max_active_runs=1`. Il faudrait un verrou autour de l'enregistrement pour l'empêcher |
| `poll` exécuté par deux exécutions différentes en même temps | Aucune transaction en double, mais deux copies d'un même lot dans la zone brute, signalées par `volume_invariant` ; écarté par `max_active_runs=1`. La séparation de la récupération et du traitement (architecture cible, \[B32-D1\] §1.7) laisserait un seul récupérateur par source |
| Rapport relancé après l'arrivée de données | Le document est remplacé par sa version à jour : c'est le comportement attendu |

#### 1.D.4. Preuves
<!-- Covers: B32-EC5-05. -->

| Propriété | Preuve |
| --- | --- |
| Une relance de `dag_ingest` ne crée aucun doublon et n'oublie aucun lot | `test_stream_queue.py` : huit scénarios sur plusieurs exécutions, dont l'exécution rejouée ; démonstration du 18 décembre 2026 (*MLflow* arrêté, rattrapage sans intervention) |
| Une relance retrouve le même lot ; deux DAG au même `run_id` ont deux lots | `test_raw.py` et l'identifiant dérivé de l'exécution (`raw.batch_id_for`) |
| Une exécution oubliée par *Airflow*, puis relancée, ne réécrit pas son lot | essai de restauration du 29 décembre 2026 : exécution `scheduled__2026-12-29T12:57:00+00:00` relancée 47 minutes plus tard, toujours 2 lignes lues |
| Une exécution n'est jamais confondue avec celle d'un autre DAG | `test_run_key.py` : clé `(dag_id, run_id)` du journal, chaque écriture et chaque appel nomme le DAG, deux DAG au même `run_id` ferment deux lignes |
| Deux écritures simultanées d'une même ligne : la base en retient une | `tools/check_concurrency.py`, sur la base réelle, dans une transaction annulée ; `test_check_concurrency.py` |
| Aucun doublon dans la couche exploitée | `stream_e2e.sql`, section 2 ; contrôle `volume_invariant` |
| Même jeu, même modèle | `test_datasets.py` (même recette, même empreinte) ; `register_model` (aucune version en double) |

#### 1.D.5. Conclusion

Chaque tâche peut être relancée sans créer de doublon. Les identifiants sont tirés de l'exécution (`dag_id`, `run_id`), et la base refuse les doublons par ses contraintes d'unicité. Deux exceptions sont acceptées : une notification peut partir deux fois, et quelques tâches supposent une seule exécution à la fois, ce qu'*Airflow* garantit.

---

#### Références
##### Livrables
- \[B32-D1\] [*Data Infrastructure Design*](fraud-2-project--d1-data-infrastructure.pdf)
