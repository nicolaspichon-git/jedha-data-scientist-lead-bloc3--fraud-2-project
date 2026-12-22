---
version: v03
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

> *Nicolas Pichon --- AIA RNCP 38777 / BC03-2 / D1 / Annexe D : Idempotence / v03 --- 2027/01/26.*
---

#### 1.D.0. Contexte

Ce document annexe détaille, tâche par tâche, ce qui se passe quand une tâche de la chaîne est relancée ou exécutée deux fois en même temps. La section §1.7 de \[B32-D1\] en donne la synthèse, situation par situation. Il en fait la condition de la haute disponibilité.

Deux cas de figures distincts se présentent :

- **les relances** : une tâche échoue après avoir écrit une partie de son travail, puis elle est rejouée, par une nouvelle tentative d'*Airflow* ou par l'opérateur (*Clear*). Les deux exécutions se suivent ;
- **les exécutions concurrentes** : deux exécutions de la même tâche écrivent au même instant. Une vérification faite avant d'écrire ne protège de rien : les deux exécutions voient « absent » et écrivent toutes les deux. Seule une contrainte vérifiée par la base, dans l'écriture même, tranche.

**Ce qui limite la concurrence aujourd'hui.** Chaque *DAG* est déclaré avec `max_active_runs=1` : *Airflow* n'en lance jamais deux exécutions à la fois, et cette règle tient aussi avec plusieurs ordonnanceurs, coordonnés par leur base de métadonnées. Une exécution concurrente ne peut donc venir que d'un second *Airflow* branché sur la même base métier, ce que l'exploitation interdit, ou d'un outil lancé à la main à côté du DAG (`tools/ingest_once.py`, `tools/daily_report.py`). Les tableaux ci-dessous disent ce qui arriverait quand même.

**Une exécution, c'est le couple `(dag_id, run_id)`.** Le `run_id` d'*Airflow* n'est unique qu'à l'intérieur de son DAG, et il est construit à partir de la date logique : `scheduled__2026-12-16T05:00:00+00:00` désigne une exécution de `dag_ingest` et une de `dag_daily`. Toute clé tirée d'une exécution (le journal des exécutions, l'identifiant d'un lot) et toute référence à une exécution (état des contrôles, journal du canal d'exploitation, journal des purges) portent donc les deux. *Retour d'expérience :* jusqu'au 21 décembre 2026, le journal avait pour clé `run_id` seul ; chaque matin, `dag_daily` ouvrait et refermait la ligne de l'exécution de 05:00 de `dag_ingest` qui portait le même `run_id`. L'écriture « qui remplace » (M3) était bien rejouable, mais sur une identité trop étroite : l'idempotence suppose d'abord une clé qui désigne une seule chose. Le défaut a été vu dans la durée des exécutions affichée par le tableau de bord, puis corrigé (clé `(dag_id, run_id)`, identifiant de lot tiré de la paire).


#### 1.D.1. Les mécanismes
<!-- Covers: B32-EC5-04. -->

| #   | Mécanisme d'idempotence                                                                           | Détails                                                                                                                                                    | Conséquence                                                | Application                                                                                                                                                                                                                                                                                                |
| --- | ------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| M1  | Dériver l'identifiant de lot de l'identifiant d'exécution + vérifier la zone brute avant écriture | `batch_id = uuid5(dag_id, run_id)` : une exécution est la paire                                                                                            | la relance d'un `run` retrouve le même lot et n'écrit rien | `raw.batch_id_for`, <br/>`raw.write_batch`                                                                                                                                                                                                                                                                 |
| M2  | Contraindre l'unicité / SQL                                                                       | `PRIMARY KEY` ou `UNIQUE()`  `INSERT ON CONFLICT DO NOTHING`                                                                                               | la seconde écriture d'une même ligne n'ajoute rien         | `fd_raw_events (batch_id, line_no)`, <br/>`fd_quarantine (batch_id, line_no, reason_code)`, <br/>`fd_transactions (txn_id)`, <br/>`fd_ground_truth (txn_id)`, <br/>`fd_scores (txn_id, model_version)`, <br/>`fd_frauds (txn_id)`, <br/>`fd_stream_batches (batch_id)`, <br/>`fd_datasets (recipe_digest)` |
| M3  | Actualiser à l'écriture                                                                           | `ON CONFLICT DO UPDATE`                                                                                                                                    | la dernière écriture fait foi                              | `fd_pipeline_runs (dag_id, run_id)`, <br/>`fd_reports (report_date)`, <br/>`fd_ops_state (control)`                                                                                                                                                                                                                |
| M4  | Caractériser l'état d'une file de lots                                                            | typer les lots du plus ancien au plus récent, arrêter au premier échec, marquer le lot `typed_at` ou `scored_at` dans la même transaction que le travail ; | chaque lot n'est traité qu'une fois                        | `backlog.drain`, <br/>`fd_stream_batches`                                                                                                                                                                                                                                                                  |
| M5  | Horodater en fonction de la plage d'exécution                                                     |                                                                                                                                                            | une relance du dag relit le même instant                   | `dag_daily`,<br/>`dag_train`, <br/>`dag_purge`                                                                                                                                                                                                                                                             |
| M6  | Identifier un contenu ou une recette par son empreinte                                            | même recette -> même jeu ; même empreinte -> même modèle                                                                                                   |                                                            | datasets (`build_or_reuse`), <br/>models (`register_model`)                                                                                                                                                                                                                                                |
| M7  | Refuser explicitement un second passage                                                           |                                                                                                                                                            |                                                            | `raw.refuse_second_load` <br/>(historique déjà chargé), <br/>`features.apply_batch` <br/>(lot plus ancien que le dernier typé)                                                                                                                                                                             |
| M8  | Notifier *au moins une fois* | envoyer avant d'enregistrer l'envoi | un échec fait renvoyer, jamais oublier | notifications à l'analyste,<br/>transitions d'exploitation,<br/>signal de vie |

---

#### 1.D.2. Tâche par tâche
<!-- Covers: B32-EC5-04. -->

**Lecture des colonnes.** *Écrit* : ce que la tâche modifie. *Relance* : l'état après une relance, comparé à une exécution unique. *Deux à la fois* : ce qui arriverait si deux exécutions écrivaient en même temps.

##### 1.D.2.1. `dag_ingest` (chaque minute)

| Tâche                    | Écrit                               | Relance                                                                                                                                                                                                  | Concurrence                                                                                                                                                                                                                                                                                                                                       |
| ------------------------ | ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `poll`                   | zone brute, journal, file des lots  | même lot (M1) : rien d'écrit. Si la première tentative avait écrit, les transactions reçues entre-temps attendent l'exécution suivante, qui repart de la dernière transaction stockée : rien n'est perdu | **même exécution** : la contrainte de la zone brute fait échouer l'une des deux (M2, montré par `check_concurrency`). **Deux exécutions différentes** : même `since`, donc les mêmes transactions dans deux lots bruts ; aucun doublon plus loin (M2 sur `txn_id`), et le contrôle `volume_invariant` signale le second lot, vide en transactions |
| `validate`               | quarantaine                         | même quarantaine (M2)                                                                                                                                                                                    | idem (M2)                                                                                                                                                                                                                                                                                                                                         |
| `type_and_feature`       | transactions, variables, `typed_at` | les lots déjà typés sont sortis de la file ; le lot interrompu est repris en entier, sa transaction ayant été annulée (M4)                                                                               | aucune transaction en double (M2) ; les variables sont recalculées à l'identique                                                                                                                                                                                                                                                                  |
| `score_batch`            | scores, `scored_at`                 | les lots scorés sont sortis de la file (M4) ; un score déjà écrit n'est pas réécrit (M2)                                                                                                                 | aucun score en double (M2)                                                                                                                                                                                                                                                                                                                        |
| `raise_and_notify_fraud` | alertes, `notified_at`              | aucune alerte en double (M2) ; une alerte envoyée dont l'enregistrement a échoué est renvoyée (M8)                                                                                                       | **un message peut partir deux fois** (M8) ; le destinataire l'écarte par son `txn_id`                                                                                                                                                                                                                                                             |
| `close_run`              | journal                             | remplacé (M3)                                                                                                                                                                                            | remplacé (M3)                                                                                                                                                                                                                                                                                                                                     |

##### 1.D.2.2. `dag_ingest_verdicts` (chaque nuit)

| Tâche | Écrit | Relance | Deux à la fois |
| --- | --- | --- | --- |
| `write` | verdicts | seuls les verdicts manquants sont écrits, relus de la zone brute (M2) | aucun verdict en double (M2) |

##### 1.D.2.3. `dag_daily` (chaque matin)

| Tâche | Écrit | Relance | Deux à la fois |
| --- | --- | --- | --- |
| `wait_for_ingestion` | rien | sans effet | sans effet |
| `open_run`, `close_run` | journal | remplacé (M3) | remplacé (M3) |
| `produce` | document du jour, `fd_reports` | même fenêtre (M5), document et enregistrement remplacés (M3) ; même contenu tant que les données de la fenêtre n'ont pas changé, sinon leur version à jour, ce qui est voulu | un seul enregistrement (M3) ; le dernier document écrit l'emporte |

##### 1.D.2.4. `dag_train` (hebdomadaire)

| Tâche | Écrit | Relance | Deux à la fois |
| --- | --- | --- | --- |
| `resolve_cut_off`, `resolve_features`, `guard` | rien | même date de coupure (M5) | sans effet |
| `build_dataset` | jeu d'entraînement, `fd_datasets` | même recette, jeu réutilisé (M6) | un seul enregistrement (M2 sur l'empreinte de recette) |
| `fit_model` | modèle et manifeste, à côté du jeu | même ajustement (graine fixée), fichiers réécrits à l'identique | idem |
| `register_model` | registre *MLflow*, référence en base | même empreinte : aucune nouvelle version (M6) | **réserve** : la comparaison précède l'enregistrement, et le registre n'a pas de contrainte d'unicité ; deux exécutions simultanées enregistreraient deux versions du même modèle. Sans conséquence sur les scores (même modèle) ; écarté par `max_active_runs=1` |

##### 1.D.2.5. `dag_watch` (toutes les 5 minutes)

| Tâche | Écrit | Relance | Deux à la fois |
| --- | --- | --- | --- |
| `check` | rien | sans effet | sans effet |
| `raise_and_notify_ops` | état des contrôles | seul un changement par rapport à l'état enregistré est envoyé, et l'état n'est enregistré qu'après l'envoi (M3) : un envoi échoué est retenté à l'exécution suivante (M8) | **une transition peut être annoncée deux fois** (M8) |
| `signal_alive` | rien chez nous (appel de la sonde extérieure) | un signal de plus, sans effet | idem |

##### 1.D.2.6. `dag_purge` (hebdomadaire, le dimanche)

| Tâche                    | Écrit                                                            | Relance                                                                              | Deux à la fois                                                                                                                                                                          |
| ------------------------ | ---------------------------------------------------------------- | ------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `open_run`, `close_run`  | journal                                                          | remplacé (M3)                                                                        | remplacé (M3)                                                                                                                                                                           |
| `dry_run`, `check_share` | rien                                                             | sans effet                                                                           | sans effet                                                                                                                                                                              |
| `delete`                 | **suppression** des lots au-delà de la conservation, `fd_purges` | même limite (M5) ; un lot à moitié supprimé porte sa marque et la relance le termine | **à éviter** : deux purges se disputeraient les mêmes lots ; écarté par `max_active_runs=1`, et la tâche n'est jamais retentée automatiquement (une suppression doit montrer son échec) |

##### 1.D.2.7. `dag_load_history` (manuel, une fois)

| Tâche | Écrit | Relance | Deux à la fois |
| --- | --- | --- | --- |
| `preflight` | rien | refuse un second chargement (M7) ; le rejeu d'un lot existant passe par sa configuration (`batch_id`) | les deux refusent ou passent ensemble ; écarté par `max_active_runs=1` |
| `fetch_csv`, `write_raw` | zone brute | même lot (M1) ; en rejeu, la source n'est pas interrogée | contrainte de la zone brute (M2) |
| `validate` | quarantaine | idem (M2) | idem (M2) |
| `type_and_pseudonymize` | transactions | idem (M2) | idem (M2) |
| `backfill_features` | variables | recalculées à l'identique | idem |
| `write_ground_truth` | verdicts | idem (M2) | idem (M2) |
| `close_run` | journal, empreintes | remplacé (M3) ; les empreintes d'un rejeu se comparent à celles du chargement | remplacé (M3) |

##### 1.D.2.8. Gestes de l'opérateur

| Geste | Relance | Deux à la fois |
| --- | --- | --- |
| *Clear* d'une tâche de `dag_ingest` | les tableaux ci-dessus ; la file reprend seule | --- |
| `fd-manager set-aside` | un lot déjà écarté est refusé | un seul écart enregistré |

---

#### 1.D.3. Ce qui n'est pas idempotent, et pourquoi

| Cas | Pourquoi c'est accepté |
| --- | --- |
| Notifications à l'analyste et transitions d'exploitation : **au moins une fois** | « Exactement une fois » est impossible avec un canal extérieur : un envoi réussi dont l'enregistrement échoue doit être soit renvoyé, soit oublié. Oublier une alerte de fraude coûte plus cher que la recevoir deux fois ; `txn_id`, ou la transition, sert de clé de doublon |
| Signal de vie | Un appel de plus ne change rien : la sonde ne compte que le silence |
| `register_model` exécuté deux fois en même temps | Deux versions du même modèle, sans effet sur les scores ; la concurrence est écartée par `max_active_runs=1`. Une garde forte demanderait un verrou autour de l'enregistrement |
| `poll` exécuté par deux exécutions différentes en même temps | Aucune transaction en double, mais deux copies d'un même lot dans la zone brute, signalées par `volume_invariant` ; écarté par `max_active_runs=1`. La séparation de la récupération et du traitement (architecture cible, \[B32-D1\] §1.7) laisserait un seul récupérateur par source |
| Rapport relancé après l'arrivée de données | Le document est remplacé par sa version à jour : c'est le sens d'un rapport refait |

#### 1.D.4. Preuves
<!-- Covers: B32-EC5-05. -->

| Propriété | Preuve |
| --- | --- |
| Une relance de `dag_ingest` ne double rien et ne laisse aucun lot derrière | `test_stream_queue.py` : huit scénarios sur plusieurs exécutions, dont l'exécution rejouée ; démonstration du 18 décembre 2026 (*MLflow* arrêté, rattrapage sans geste) |
| Une relance retrouve le même lot ; deux DAG au même `run_id` ont deux lots | `test_raw.py` et l'identifiant dérivé de l'exécution (`raw.batch_id_for`) |
| Une exécution n'est jamais confondue avec celle d'un autre DAG | `test_run_key.py` : clé `(dag_id, run_id)` du journal, chaque écriture et chaque appel nomme le DAG, deux DAG au même `run_id` ferment deux lignes |
| Deux écritures simultanées d'une même ligne : la base en retient une | `tools/check_concurrency.py`, sur la base réelle, rien n'étant validé ; `test_check_concurrency.py` |
| Aucun doublon dans la couche exploitée | `stream_e2e.sql`, section 2 ; contrôle `volume_invariant` |
| Même jeu, même modèle | `test_datasets.py` (même recette, même empreinte) ; `register_model` (aucune version en double) |

#### 1.D.5. En une phrase

Chaque tâche peut être relancée sans doublon, parce que les identifiants viennent de l'exécution, nommée par son DAG et son `run_id`, et que les contraintes d'unicité de la base, et non des vérifications préalables, tranchent ; seules les notifications partent « au moins une fois », par choix, et les rares cas qui supposent une seule exécution à la fois sont garantis par l'orchestrateur.

---

#### Références
##### Livrables
- \[B32-D1\] [*Data Infrastructure Design*](fraud-2-project--d1-data-infrastructure.pdf)
