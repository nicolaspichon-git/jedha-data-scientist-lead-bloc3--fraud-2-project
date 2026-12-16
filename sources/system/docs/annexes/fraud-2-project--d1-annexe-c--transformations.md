---
version: v01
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
  - fraud-2-project/data-infrastructure/design/transformation-rules
  - covers/B32-EC5-01
  - covers/B32-EC5-02
  - covers/B32-EC5-03
  - covers/B32-EE2-02
---

*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===
# 1. Data Infrastructure Design
## Appendices
### 1.C. Appendix C : Transformation Rules

> *Nicolas Pichon --- AIA RNCP 38777 / BC03-2 / D1 / Annexe C : Transformation Rules / v01 --- 2027/01/26.*
---

#### 1.C.0. Contexte

Ce document annexe spécifie chaque règle de transformation appliquée aux transactions entre la zone brute et la couche exploitée : validation, sort des lignes rejetées, typage, pseudonymisation, variables dérivées, verdicts et jeux d'entraînement. Le code implémente ces règles ; il ne les définit pas. La dernière section (§1.C.6) associe chaque règle au test qui la vérifie sur un cas connu et au contrôle qui la vérifie sur les données réelles.

Les deux sources de transactions sont validées par les mêmes règles. Ce qui les distingue est déclaré comme un *profil de source*, jamais déduit de l'absence d'un champ :

| Profil | Champs obligatoires | Horodatage de la transaction |
| --- | --- | --- |
| historique (`fraudTrain.csv`) | `trans_num`, `trans_date_trans_time`, `cc_num`, `merchant`, `category`, `amt`, `is_fraud` | `trans_date_trans_time`, heure murale `AAAA-MM-JJ hh:mm:ss`, lue en UTC |
| flux (contrat du §1.1.6 de \[B32-D1\]) | les mêmes, `current_time` remplaçant `trans_date_trans_time` | `current_time`, millisecondes epoch UTC |

*Hypothèse de fuseau.* La source historique ne porte pas de fuseau. Elle est lue en UTC : c'est la seule lecture compatible avec `unix_time`, qui partage exactement l'heure du jour (§1.C.1.4). Si la source était en heure locale, tous les horodatages seraient décalés du même écart, et rien d'autre ne changerait.

<div style="page-break-after: always;"></div>

#### 1.C.1. Validation
<!-- Covers: B32-EC5-01, B32-EC5-02, B32-EC5-03. -->

Une ligne est validée par deux classes de règles, distinguées dans la quarantaine (`reason_class`) : les règles de **champ**, qui examinent un champ isolé (*B32-EC5-01*), et les règles d'**enregistrement**, qui examinent la cohérence entre champs d'une même ligne (*B32-EC5-02*). Chaque motif est un code d'un vocabulaire fermé, afin d'être dénombrable.

##### 1.C.1.1. Règles de champ

| Code | Règle |
| --- | --- |
| `SCHEMA_MISSING_COLUMN` | un champ obligatoire du profil est absent de la ligne |
| `MISSING_MANDATORY` | un champ obligatoire est présent mais vide (espaces seuls compris) |
| `AMT_UNPARSABLE` | `amt` n'est pas un nombre décimal |
| `AMT_NEGATIVE` | `amt` est strictement négatif ; un montant nul est accepté |
| `AMT_IMPLAUSIBLE` | `amt` dépasse la borne déclarée `validation.max_amount` (50 000) ; le plus gros montant de la source est 28 948,90 |
| `TS_UNPARSABLE` | `trans_date_trans_time` (profil historique) n'est pas au format `AAAA-MM-JJ hh:mm:ss` |
| `LABEL_INVALID` | `is_fraud` n'est ni `0` ni `1` |
| `CC_NOT_NUMERIC` | `cc_num` contient autre chose que des chiffres |
| `COORD_UNPARSABLE` | une coordonnée renseignée (`lat`, `long`, `merch_lat`, `merch_long`) n'est pas un nombre |
| `COORD_OUT_OF_RANGE` | une latitude hors de \[−90 ; 90\] ou une longitude hors de \[−180 ; 180\] |
| `DUPLICATE_TXN_ID` | le `trans_num` a déjà été vu dans le même lot ; seule la première occurrence est retenue |

Les coordonnées ne sont pas obligatoires : une coordonnée vide n'est pas rejetée, elle rend la distance absente (§1.C.2).

##### 1.C.1.2. Règles d'enregistrement

| Code | Règle |
| --- | --- |
| `CC_LUHN_INVALID` | `cc_num`, numérique, ne satisfait pas la clé de Luhn |
| `DOB_AFTER_TXN` | la date de naissance `dob` est postérieure **ou égale** à la date de la transaction (comparaison de dates, sans heure) ; une `dob` illisible n'est pas contrôlée |
| `BEFORE_SINCE` | (flux) la `current_time` est antérieure ou égale au point de reprise demandé (`since`) : la ligne n'a pas été demandée, c'est vraisemblablement une ligne déjà reçue |
| `CLOCK_IMPLAUSIBLE` | (flux) la `current_time` dépasse l'heure de l'appel de plus que sa latence augmentée de la tolérance `realtime.clock_tolerance_seconds` (120 s) : une transaction venue du futur déplacerait le point de reprise au-delà de transactions pas encore dues |
| `TIME_COLUMNS_DIVERGE` | (historique) `trans_date_trans_time` et `unix_time` divergent ; **désactivée** sur cette source, l'écart y étant systématique (§1.C.1.4) |

##### 1.C.1.3. Sort d'une ligne rejetée (B32-EC5-03)

- Une ligne rejetée est **mise en quarantaine** (`fd_quarantine`), jamais corrigée : une ligne par motif, avec la classe, le code, un détail et la charge brute de la ligne.
- **Tous** les motifs d'une ligne sont enregistrés, pas seulement le premier.
- Le détail d'un motif ne reproduit jamais un numéro de carte entier (huit premiers caractères au plus).
- Les autres lignes du lot poursuivent leur traitement : un rejet n'arrête pas le lot.
- **Invariant de volume** : pour chaque exécution, lignes lues = transactions stockées + lignes en quarantaine (contrainte sur `fd_pipeline_runs`, contrôlé par `dag_watch`, annexe A P9).
- Une transaction déjà stockée (même `txn_id`) n'est pas réécrite : l'insertion l'ignore, sans la mettre en quarantaine, ce qui rend le rejeu sans effet.

##### 1.C.1.4. Défauts de source, mesurés et non rejetés

Un défaut partagé par plus de `validation.systematic_share` (99 %) des lignes est un défaut de la **source**, constaté une fois, et non un défaut de ligne :

- `unix_time` vaut `trans_date_trans_time` sept années civiles plus tôt, à la même heure, pour 100 % des lignes. La colonne est écartée ; la règle `TIME_COLUMNS_DIVERGE` resterait applicable à une source où l'écart serait sporadique.
- `cc_num` présente sept longueurs (11 à 19 chiffres), toutes valides au sens de Luhn : la longueur est relevée, jamais rejetée.

<div style="page-break-after: always;"></div>

#### 1.C.2. Typage, pseudonymisation et minimisation
<!-- Covers: B32-EE2-02. -->

Une ligne valide devient une transaction de `fd_transactions`, qui contient exactement les colonnes suivantes, et aucune autre :

| Colonne | Règle |
| --- | --- |
| `txn_id` | le `trans_num` reçu (suffixé du tour de rejeu sur le flux, §1.1.6 de \[B32-D1\]) |
| `txn_ts` | l'horodatage du profil, typé `timestamptz` (avec fuseau) ; un horodatage illisible est refusé |
| `client_key` | `HMAC-SHA256(poivre, cc_num)` tronqué à 128 bits (annexe B §1.D.2.1) ; un poivre de moins de 32 caractères ou un `cc_num` vide sont refusés |
| `merchant`, `category` | le texte reçu, sans espaces en bordure |
| `amt` | `numeric(12,2)`, jamais un flottant ; un montant à une décimale est complété (`12.5` → `12.50`), jamais arrondi |
| `merch_lat`, `merch_long` | décimaux à six chiffres après la virgule ; absents si non renseignés |
| `f_home_distance_km` | distance orthodromique (formule de haversine, rayon terrestre 6 371,0088 km) entre (`lat`, `long`) du porteur et le marchand, arrondie à deux décimales ; **absente, et non nulle**, si une des quatre coordonnées manque ou est illisible (annexe B §1.D.2.2) |

En conséquence, aucun champ identifiant (`cc_num`, nom, adresse, `lat` / `long`, `dob`, `job`, `gender`, `city_pop`…) ni l'étiquette `is_fraud` n'atteint la couche exploitée (annexe B §1.D.2.3).

#### 1.C.3. Variables d'historique du porteur
<!-- Covers: B32-EE2-02. -->

Pour une transaction de porteur `client_key` à l'instant `txn_ts` :

- `f_tx_count` : nombre de transactions du même porteur dont l'instant est **strictement** antérieur à `txn_ts` ;
- `f_avg_amount` : moyenne de leur montant, en `numeric(12,2)` arrondie à deux décimales.

Règles complémentaires :

1. *Borne stricte* : une transaction ne se compte jamais elle-même.
2. *Égalité d'instant* : deux transactions d'un même porteur au même instant s'excluent mutuellement.
3. *Population* : toutes les transactions stockées, tous lots confondus, sans fenêtre de temps (§1.1.6 de \[B32-D1\], remarque).
4. *Type* : décimal exact, jamais un flottant.
5. *Première transaction* : `f_tx_count = 0` et `f_avg_amount` absente (la moyenne d'un ensemble vide n'est pas 0).
6. *Un autre porteur* n'entre jamais dans le calcul.

La même définition est exprimée deux fois : ligne à ligne pour le flux (`fd_client_features`), par fenêtre pour le chargement historique (`features_window.sql`). Leur égalité est prouvée par une réconciliation sur un échantillon stratifié qui contient toutes les égalités d'instant et toutes les premières transactions (annexe A P3).

Le calcul ligne à ligne d'un lot est **refusé** si des transactions plus récentes que ce lot sont déjà stockées : leurs variables deviendraient fausses sans erreur. Le remède est un recalcul complet par fenêtre.

<div style="page-break-after: always;"></div>

#### 1.C.4. Verdicts

- L'étiquette `is_fraud` est séparée de la transaction et rangée dans `fd_ground_truth` (annexe A P2).
- Lecture : `1` / `0` (et leurs graphies `true` / `false`, `t` / `f`, `yes` / `no`, `y` / `n`, sans casse) ; toute autre valeur est **refusée, jamais devinée**.
- `label_ts = txn_ts + délai`, le délai étant celui que fixe le commutateur unique `verdicts.mode` (annexe B §1.D.4.3) ; un délai négatif ou un horodatage sans fuseau sont refusés.
- Une transaction a un verdict et un seul ; le verdict ne porte aucune identité.

#### 1.C.5. Jeux d'entraînement

- *Variables*, dans cet ordre, qui fait partie de l'identité du jeu : `amt`, `f_tx_count`, `f_avg_amount`, `f_home_distance_km`, `txn_hour`, `txn_weekday`, `category`. `txn_hour` et `txn_weekday` (1 = lundi … 7 = dimanche) sont tirés de `txn_ts` en UTC. Aucune variable n'est un champ identifiant ; l'étiquette n'est pas une variable.
- *Filtre de connaissance* : une transaction n'entre dans un jeu que si son verdict est connu à la date de coupure (`label_ts ≤ coupure`).
- *Horizon* : une coupure au-delà de `labels.horizon` (dernier verdict de fraude historique connu) est refusée.
- *Découpage* : uniquement temporel, `temporal:train<=J1,test<=J2`, avec J1 < J2, bornes exclusives à minuit UTC le lendemain ; les transactions du flux vont à l'entraînement, jamais au test.
- *Identité* : un jeu est identifié par l'empreinte SHA-256 de sa recette (variables ordonnées, coupure, règle de découpage, version de schéma, famille). La même recette donne toujours la même empreinte et retrouve le jeu déjà construit.

<div style="page-break-after: always;"></div>

#### 1.C.6. Vérification des règles

| Règle | Spécifiée en | Test sur cas connu | Vérification sur les données réelles |
| --- | --- | --- | --- |
| Champ obligatoire absent ou vide | §1.C.1.1 | `test_checks.py` : `test_an_empty_mandatory_field_is_rejected`, `test_a_missing_column_is_told_apart_from_an_empty_one` | quarantaine motivée ; taux de rejet surveillé par `dag_watch` |
| Montant illisible, négatif, au-delà de la borne | §1.C.1.1 | `test_an_unparsable_amount_is_rejected`, `test_a_negative_amount_is_rejected`, `test_an_amount_above_the_bound_is_rejected`, `test_the_largest_real_amount_is_accepted` | quarantaine motivée |
| Horodatage, étiquette, coordonnées, carte non numérique | §1.C.1.1 | `test_an_unparsable_timestamp_is_rejected`, `test_a_label_outside_zero_and_one_is_rejected`, `test_a_coordinate_out_of_range_is_rejected`, `test_an_unparsable_coordinate_is_rejected`, `test_a_non_numeric_cc_num_is_rejected` | quarantaine motivée |
| Doublon de `trans_num` | §1.C.1.1, §1.C.1.3 | `test_a_duplicate_transaction_id_is_rejected`, `test_stream.py` : `test_the_same_trans_num_twice_is_a_duplicate_under_the_since_contract` | `stream_e2e.sql` : aucun doublon |
| Clé de Luhn | §1.C.1.2 | `test_luhn_accepts_every_length_found_in_the_source`, `test_a_broken_checksum_is_rejected_as_a_record_defect` | quarantaine motivée |
| Naissance postérieure à la transaction | §1.C.1.2 | `test_a_birth_date_after_the_transaction_is_rejected` | quarantaine motivée |
| Horloge du flux (`BEFORE_SINCE`, `CLOCK_IMPLAUSIBLE`) | §1.C.1.2 | `test_stream.py` : `test_the_measured_818_second_gap_is_refused`, `test_a_timestamp_long_before_our_call_is_normal_under_since`, `test_an_implausible_clock_sends_the_reading_to_quarantine` | `stream_e2e.sql` : aucune quarantaine de ces deux motifs |
| Défaut de source systématique | §1.C.1.4 | `test_the_time_gap_is_not_rejected_by_default`, `test_a_uniform_gap_is_called_systematic`, `test_a_scattered_gap_is_called_sporadic` | — |
| Tous les motifs ; carte jamais en entier | §1.C.1.3 | `test_every_failure_is_reported_not_only_the_first`, `test_a_rejected_cc_num_is_never_logged_in_full` | — |
| Invariant de volume | §1.C.1.3 | `test_the_counters_close` | contrainte sur `fd_pipeline_runs`, `counters_close.sql`, contrôle `volume_invariant` de `dag_watch` |
| Montant décimal | §1.C.2 | `test_transform.py` : `test_the_amount_is_a_decimal_with_two_places`, `test_a_one_decimal_amount_is_widened_not_rounded`, `test_the_amount_is_never_a_float` | — |
| Horodatage avec fuseau | §1.C.0, §1.C.2 | `test_the_timestamp_is_timezone_aware`, `test_an_unreadable_timestamp_is_refused` | — |
| Pseudonymisation | §1.C.2 | `test_the_same_number_always_yields_the_same_key`, `test_two_numbers_yield_two_keys`, `test_changing_the_pepper_changes_every_key`, `test_the_key_is_128_bits_of_hexadecimal`, `test_a_short_pepper_is_refused` | — |
| Aucun champ identifiant en sortie | §1.C.2 | `test_no_identifying_field_comes_out_of_typing`, `test_gender_does_not_come_out_either`, `test_the_output_holds_exactly_the_schema_columns`, `test_the_cardholder_number_appears_nowhere_in_the_output` | schéma de `fd_transactions` |
| Distance domicile-marchand | §1.C.2 | `test_a_known_distance_is_computed_correctly`, `test_the_distance_from_a_point_to_itself_is_zero`, `test_the_distance_is_symmetric`, `test_a_missing_coordinate_gives_no_distance_rather_than_zero`, `test_typing_carries_the_distance_but_not_the_home` | — |
| Variables d'historique | §1.C.3 | `test_features_reconciliation.py` : `test_a_transaction_never_counts_itself`, `test_both_tied_rows_see_the_same_history`, `test_another_cardholder_does_not_enter_the_count`, `test_the_average_is_an_exact_decimal`, `test_a_first_transaction_counts_zero_and_averages_nothing` | **concordance lot / flux** : `reconcile_features.sql` sur quatre strates |
| Refus d'un lot qui n'est pas le plus récent | §1.C.3 | `test_the_condition_is_checked_not_documented`, `test_the_refusal_names_the_remedy` | strate « sans variables » de `reconcile_features.sql` |
| Verdicts | §1.C.4 | `test_truth.py` : `test_the_verdict_is_dated_after_the_transaction`, `test_a_negative_delay_is_refused`, `test_an_unreadable_label_is_refused_not_guessed`, `test_no_identity_reaches_the_verdict_table` | contrainte sur `fd_ground_truth` (`label_ts ≥ txn_ts`) |
| Étiquette absente de la transaction et des variables | §1.C.2, §1.C.5 | `test_leak.py` : `test_a_payload_carrying_the_label_yields_a_transaction_without_it`, `test_the_label_is_not_among_the_columns_fed_to_a_model` | schéma de `fd_transactions` |
| Jeux d'entraînement | §1.C.5 | `test_leak.py` : `test_the_training_set_filters_on_the_label_time_and_not_the_transaction` ; `test_datasets.py` : `test_a_cut_off_beyond_the_horizon_is_refused`, `test_a_temporal_rule_yields_exclusive_midnight_bounds`, `test_the_stream_goes_to_train_and_never_to_test`, `test_the_same_recipe_always_digests_the_same`, `test_no_feature_is_an_identifying_field` | registre `fd_datasets` (empreinte, coupure) |
| Ensemble des règles | toutes | `fd-manager check` (tous les tests) | `fd-manager accept` (`s1_acceptance.sql` … `s6_acceptance.sql`) |

<div style="page-break-after: always;"></div>

#### Références
##### Spécifications
- \[B32-D0\] [*Automatic Fraud Detection Project* Introduction](fraud-2-project--d0-requirements.pdf)
##### Livrables
- \[B32-D1\] [*Data Infrastructure Design*](fraud-2-project--d1-data-infrastructure.pdf)
##### Ressources
- \[R3\] [Fraudulent Payments full dataset](https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv)
- \[R4\] [Real-time fraud detection API](https://huggingface.co/spaces/sdacelo/real-time-fraud-detection)
