"""B3-S2 -- training the fraud scoring model. Weekly.

Block: B3.
Lot: B3-M7.
Competency: B32-C3.
Covers: B32-EI1-01, B32-EC3-01, B32-EC3-02.

B3-M1 to B3-M8: the guard, the cut-off and recipe, the dataset with its temporal
split, the fit with its report on the test set, the threshold chosen off the test set,
the registration in MLflow, and the manifest that keeps the chain readable even
if the tracking server is gone.

The cut-off comes from the run, never now(). A scheduled run takes
data_interval_end, a run triggered by hand its logical_date -- both stored on
the dag_run, so clearing a task and re-running it reads the same instant. With
now(), re-running this DAG for a past week would build a different dataset
from the one it had produced, and the model-to-dataset traceability would
become a lie.

Not clamped when the stream is a source (B32-L2B, datasets.include_stream).
The cut-off used to be clamped to the labelling horizon (2020-06-21 on
fraudTrain): the recipe then never changed and the weekly run refitted on
identical rows. With the stream admitted, its verdicts are real up to the
cut-off, and the horizon bounds the HISTORICAL rows only, inside
sql/datasets/training_set.sql. Without it, the clamp stays.

A new model version only for a new model (B32-L2B). register_model compares
the fit's fingerprint -- rows, columns, seed, threshold -- with the highest
registered version, and registers nothing when they are equal: a week without
a new verdict no longer leaves a duplicate in the registry.
"""
from __future__ import annotations

import logging

import pendulum
from airflow.decorators import dag, task

__all__ = ["train_model"]

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_DAG_ID = "dag_train"


@dag(
    dag_id=_DAG_ID,
    description="B3-S2: weekly training of the fraud scoring model",
    schedule="0 3 * * 1",               # Monday, 03:00 -- a distinct cadence (B32-EI1-01)
    start_date=pendulum.datetime(2026, 1, 5, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    tags=["B3-S2", "BC03", "B32-C2", "B32-C3", "B32-C5"],
    default_args={"retries": 0},
)
def train_model():

    @task
    def resolve_cut_off() -> str:
        """The cut-off of this run, from the interval and never from the clock.

        Lot: B3-M2.
        Competency: B32-C5.
        Covers: B32-EI5-01, B32-EC5-04.
        """
        from airflow.operators.python import get_current_context

        from fraud import config

        context = get_current_context()
        settings = config.load()

        run = context["dag_run"]
        override = (run.conf or {}).get("cut_off")
        if override:
            cut_off = pendulum.parse(override)
            log.info("cut-off given in --conf: %s", cut_off)
        elif run.run_type in ("scheduled", "backfill"):
            cut_off = context["data_interval_end"]
            log.info("cut-off from data_interval_end: %s (run %s)",
                     cut_off, run.run_type)
        else:
            # BY HAND: the instant the run was created. data_interval_end would
            # be the end of the last weekly interval, before the verdicts that
            # made someone ask for this run (aia-ml4fd, 2026-11-20).
            cut_off = context["logical_date"]
            log.info("cut-off from logical_date: %s (run %s)", cut_off, run.run_type)

        horizon = settings.label_horizon
        if settings.include_stream:
            log.info("cut-off %s kept: the stream is a training source "
                     "(datasets.include_stream); the horizon %s bounds the "
                     "historical rows only, in sql/datasets/training_set.sql",
                     cut_off.isoformat(), horizon.isoformat())
        elif cut_off > horizon:
            log.warning(
                "cut-off %s is past the labelling horizon %s: clamped to the "
                "horizon. Past it the rows carry is_fraud = 0 because nobody "
                "labelled them, not because they are not fraud.",
                cut_off.isoformat(), horizon.isoformat())
            cut_off = horizon

        return cut_off.isoformat()

    @task
    def resolve_features() -> list:
        """The feature list of this run, from --conf and never from an edit.

        Why this is a parameter of a run. B3-N4 measured that txn_hour and
        txn_weekday mean the hour of the payment at training time and the hour
        of OUR CALL on the stream -- independent of the label by construction
        there -- and that the clock costs 0.155 of recall, 32 frauds out of 205.
        Deciding whether to drop them requires a model trained without them.

        Editing datasets.FEATURES would produce that model and, in the same
        move, make the recipe IN SERVICE unrebuildable: its digest is computed
        from the feature list, so the constant and the registered model would no
        longer agree. The digest exists precisely to let two recipes coexist, so
        the amputation travels in --conf and both stay reachable.

            .\fd-manager.ps1 train -Drop txn_hour,txn_weekday

        Lot: B3-N4.
        Competency: B32-C1, B32-C5.
        Covers: B32-EC2-01, B32-EC5-04, B32-EI2-03.
        """
        from airflow.operators.python import get_current_context

        from fraud import config, datasets

        context = get_current_context()
        settings = config.load()
        override = (context["dag_run"].conf or {}).get("drop_features")

        if override is None:
            # The declared decision, and the default. governance.yml records
            # that the model does not use txn_hour or txn_weekday, with the
            # paired comparison that decided it. The weekly run therefore needs
            # no argument: the decision must not depend on somebody
            # remembering a flag.
            dropped = settings.drop_features
            source = "governance.yml"
        elif str(override).strip().lower() in ("", "none", "aucun"):
            # The escape hatch, and the reason the 7-feature recipe stays
            # rebuildable: --conf can only REMOVE columns, never add them back,
            # so without this there would be no way to reach the full recipe
            # once governance declares a removal.
            dropped = ()
            source = "--conf, explicitement aucune"
        else:
            dropped = override
            source = "--conf"

        features = datasets.without(dropped)
        removed = [name for name in datasets.FEATURES if name not in features]
        if removed:
            log.info("recette AMPUTEE de %s, selon %s. Empreinte distincte, "
                     "donc toute autre recette reste reconstructible.",
                     ", ".join(removed), source)
        else:
            log.info(
                "recette COMPLETE (%s) : txn_hour et txn_weekday compris. Le "
                "producteur sert l'heure du paiement (B32-L1) ; mesure du 9 "
                "decembre 2026 : +22 fraudes sur 838 face a la recette sans "
                "elles, p = 0.002 (governance.yml, scoring.drop_features).",
                source)
        log.info("features de ce passage (%d) : %s",
                 len(features), ", ".join(features))
        return list(features)

    @task
    def guard(cut_off: str) -> dict:
        """Refuse to train on a window that is unhealthy or unlabelled.

        The window inspected is the test period: a missing label or a down
        ingestion there distorts the published metrics most directly, and the
        horizon check covers the whole span anyway.

        Lot: B3-M1.
        Competency: B32-C3, B32-C5.
        Covers: B32-EC3-02, B32-EC4-03.
        """
        import datetime as _dt

        from fraud import config, datasets, db, guard as g

        settings = config.load()
        moment = _dt.datetime.fromisoformat(cut_off)
        train_end, test_end = datasets.parse_split_rule(settings.split_rule)

        with db.connect("fd_report") as conn:
            report = g.assert_window_healthy(
                conn, train_end, test_end, moment, settings.label_horizon,
                settings.min_positives, settings.verdict_delay(),
                settings.include_stream)
        return report.as_log()

    @task
    def build_dataset(cut_off: str, features: list, _report: dict) -> dict:
        """Build the dataset, or find the one this recipe already produced.

        Lot: B3-M3, B3-M4.
        Competency: B32-C1, B32-C2, B32-C5.
        Covers: B32-EC2-01, B32-EC5-04, B32-EI2-03.
        """
        import datetime as _dt

        from fraud import build, config, datasets, db

        settings = config.load()
        recipe = datasets.Recipe(
            family=settings.dataset_family,
            schema_version=settings.dataset_schema_version,
            cut_off=_dt.datetime.fromisoformat(cut_off),
            # From resolve_features, never from the constant: the two tasks must
            # build the same recipe or fit_model would look for a dataset under
            # a digest build_dataset never wrote.
            features=tuple(features),
            split_rule=settings.split_rule,
            include_stream=settings.include_stream)

        log.info("recipe %s -> version %s", recipe.digest()[:16], recipe.version())
        log.info("features: %s", ", ".join(recipe.features))

        from fraud import storage
        with db.connect("fd_ingest") as conn:
            result = build.build_or_reuse(
                conn, recipe, settings.datasets_root, settings.label_horizon,
                store=storage.store(settings, storage.DATASETS))

        log.info("dataset %s: train=%s (%s pos) test=%s (%s pos) reused=%s",
                 result["version"], result.get("n_train"),
                 result.get("n_train_pos"), result.get("n_test"),
                 result.get("n_test_pos"), result["reused"])
        log.info("base rates: train=%.4f %% test=%.4f %% -- a precision figure "
                 "cannot be read without them",
                 100 * float(result["base_rate_train"]),
                 100 * float(result["base_rate_test"]))
        return {k: str(v) for k, v in result.items()}

    @task
    def fit_model(cut_off: str, features: list, dataset: dict) -> dict:
        """Fit on the dataset, and report what may be reported.

        Lot: B3-M5.
        Competency: B32-C2, B32-C5.
        Covers: B32-EE2-03, B32-EI2-03.
        """
        import datetime as _dt
        from pathlib import Path

        from fraud import config, datasets, registry, train

        settings = config.load()
        recipe = datasets.Recipe(
            family=settings.dataset_family,
            schema_version=settings.dataset_schema_version,
            cut_off=_dt.datetime.fromisoformat(cut_off),
            # From resolve_features, never from the constant: the two tasks must
            # build the same recipe or fit_model would look for a dataset under
            # a digest build_dataset never wrote.
            features=tuple(features),
            split_rule=settings.split_rule,
            include_stream=settings.include_stream)
        from fraud import storage
        store = storage.store(settings, storage.DATASETS)
        train_path, test_path = recipe.paths(settings.datasets_root)
        # The Parquet files from the bucket if this container lacks them
        # (B32-L5K): build_dataset may have run in another one.
        store.fetch(train_path.parent)
        if not (train_path.is_file() and test_path.is_file()):
            raise FileNotFoundError(
                "the dataset of recipe %s is registered but its Parquet files "
                "are missing: %s" % (recipe.version(), train_path.parent))

        model, evaluation, choice = train.fit_and_evaluate(
            train_path, test_path, settings.decision_threshold,
            rule=settings.rule_baseline(),
            policy=settings.threshold_policy,
            capacity=settings.threshold_alerts_per_day,
            cost_false_alert=settings.cost_false_alert,
            validation_share=settings.validation_share,
            txn_per_day=settings.expected_txn_per_day,
            features=recipe.features)

        # Printed whole, in one block, so the log of a run holds the figures and
        # not a pointer to them.
        log.info("rapport d'entrainement, jeu %s\n%s",
                 recipe.version(), train.render_report(evaluation))
        if choice is not None and choice.warning:
            log.warning("seuil : %s", choice.warning)

        directory = Path(train_path).parent
        path = train.save_model(model, directory)

        # Written beside the dataset, not only to MLflow: the chain from a model
        # back to its rows must survive a tracking server that is down, moved or
        # wiped (B3-M8).
        report = train.render_report(evaluation)
        payload = registry.manifest(recipe, evaluation, choice, path)
        # What makes this fit this model (B32-L2B): register_model compares it
        # with the registered one and adds no duplicate version.
        content = registry.content_digest(train_path, test_path)
        payload["dataset"]["content_digest"] = content
        payload["model"]["fingerprint"] = registry.fingerprint(payload, content)
        if dataset.get("n_train_stream") not in (None, "None", ""):
            payload["counts"]["n_train_stream"] = int(dataset["n_train_stream"])
        registry.write_manifest(payload, directory)
        # The same figures in the database (B3-S6/B3-R10), from the same payload: the
        # morning report and the dashboard compare against them without
        # reading the datasets directory.
        from fraud import db
        with db.connect("fd_ingest") as conn:
            registry.record_reference(conn, payload)
        registry.write_lock(registry.resolved_packages(), directory)
        (directory / "rapport.txt").write_text(report, encoding="utf-8")
        # The whole directory to the bucket (B32-L5K): model, manifest, lock and
        # report beside the Parquet files. Scoring reads run.json from there.
        store.publish(directory)
        if evaluation.lift < 2.0:
            log.warning(
                "gain de x%.1f seulement sur le modele trivial : le modele "
                "n'a presque rien appris, quelle que soit son exactitude.",
                evaluation.lift)
        if evaluation.frauds_caught_over_rule <= 0:
            log.warning(
                "le modele ne prend AUCUNE fraude de plus qu'une regle a deux "
                "conditions (%s). Battre le modele trivial ne prouve rien ici : "
                "deux features portent l'essentiel du signal.",
                evaluation.rule_description)
        return {"version": recipe.version(), "model_path": str(path),
                "directory": str(directory),
                "threshold": "%.2f" % evaluation.threshold,
                "threshold_policy": choice.policy if choice else "fixed",
                "pr_auc": "%.4f" % evaluation.average_precision,
                "lift": "%.1f" % evaluation.lift,
                "recall": "%.4f" % evaluation.recall,
                "precision": "%.4f" % evaluation.precision,
                "base_rate_test": "%.6f" % evaluation.base_rate_test}

    @task
    def register_model(cut_off: str, fitted: dict) -> dict:
        """Log the run in MLflow and register the model.

        The model is RELOADED from disk rather than carried across the task
        boundary: that way a tracking server that is down loses the
        registration, not the fit -- and the manifest written next to the model
        still carries the whole chain.

        Lot: B3-M7.
        Competency: B32-C1, B32-C3, B32-C4.
        Covers: B32-EE1-03, B32-EI1-01.
        """
        import json
        import os
        from pathlib import Path

        import joblib

        from fraud import registry, train

        directory = Path(fitted["directory"])
        payload = json.loads(
            (directory / registry.MANIFEST_FILE).read_text(encoding="utf-8"))
        model = joblib.load(directory / train.MODEL_FILE)
        report = (directory / "rapport.txt").read_text(encoding="utf-8")
        lock = (directory / registry.FREEZE_FILE).read_text(encoding="utf-8")

        # No duplicate version (B32-L2B). Same rows, same columns, same seed,
        # same threshold: the fit is the model already in service, and a new
        # version would be a copy that the scorer then loads for nothing.
        uri = os.environ.get("MLFLOW_TRACKING_URI")
        mine = payload["model"].get("fingerprint", "")
        latest = registry.latest_fingerprint(uri)
        if mine and latest and latest[1] == mine:
            log.info("modele identique a la version %s enregistree (empreinte "
                     "%s) : aucune nouvelle version", latest[0], mine[:12])
            return {"run_id": "", "version": payload["dataset"]["version"],
                    "registered": "non, identique a la version %s" % latest[0]}

        run_id = registry.log_run(
            model, payload, report, lock, tracking_uri=uri)
        log.info("run MLflow %s ; modele enregistre sous %s",
                 run_id, registry.REGISTERED_NAME)
        return {"run_id": str(run_id),
                "version": payload["dataset"]["version"],
                "registered": "oui"}

    moment = resolve_cut_off()
    kept = resolve_features()
    register_model(
        moment,
        fit_model(moment, kept, build_dataset(moment, kept, guard(moment))))


train_model()
