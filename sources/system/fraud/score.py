"""Scoring a transaction with the model the registry holds.

Block: B3.
Lot: B3-N4.
Competency: B32-C2, B32-C3.
Covers: B32-EE1-03, B32-EI2-03, B32-EC5-05.

What this module refuses to decide. Three things come from the model and never
from this code:

  the feature ORDER   read from the manifest of the loaded version, so that a
                      recipe without txn_hour scores correctly without a line
                      of this file changing;
  the THRESHOLD       read from the same manifest. governance.yml declares the
                      policy, the capacity and the cost of a false alert -- the
                      decisions -- and the value is the measurement that
                      follows from them. A threshold is only meaningful for the
                      score distribution of the model it was chosen on, and the
                      model is retrained every week;
  the VERSION         resolved from the registry at each call and written with
                      every scored transaction. Without that column, "which
                      model let this one through?" has no answer, and it is the
                      first question an incident asks.

Why the cache resolves the version every time. Reloading the model per call
would cost more than scoring, so the model is cached -- but a cache that never
looks would go on scoring with last week's model forever, silently. So the
version is resolved on every call (one registry call) and the model is reloaded
only when the version has changed. The cache key is the version itself.

How the manifest is trusted. It is read from disk, beside the dataset, which is
where registry.manifest writes it precisely so the chain survives a tracking
server that is down or wiped. Reading it is not taking it on faith: the features
and the threshold are cross-checked against the parameters MLflow logged for
that model version, and a disagreement refuses to score. One of the two has then
been edited, and scoring with either would be scoring with something nobody
chose.
"""
from __future__ import annotations

import dataclasses
import json
import logging
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path

from fraud import datasets, db, registry

__all__ = [
    "Scorer", "manifest_path", "load", "rows_to_score", "write", "as_rows",
]

# Internal, read by the unit tests, not exported:
#   _SCORE_SCALE, _CACHE, _read_manifest, _agrees_with_registry,
#   _latest_version, _cached_model, _forget

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_ROWS_SQL = "scoring/rows_to_score.sql"
_WRITE_SQL = "scoring/write_scores.sql"

# The scale of fd_scores.score and fd_scores.threshold, numeric(9,8).
#
# It is not cosmetic. fd_scores carries CHECK (flagged = (score >= threshold)),
# and the comparison happens twice: in Python on a float, then in PostgreSQL on
# the stored numeric. Measured: a raw score of 0.929999996 against a threshold
# of 0.93 is False in Python and True once rounded to eight decimals, so the
# CHECK fails, the INSERT fails, and a whole ingestion cycle rolls back because
# of one transaction four billionths below the line.
#
# The fix is to compare the value that will be stored, not the one before
# rounding. So the score is rounded here, once, and everything downstream --
# the comparison, the row, the constraint -- sees the same number.
_SCORE_SCALE = 8

# Keyed by (registered name, version): see the note above on why the version is
# part of the key rather than checked on a timer.
_CACHE: dict[tuple[str, str], "Scorer"] = {}

# The model on disk, one directory per version (B32-L4F). The in-memory cache
# above lives as long as the process, and every task of dag_ingest is a new
# process: until 18 December 2026 each run downloaded the model again THROUGH
# the MLflow server -- 12 s of a 19 s run, 1,440 times a day -- and the client
# left each download in a temporary directory of the scheduler's container.
# The server staging the file on its own disk is the write that failed on 17
# December (Errno 28). Now the version is downloaded once, beside the datasets
# under runtime/ (the instance's data volume), and read from there.
_MODELS_DIR = "models"
_COMPLETE = ".complete"          # written last: a directory without it is debris
_PARAMS = "params.json"          # the run's parameters, read once per version


@dataclass(frozen=True)
class Scorer:
    """A model version, and everything needed to use it accountably."""
    model: object
    features: tuple[str, ...]
    threshold: float
    model_version: str
    recipe_digest: str
    policy: str
    chosen_on: str

    def scores(self, frame) -> list[float]:
        """Probabilities of fraud, in the row order given.

        frame[list(self.features)] and not frame.values: the column ORDER is
        the model's, and a frame that happens to carry them in another order
        would score every row against the wrong features without raising.
        """
        missing = [name for name in self.features if name not in frame.columns]
        if missing:
            raise ValueError(
                "the rows to score lack %s, which recipe %s requires. The "
                "scoring query and the recipe have diverged."
                % (", ".join(missing), self.recipe_digest))
        return [float(value)
                for value in self.model.predict_proba(
                    frame[list(self.features)])[:, 1]]

    def flagged(self, score: float) -> bool:
        """At the threshold, inclusive -- the same comparison threshold.py made
        when it chose the value (score >= threshold). An exclusive test here
        would move the operating point by one grid step without saying so.

        The score is rounded to the stored scale first, so this answer and
        PostgreSQL's CHECK on the same row cannot differ. See _SCORE_SCALE.
        """
        return round(score, _SCORE_SCALE) >= self.threshold


def manifest_path(settings, version: str) -> Path:
    """Where the manifest of a recipe VERSION lives.

    The version and not the digest, and the parameter is named for it because
    the confusion is one line of code wide. datasets.Recipe.version() is the
    digest truncated to 12 characters, and that is what names the directory;
    digest() is the full 64-character sha256 and names nothing on disk. MLflow
    logs both -- dataset_version and recipe_digest -- and score.load() read the
    wrong one, so it looked for

        datasets/fraud_scoring/8813b096e2e4049cf3...c666/run.json

    under a directory called 8813b096e2e4. The message blamed a missing
    manifest and told the operator to retrain a recipe that was perfectly well
    trained.
    """
    return (Path(settings.datasets_root) / settings.dataset_family / version
            / registry.MANIFEST_FILE)


def _read_manifest(path: Path) -> dict:
    """The manifest, with the two fields scoring cannot do without."""
    if not path.is_file():
        siblings = sorted(p.name for p in path.parent.parent.iterdir()
                          if p.is_dir()) if path.parent.parent.is_dir() else []
        raise FileNotFoundError(
            "no %s at %s. The directory is named by the recipe VERSION -- "
            "datasets.Recipe.version(), the digest truncated to %d characters "
            "-- and never by the full digest; %r is %d characters long. "
            "Recipes present: %s. If the version is right, the model was "
            "registered without its manifest reaching the disk: rerun B3-S2 "
            "(.\\fd-manager.ps1 train)."
            % (registry.MANIFEST_FILE, path, datasets.VERSION_CHARS,
               path.parent.name, len(path.parent.name),
               ", ".join(siblings) or "aucune"))
    payload = json.loads(path.read_text(encoding="utf-8"))

    features = tuple(payload.get("dataset", {}).get("features") or ())
    if not features:
        raise ValueError("%s carries no feature list: there is no order to "
                         "score in" % path)

    chosen = payload.get("threshold") or {}
    if not chosen.get("value"):
        raise ValueError(
            "%s carries no threshold: B3-M6 did not choose one for this model, and "
            "this module will not substitute a default. 0.5 is the default of a "
            "library, and on the measured distribution it floods the analysts "
            "instead of alerting them. Set scoring.threshold_policy in "
            "governance.yml and retrain." % path)
    return payload


def _agrees_with_registry(payload: dict, params: dict) -> list[str]:
    """The disagreements between the manifest on disk and the logged run.

    An empty list means they describe the same thing. Compared rather than
    assumed: both are written by the same run, so they can only differ if one
    has been edited since, and then neither is authoritative.
    """
    problems = []
    features = ",".join(payload["dataset"]["features"])
    if params.get("features") and params["features"] != features:
        problems.append(
            "features: run.json says %r, MLflow logged %r"
            % (features, params["features"]))

    logged = params.get("threshold")
    value = payload["threshold"]["value"]
    if logged not in (None, "fixed") and abs(float(logged) - float(value)) > 1e-9:
        problems.append("threshold: run.json says %s, MLflow logged %s"
                        % (value, logged))

    digest = payload["dataset"]["recipe_digest"]
    if params.get("recipe_digest") and params["recipe_digest"] != digest:
        problems.append("recipe digest: run.json says %s, MLflow logged %s"
                        % (digest, params["recipe_digest"]))

    # The version too, and not only the digest: the version is what the
    # directory is named, so a disagreement there means the manifest that was
    # read is not the one this model version was trained with.
    recipe_version = payload["dataset"]["version"]
    if (params.get("dataset_version")
            and params["dataset_version"] != recipe_version):
        problems.append("dataset version: run.json says %s, MLflow logged %s"
                        % (recipe_version, params["dataset_version"]))
    return problems


def _latest_version(client, name: str = registry.REGISTERED_NAME):
    """The highest version of the registered model.

    search_model_versions rather than get_registered_model().latest_versions:
    the latter is deprecated and its meaning changed between MLflow 2 and 3,
    while a version number is an integer and the largest one is unambiguous.
    """
    versions = list(client.search_model_versions("name='%s'" % name))
    if not versions:
        raise LookupError(
            "no version of model %r in the registry: B3-S2 has not registered a "
            "model yet, or the tracking server is not the one it registered "
            "with. Check MLFLOW_TRACKING_URI, then .\\fd-manager.ps1 train." % name)
    return max(versions, key=lambda version: int(version.version))


def _model_cache_dir(settings, name: str, version) -> Path:
    """runtime/models/<name>/<version>, beside runtime/datasets."""
    return Path(settings.datasets_root).parent / _MODELS_DIR / name / str(version)


def _cached_model(settings, client, name: str, version) -> tuple[Path, dict]:
    """(local model directory, run parameters) of a version, downloaded once.

    The download is atomic: into a hidden temporary directory beside the final
    one, the marker written last, then renamed. A run cut by its timeout
    mid-download leaves debris that is never read, and the next run starts it
    again. Once a version is complete, the other versions are removed: one
    version at a time, as in memory.
    """
    import mlflow.artifacts

    target = _model_cache_dir(settings, name, version.version)
    marker = target / _COMPLETE
    if marker.exists():
        recorded = json.loads(marker.read_text(encoding="utf-8"))
        params = json.loads((target / _PARAMS).read_text(encoding="utf-8"))
        return target / recorded["model"], params

    target.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".%s-" % version.version,
                                    dir=target.parent))
    try:
        params = dict(client.get_run(version.run_id).data.params)
        local = Path(mlflow.artifacts.download_artifacts(
            artifact_uri="models:/%s/%s" % (name, version.version),
            dst_path=str(staging / "download")))
        (staging / _PARAMS).write_text(json.dumps(params, sort_keys=True),
                                       encoding="utf-8")
        (staging / _COMPLETE).write_text(json.dumps(
            {"model": str(local.relative_to(staging)),
             "version": str(version.version), "run_id": version.run_id}),
            encoding="utf-8")
        if target.exists():
            shutil.rmtree(target)
        staging.rename(target)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    for other in target.parent.iterdir():
        if other.name != target.name:
            shutil.rmtree(other, ignore_errors=True)
    log.info("modele %s version %s telecharge une fois dans %s",
             name, version.version, target)
    recorded = json.loads((target / _COMPLETE).read_text(encoding="utf-8"))
    return target / recorded["model"], params


def load(settings, tracking_uri: str | None = None,
         name: str = registry.REGISTERED_NAME) -> Scorer:
    """The current model version, loaded once and kept.

    One light call to the registry per run -- which version is current -- and
    everything else from disk (cached_model, B32-L4F). The registry stays the
    authority: a new version is noticed at the next run.

    Lot: B3-N4.
    Competency: B32-C3.
    Covers: B32-EE1-03, B32-EC5-05.
    """
    import mlflow
    import mlflow.sklearn

    if tracking_uri:
        mlflow.set_tracking_uri(tracking_uri)

    client = mlflow.MlflowClient()
    version = _latest_version(client, name)
    key = (name, str(version.version))
    if key in _CACHE:
        return _CACHE[key]

    model_dir, params = _cached_model(settings, client, name, version)
    # Two different things, and each is used for what it is. dataset_version is
    # the 12-character truncation that names the directory; recipe_digest is
    # the full sha256 that identifies the recipe and is cross-checked below.
    # Using the digest as a path is the defect of 2026-11-16.
    recipe_version = params.get("dataset_version")
    digest = params.get("recipe_digest")
    if not (recipe_version and digest):
        raise LookupError(
            "run %s of model version %s logged no %s, so its manifest cannot "
            "be found. It was not produced by this pipeline, and "
            "governance.yml declares model_registry_trust: own-pipeline-only."
            % (version.run_id, version.version,
               "dataset_version" if not recipe_version else "recipe_digest"))

    # From the bucket if this container lacks it (B32-L5K): downloaded once
    # per model version, then read from the local cache at every run.
    from fraud import storage
    path = manifest_path(settings, recipe_version)
    storage.store(settings, storage.DATASETS).fetch(path)
    payload = _read_manifest(path)
    problems = _agrees_with_registry(payload, params)
    if problems:
        raise ValueError(
            "the manifest on disk and the run logged in MLflow disagree about "
            "model version %s, so neither is authoritative: %s"
            % (version.version, "; ".join(problems)))

    chosen = payload["threshold"]
    # load_kwargs, not a bare call: MLflow 3 deserialises with skops, which
    # refuses a type it was not told to trust, and HistGradientBoosting's
    # TreePredictor is one of them. The parameter is discovered by signature --
    # its presence and its name vary by version, and governance.yml records the
    # condition the declaration rests on (model_registry_trust).
    scorer = Scorer(
        model=mlflow.sklearn.load_model(
            str(model_dir),
            **registry.load_kwargs(mlflow.sklearn.load_model)),
        features=tuple(payload["dataset"]["features"]),
        threshold=float(chosen["value"]),
        model_version=str(version.version),
        recipe_digest=digest,
        policy=str(chosen.get("policy") or "?"),
        chosen_on=str(chosen.get("chosen_on") or "?"))

    _CACHE.clear()          # one version at a time: an old one is never reused
    _CACHE[key] = scorer
    log.info("modele %s version %s, recette %s, seuil %.2f (%s, choisi sur %s)",
             name, scorer.model_version, digest, scorer.threshold,
             scorer.policy, scorer.chosen_on)
    return scorer


def _forget() -> None:
    """Drop the cached model. For the tests, and for a deliberate reload."""
    _CACHE.clear()


def rows_to_score(conn, batch_id):
    """The transactions of a batch, as a frame carrying the query's own names.

    The column names come from the cursor, never from a list in this module:
    the recipe chooses which of them to use and in which order, and a Python
    copy of the select list drifting from the SQL would reorder the features
    without raising.
    """
    import pandas as pd

    rows, names = db.query_file_columns(conn, _ROWS_SQL, batch_id=batch_id)
    return pd.DataFrame(rows, columns=names)


def write(conn, scored: list[dict]) -> int:
    """Persist the scores. Returns the number of rows written.

    executemany with the statement read once: four rows a minute today, but the
    same code serves a replay of a whole batch.
    """
    if not scored:
        return 0
    statement = db.sql_path(_WRITE_SQL).read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.executemany(statement, scored)
        return cursor.rowcount


def as_rows(frame, scores, scorer: Scorer) -> list[dict]:
    """One record per scored transaction, carrying its model version."""
    rows = []
    for txn_id, raw in zip(frame["txn_id"].tolist(), scores):
        score = round(float(raw), _SCORE_SCALE)
        rows.append({"txn_id": txn_id,
                     "score": score,
                     "threshold": scorer.threshold,
                     "model_version": scorer.model_version,
                     "recipe_digest": scorer.recipe_digest,
                     "flagged": scorer.flagged(score)})
    return rows


def _describe(scorer: Scorer) -> str:
    fields = dataclasses.asdict(scorer)
    fields.pop("model", None)
    return ", ".join("%s=%s" % item for item in sorted(fields.items()))
