#!/usr/bin/env python3
"""The model in service, scored on the days the producer replays, held to the capacity.

Block: B32.
Lot: B32-L2B.
Competency: B32-C5.
Covers: B32-EI2-03.

THE QUESTION. governance.yml declares the analysts' capacity in three figures
-- 50 alerts a day on average, 70 at the 90th percentile, 90 at most -- and the
threshold is chosen on the validation slice, never on the stream. This tool
VERIFIES the choice: it scores every transaction of the replayed range (13
weeks of fraudTest from 2020-06-22, the producer's base range, B32-D1 section
1.1.6) with the model of a recipe, at its threshold, and reports the alerts a
day, the busiest rolling 24 hours, the frauds caught and missed.

It verifies, it does not choose. Those 91 days are the model's future. Reading
the threshold off them would tune it on its own evaluation, so this tool reads
the threshold from the recipe's manifest and only says whether the capacity
holds. --threshold exists to SHOW the curve around it, not to pick a point.

The features are recomputed here, vectorised, and that is a second
implementation of B3-L3/B3-L4 -- so it proves itself before it is used: the
recipe's own test.parquet, built by the pipeline from PostgreSQL, is rebuilt
here from the CSV and compared column by column. One differing value and the
tool stops, because a capacity measured on features the pipeline does not
produce would be a figure about another model.

Run from the scheduler container (it has the model's libraries):
    python3 /opt/project/tools/measure_capacity.py [--version <v>]
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

__all__ = ["main"]

# Internal, read by the unit tests, not exported:
#   _features, _disagreements, _daily, _busiest_24h, _delayed, _verdicts

log = logging.getLogger("measure_capacity")

# --- local constants ---------------------------------------------------------

_ROOT = Path(__file__).resolve().parents[1]
_EARTH_RADIUS_KM = 6371.0088          # fraud/transform.py, the same constant
_STREAM_START = "2020-06-22"          # the producer's S0 (B32-D1, section 1.1.6)
_STREAM_WEEKS = 13                    # the producer's base range
_REPORT_FILE = "capacite-flux.md"
_GRID = (0.30, 0.33, 0.35, 0.37, 0.40, 0.43, 0.45, 0.50, 0.55, 0.60)


# --- the features, as the pipeline defines them ------------------------------

def _read_source(path: Path):
    """A source CSV, with the identifiers kept as text."""
    import pandas as pd

    frame = pd.read_csv(path, index_col=0,
                        dtype={"amt": str, "cc_num": str, "trans_num": str})
    frame["txn_ts"] = pd.to_datetime(frame["trans_date_trans_time"]).dt.tz_localize("UTC")
    frame["txn_id"] = frame["trans_num"]
    return frame


def _features(frame):
    """The model's seven columns, computed as B3-L3 and B3-L4 compute them.

    amt to the cent; f_tx_count and f_avg_amount over the cardholder's EARLIER
    transactions, a tie excluding its peers (strict bound, RANGE ... EXCLUDE
    GROUP), the average rounded half away from zero to the cent and NULL on a
    first transaction; the haversine distance to the cent; hour and ISO weekday
    of txn_ts in UTC. The history is the whole frame: pass it every row the
    database would hold.
    """
    import numpy as np

    out = frame.copy()
    cents = np.rint(out["amt"].astype(float) * 100).astype("int64")
    out["_c"] = cents
    out["amt"] = cents / 100.0
    groups = (out.groupby(["cc_num", "txn_ts"])
              .agg(_n=("_c", "size"), _s=("_c", "sum")).reset_index()
              .sort_values(["cc_num", "txn_ts"]))
    groups["_pn"] = groups.groupby("cc_num")["_n"].cumsum() - groups["_n"]
    groups["_ps"] = groups.groupby("cc_num")["_s"].cumsum() - groups["_s"]
    out = out.merge(groups[["cc_num", "txn_ts", "_pn", "_ps"]],
                    on=["cc_num", "txn_ts"], how="left")
    out["f_tx_count"] = out["_pn"].astype("int64")
    mean_cents = out["_ps"] / out["_pn"].where(out["_pn"] > 0)
    out["f_avg_amount"] = np.sign(mean_cents) * np.floor(np.abs(mean_cents) + 0.5) / 100.0
    lat1, lon1, lat2, lon2 = (np.radians(out[c].astype(float))
                              for c in ("lat", "long", "merch_lat", "merch_long"))
    h = (np.sin((lat2 - lat1) / 2) ** 2
         + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2)
    km = 2 * _EARTH_RADIUS_KM * np.arcsin(np.sqrt(np.minimum(1.0, h)))
    out["f_home_distance_km"] = np.floor(km * 100 + 0.5) / 100.0
    out["txn_hour"] = out["txn_ts"].dt.hour.astype("int64")
    out["txn_weekday"] = (out["txn_ts"].dt.dayofweek + 1).astype("int64")
    return out.drop(columns=["_c", "_pn", "_ps"])


def _disagreements(built, reference, columns) -> dict:
    """Rows of `reference` (the recipe's Parquet) that `built` does not reproduce.

    Returns {column: count of differing rows}, plus "missing" for txn_ids the
    rebuild does not hold. Floats are compared to the cent, which is the
    precision every one of them is stored at.
    """
    import numpy as np

    merged = reference.merge(built, on="txn_id", how="left",
                             suffixes=("", "_built"), indicator=True)
    found = {"missing": int((merged["_merge"] != "both").sum())}
    merged = merged[merged["_merge"] == "both"]
    for name in columns:
        ours, theirs = merged[name + "_built"], merged[name]
        if name == "category":
            bad = ours.astype(str) != theirs.astype(str)
        else:
            a, b = ours.astype(float).to_numpy(), theirs.astype(float).to_numpy()
            bad = ~((np.isnan(a) & np.isnan(b)) | (np.abs(a - b) < 0.005))
        found[name] = int(bad.sum())
    return {k: v for k, v in found.items() if v}


# --- the measurement ------------------------------------------------------------

def _daily(stream, threshold: float):
    """Per calendar day (UTC): transactions, alerts, frauds, frauds caught."""
    flagged = stream["score"] >= threshold
    return (stream.assign(alerts=flagged, caught=flagged & stream["label"],
                          day=stream["txn_ts"].dt.date)
            .groupby("day")
            .agg(transactions=("label", "size"), alerts=("alerts", "sum"),
                 frauds=("label", "sum"), caught=("caught", "sum")))


def _busiest_24h(stream, threshold: float) -> int:
    """Alerts in the busiest ROLLING 24 hours -- the window the notifier
    enforces (sql/frauds/notified_last_day.sql), not a calendar day."""
    import pandas as pd

    times = stream.loc[stream["score"] >= threshold, "txn_ts"].sort_values()
    if times.empty:
        return 0
    ones = pd.Series(1, index=pd.DatetimeIndex(times))
    return int(ones.rolling("24h").sum().max())


def _delayed(times, ceiling: int) -> tuple[int, float]:
    """(alerts delayed, longest delay in hours) under the notifier's rule.

    The notifier (fraud/notify.py, every minute) sends a pending alert only
    while fewer than `ceiling` went out in the last 24 hours; the rest wait,
    oldest first. Replayed here minute by minute on the raise times, so the
    figure is what the analyst would see, not a count of busy windows.
    """
    import collections

    import pandas as pd

    times = sorted(times)
    if not times:
        return 0, 0.0
    minute, day = pd.Timedelta(minutes=1), pd.Timedelta(hours=24)
    sent, waiting = collections.deque(), collections.deque()
    late, longest, i = 0, 0.0, 0
    clock = times[0].floor("min")
    while i < len(times) or waiting:
        while i < len(times) and times[i] <= clock:
            waiting.append(times[i])
            i += 1
        while sent and sent[0] <= clock - day:
            sent.popleft()
        while waiting and len(sent) < ceiling:
            raised = waiting.popleft()
            sent.append(clock)
            hours = (clock - raised).total_seconds() / 3600
            if hours > 1 / 60:
                late += 1
                longest = max(longest, hours)
        if waiting:
            clock += minute
        elif i < len(times):
            clock = max(clock + minute, times[i].floor("min"))
    return late, longest


def _summary(stream, threshold: float, ceiling: int | None = None) -> dict:
    days = _daily(stream, threshold)
    alerts, frauds, caught = (int(days[c].sum()) for c in ("alerts", "frauds", "caught"))
    return {"threshold": threshold, "days": len(days),
            "mean": float(days["alerts"].mean()),
            "p90": float(days["alerts"].quantile(0.9)),
            "max": int(days["alerts"].max()),
            "rolling_24h": _busiest_24h(stream, threshold),
            "late": (_delayed(stream.loc[stream["score"] >= threshold, "txn_ts"],
                              ceiling) if ceiling else (0, 0.0)),
            "frauds": frauds, "caught": caught, "missed": frauds - caught,
            "recall": caught / frauds if frauds else 0.0,
            "precision": caught / alerts if alerts else 0.0}


def _verdicts(row: dict, capacity: dict) -> list[tuple[str, str, str, bool]]:
    """(criterion, expected, actual, ok) for the three declared figures."""
    return [
        ("moyenne des alertes par jour", "<= %d" % capacity["mean"],
         "%.1f" % row["mean"], row["mean"] <= capacity["mean"]),
        ("90e centile des alertes par jour", "<= %d" % capacity["p90"],
         "%.0f" % row["p90"], row["p90"] <= capacity["p90"]),
        ("jour le plus charge", "<= %d" % capacity["max"],
         "%d" % row["max"], row["max"] <= capacity["max"]),
        ("24 h glissantes les plus chargees (plafond du notificateur)",
         "<= %d" % capacity["max"], "%d" % row["rolling_24h"],
         row["rolling_24h"] <= capacity["max"]),
        ("alertes retardees par le notificateur", "0",
         "%d (au plus %.1f h)" % row["late"] if row["late"][0] else "0",
         row["late"][0] == 0),
    ]


def _render(version: str, row: dict, grid: list[dict], capacity: dict,
            minutes: float, window: str) -> str:
    def hours(alerts):
        return "%d h %02d" % divmod(round(alerts * minutes), 60)

    lines = [
        "# Capacite des analystes, verifiee sur le flux rejoue",
        "",
        "Recette `%s`, seuil **%.2f** (celui de son manifeste). %s : %d jours, "
        "%d fraudes. Le seuil a ete choisi sur la validation ; ces jours le "
        "VERIFIENT, ils ne l'ont pas choisi."
        % (version, row["threshold"], window, row["days"], row["frauds"]),
        "",
        "| Critere | Attendu | Mesure | Verdict |",
        "|---|---|---|---|",
    ]
    for name, expected, actual, ok in _verdicts(row, capacity):
        lines.append("| %s | %s | %s | %s |" % (name, expected, actual,
                                               "OK" if ok else "**DEPASSE**"))
    lines += [
        "",
        "- Fraudes prises : %d sur %d (rappel %.3f), precision %.3f, %d "
        "manquees." % (row["caught"], row["frauds"], row["recall"],
                      row["precision"], row["missed"]),
        "- Temps de revue a %g min par alerte : %s en moyenne, %s au 90e "
        "centile, %s le jour le plus charge."
        % (minutes, hours(row["mean"]), hours(row["p90"]), hours(row["max"])),
        "",
        "## Autour du seuil, pour lire le compromis (pas pour le choisir)",
        "",
        "| Seuil | Moyenne | 90e centile | Max | 24 h glissantes | Rappel | Manquees |",
        "|---|---|---|---|---|---|---|",
    ]
    for other in grid:
        lines.append("| %.2f | %.1f | %.0f | %d | %d | %.3f | %d |"
                     % (other["threshold"], other["mean"], other["p90"],
                        other["max"], other["rolling_24h"], other["recall"],
                        other["missed"]))
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--version", default=None,
                        help="recipe version, the 12-character directory under "
                             "datasets/ (default: the most recently written)")
    parser.add_argument("--stream-csv", default=None,
                        help="the corpus the producer replays "
                             "(default: .local_cache/fraudTest.csv)")
    parser.add_argument("--start", default=_STREAM_START)
    parser.add_argument("--weeks", type=int, default=_STREAM_WEEKS)
    args = parser.parse_args(argv)

    sys.path.insert(0, str(_ROOT))
    import joblib
    import pandas as pd

    from fraud import config

    settings = config.load()
    # The versions this container lacks, from the bucket (B32-L5K); a no-op
    # without a remote root.
    from fraud import storage
    storage.store(settings, storage.DATASETS).fetch(settings.dataset_family)
    family = Path(settings.datasets_root) / settings.dataset_family
    if args.version:
        folder = family / args.version
    else:
        written = [(json.loads((f / "run.json").read_text(encoding="utf-8"))
                    .get("written_at", ""), f)
                   for f in family.iterdir() if (f / "run.json").is_file()]
        if not written:
            log.error("aucune recette entrainee sous %s", family)
            return 1
        folder = max(written)[1]
    payload = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    columns = list(payload["dataset"]["features"])
    threshold = float(payload["threshold"]["value"])
    log.info("recette %s, %d features, seuil %.2f", folder.name, len(columns), threshold)

    cache = _ROOT / ".local_cache"
    history = _read_source(cache / settings.csv_url.rsplit("/", 1)[-1])
    stream = _read_source(Path(args.stream_csv) if args.stream_csv
                          else cache / "fraudTest.csv")
    start = pd.Timestamp(args.start, tz="UTC")
    end = start + pd.Timedelta(weeks=args.weeks)
    stream = stream[(stream["txn_ts"] >= start) & (stream["txn_ts"] < end)]

    # The proof first: the recipe's test set, rebuilt from the CSV alone.
    built = _features(history)
    reference = pd.read_parquet(folder / "test.parquet")
    wrong = _disagreements(built, reference, columns)
    if wrong:
        log.error("les features recalculees ici different de celles du pipeline "
                  "sur %s : la mesure porterait sur un autre modele. Arret.", wrong)
        return 1
    log.info("features verifiees : %d lignes du jeu de test reproduites a "
             "l'identique", len(reference))

    # The stream, with every earlier transaction as its history -- what
    # fd_transactions holds when the producer serves it.
    both = _features(pd.concat([history.assign(_stream=False),
                                stream.assign(_stream=True)], ignore_index=True))
    served = both[both["_stream"]].copy()
    categories = sorted(pd.read_parquet(folder / "train.parquet",
                                        columns=["category"])["category"].unique())
    for name in ("category",):
        served[name] = pd.Categorical(served[name], categories=categories)
    model = joblib.load(folder / _train_model_file())
    served["score"] = model.predict_proba(served[columns])[:, 1]
    served["label"] = served["is_fraud"].astype(int).astype(bool)

    capacity = {"mean": settings.alert_capacity_mean,
                "p90": settings.alert_capacity_p90,
                "max": settings.alert_capacity_per_day}
    row = _summary(served, threshold, capacity["max"])
    grid = [_summary(served, t) for t in sorted(set(_GRID) | {threshold})]
    window = "%s -> %s" % (start.date(), (end - pd.Timedelta(days=1)).date())
    report = _render(folder.name, row, grid, capacity,
                     settings.analyst_minutes_per_alert, window)
    (folder / _REPORT_FILE).write_text(report, encoding="utf-8")
    print()
    print(report)
    log.info("ecrit : %s", folder / _REPORT_FILE)
    failed = [name for name, _, _, ok in _verdicts(row, capacity) if not ok]
    if failed:
        log.error("capacite depassee : %s", ", ".join(failed))
        return 1
    return 0


def _train_model_file() -> str:
    from fraud import train
    return train.MODEL_FILE


if __name__ == "__main__":
    sys.exit(main())
