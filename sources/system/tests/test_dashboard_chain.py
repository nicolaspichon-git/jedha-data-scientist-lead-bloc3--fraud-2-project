"""B32-L3: the chain's speed on the operations page.

Block: B32.
Lot: B32-L3.
Competency: B32-C4.
Covers: B32-EC3-05, B32-EC4-03.

Durations per journalled DAG (median, p95, max of the successes), throughput
and end-to-end latency of the stream, from the payment to its notification.
The queries are read for what they promise; the view is fed rows as the cursor
returns them.
"""
from __future__ import annotations

import datetime as dt
import os
import re
import types
from pathlib import Path

os.environ.setdefault("POSTGRES_USER", "test_user")
os.environ.setdefault("POSTGRES_PASSWORD", "test_password")
os.environ.setdefault("POSTGRES_DB", "test_db")

from fraud import dashboard, report  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
SEP = "\u202f"          # report.format_count groups thousands with a narrow space


def _code(relative: str) -> str:
    """The SQL without its comments, so a word in a comment proves nothing."""
    text = (ROOT / "sql" / relative).read_text(encoding="utf-8")
    return "\n".join(line.split("--")[0] for line in text.splitlines())


def settings():
    return types.SimpleNamespace(alert_capacity_per_day=60,
                                 report_timezone="Europe/Paris")


DURATIONS = [{"dag_id": "dag_daily", "runs": 4, "failed": 0, "median_s": 9.2,
              "p95_s": 12.9, "max_s": 13.5, "last_s": 12.6,
              "last_ended_at": dt.datetime(2026, 12, 22, 5, 0, 15,
                                           tzinfo=dt.timezone.utc)},
             {"dag_id": "dag_ingest", "runs": 10_074, "failed": 7,
              "median_s": 11.8, "p95_s": 19.0, "max_s": 141.0,
              "last_s": None, "last_ended_at": None}]
FLOW = {"payments": 2_712, "peak_hour": 204,
        "stored": 2_712, "stored_median_s": 41.0, "stored_p95_s": 63.0,
        "scored": 2_710, "scored_median_s": 49.0, "scored_p95_s": 75.0,
        "raised": 31, "raised_median_s": 52.0, "raised_p95_s": 80.0,
        "notified": 29, "notified_median_s": 55.0, "notified_p95_s": 4_000.0}


def _fed(monkeypatch, durations=DURATIONS, flow=FLOW):
    asked = []

    def rows(conn, relative, params):
        asked.append((relative, params))
        return durations if relative == dashboard._DURATIONS_SQL else [flow]

    monkeypatch.setattr(report, "query_rows", rows)
    return asked


# --- the view ---------------------------------------------------------------------

def test_the_windows_are_a_week_for_durations_and_a_day_for_the_stream(monkeypatch):
    asked = _fed(monkeypatch)
    dashboard.chain_view(None, settings())
    assert (dashboard._DURATIONS_SQL, {"hours": 168}) in asked
    assert (dashboard._LATENCY_SQL, {"hours": 24}) in asked


def test_one_row_per_journalled_dag_with_its_percentiles(monkeypatch):
    _fed(monkeypatch)
    rows = dashboard.chain_view(None, settings())["durations"]
    assert [r["DAG"] for r in rows] == ["dag_daily", "dag_ingest"]
    # No maximum: a retried run counts from its first start to its last end,
    # and one Clear the next day reads as 24 hours (21 December 2026).
    assert rows[1] == {"DAG": "dag_ingest", "Exécutions": "10" + SEP + "074",
                       "En échec": "7", "Médiane": "12 s", "p95": "19 s",
                       "Dernière": "n/a", "Terminée le": "--"}



def test_the_last_success_stands_beside_the_percentiles(monkeypatch):
    """A daily DAG has seven runs a week, a weekly one a single run: the last
    one says more than a percentile (B32-L3)."""
    _fed(monkeypatch)
    row = dashboard.chain_view(None, settings())["durations"][0]
    assert row["Dernière"] == "13 s"
    assert row["Terminée le"].startswith("2026-12-22 06:00"), "in Paris"
    code = _code(dashboard._DURATIONS_SQL)
    assert "array_agg(duration_s ORDER BY started_at DESC)" in code


def test_the_latency_follows_the_payment_stage_by_stage(monkeypatch):
    _fed(monkeypatch)
    rows = dashboard.chain_view(None, settings())["latency"]
    assert [r["Étape"] for r in rows] == [label for label, _ in
                                         dashboard._LATENCY_STAGES]
    assert rows[0]["Médiane"] == "41 s" and rows[0]["Transactions"] == "2" + SEP + "712"
    assert rows[3]["p95"] == "1 h 06 min"


def test_the_throughput_is_the_day_its_mean_and_its_peak(monkeypatch):
    _fed(monkeypatch)
    figures = dict(dashboard.chain_view(None, settings())["throughput"])
    assert figures == {"Paiements (24 h)": "2" + SEP + "712",
                       "Par heure, en moyenne": "113",
                       "Heure la plus chargée": "204"}


def test_an_empty_window_reads_as_unknown_not_as_zero_seconds(monkeypatch):
    empty = {k: (0 if k in ("payments", "peak_hour", "stored", "scored",
                           "raised", "notified") else None) for k in FLOW}
    _fed(monkeypatch, durations=[], flow=empty)
    view = dashboard.chain_view(None, settings())
    assert view["durations"] == []
    assert {r["Médiane"] for r in view["latency"]} == {"n/a"}


def test_the_note_says_what_notified_measures(monkeypatch):
    _fed(monkeypatch)
    note = dashboard.chain_view(None, settings())["note"]
    assert "60 alertes par jour" in note and "dag_train" in note


def test_durations_read_as_an_operator_reads_them():
    assert dashboard._seconds(None) == "n/a"
    assert dashboard._seconds(6.04) == "6.0 s"
    assert dashboard._seconds(75) == "75 s"
    assert dashboard._seconds(141) == "2 min 21 s"
    assert dashboard._seconds(4_000) == "1 h 06 min"


# --- the queries ------------------------------------------------------------------

def test_the_durations_are_those_of_successes_over_the_journal():
    code = _code(dashboard._DURATIONS_SQL)
    assert "FROM fd_pipeline_runs" in code
    assert code.count("FILTER (WHERE state = 'success')") == 5
    assert "percentile_cont(0.95)" in code
    assert set(re.findall(r"%\((\w+)\)s", code)) == {"hours"}


def test_the_latency_is_the_stream_s_from_the_payment():
    code = _code(dashboard._LATENCY_SQL)
    assert "JOIN fd_stream_batches b ON b.batch_id = t.batch_id" in code
    assert "t.txn_ts >=" in code, "the window is the payment's"
    assert "min(scored_at)" in code, "the first score, whatever the model"
    for stage in ("ingested_at", "first_scored", "raised_at", "notified_at"):
        assert "%s - p.txn_ts" % stage in code
    assert set(re.findall(r"%\((\w+)\)s", code)) == {"hours"}


def test_the_dashboard_may_read_every_table_both_queries_touch():
    grants = _code("ddl/140_dashboard_role.sql")
    granted = grants[grants.index("GRANT SELECT ON fd_reports"):]
    granted = granted[:granted.index(";")]
    for table in ("fd_pipeline_runs", "fd_transactions", "fd_scores",
                  "fd_frauds", "fd_stream_batches"):
        assert table in granted, table


# --- the history, hour by hour (22 December 2026) ----------------------------------

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 22, 12, 30, tzinfo=UTC)
T0 = dt.datetime(2026, 12, 13, 23, 0, tzinfo=UTC)
HOURS = [dt.datetime(2026, 12, 22, h, tzinfo=UTC) for h in (9, 10)]
STREAM_ROWS = [{"hour": HOURS[0], "payments": 160, "stored_median_s": 33.0,
                "stored_p95_s": 60.0, "notified_median_s": None},
               {"hour": HOURS[1], "payments": 0, "stored_median_s": None,
                "stored_p95_s": None, "notified_median_s": None}]
RUN_ROWS = [{"hour": HOURS[0], "median_s": 12.0, "p95_s": 19.0, "set_aside": 2},
            {"hour": HOURS[1], "median_s": None, "p95_s": None, "set_aside": 1}]


def _history(monkeypatch, period="7 jours", stream=STREAM_ROWS):
    asked = {}

    def rows(conn, relative, params):
        asked[relative] = params
        return stream if relative == dashboard._STREAM_HISTORY_SQL else (
            RUN_ROWS if stream else [])

    monkeypatch.setattr(report, "query_rows", rows)
    declared = types.SimpleNamespace(report_timezone="Europe/Paris",
                                     stream_start=T0)
    return dashboard.history_view(None, declared, period, now=NOW), asked


def test_the_period_chosen_never_starts_before_the_stream(monkeypatch):
    for period, start in (("24 heures", NOW - dt.timedelta(hours=24)),
                          ("7 jours", NOW - dt.timedelta(days=7)),
                          ("Depuis le début du flux", T0)):
        _, asked = _history(monkeypatch, period)
        assert asked[dashboard._STREAM_HISTORY_SQL] == {"start": start}
        assert asked[dashboard._RUN_HISTORY_SQL] == {
            "start": start, "dag_id": "dag_ingest", "limit_s": 120}


def test_the_history_draws_volume_latency_and_durations(monkeypatch):
    view, _ = _history(monkeypatch)
    assert [title for title, _ in view["charts"]] == [
        "Volume des paiements", 
        "Latences à reception du paiement",
        "Durée d'exécution de `dag_ingest`"
    ]
    assert "3 exécution(s)" in view["note"] and "95 %" in view["note"]


def test_the_hours_are_the_declared_zones_whatever_the_browser(monkeypatch):
    view, _ = _history(monkeypatch)
    values = view["charts"][0][1]["data"]["values"]
    assert values[0] == {"Heure": "2026-12-22T10:00:00", "Paiements": 160}


def test_an_outage_and_a_normal_minute_share_a_logarithmic_axis(monkeypatch):
    view, _ = _history(monkeypatch)
    lines, target = view["charts"][1][1]["layer"]
    assert lines["encoding"]["y"]["scale"] == {"type": "log"}
    assert target["data"]["values"] == [{"Secondes": dashboard._LATENCY_TARGET_S}]
    empty = [v for v in lines["data"]["values"] if v["Heure"].endswith("11:00:00")]
    assert {v["Secondes"] for v in empty} == {None}, "a gap, never a zero"
    assert len(view["charts"][2][1]["layer"]) == 1, "no target on the durations"


def test_an_empty_history_draws_nothing(monkeypatch):
    view, _ = _history(monkeypatch, stream=[])
    assert view["charts"] == []


def test_the_run_limit_is_the_dags_own():
    dag = (ROOT / "airflow" / "dags" / "dag_ingest.py").read_text(encoding="utf-8")
    assert dashboard._INGEST_LIMIT_S == 120
    assert "dagrun_timeout=dt.timedelta(minutes=2)" in dag


def test_the_history_queries_leave_out_the_current_hour_and_the_scores():
    stream = _code(dashboard._STREAM_HISTORY_SQL)
    runs = _code(dashboard._RUN_HISTORY_SQL)
    for code in (stream, runs):
        assert "generate_series" in code and "date_trunc('hour', now())" in code
    assert "fd_scores" not in stream, "too slow over weeks on a cold cache"
    assert set(re.findall(r"%\((\w+)\)s", stream)) == {"start"}
    assert set(re.findall(r"%\((\w+)\)s", runs)) == {"start", "dag_id", "limit_s"}
