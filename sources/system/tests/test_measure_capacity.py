"""The capacity check: its second implementation of the features, and its
reading of the notifier's rolling window.

Block: B32.
Lot: B32-L2B.
Competency: B32-C5.

The full run needs the model, the Parquet files and both CSVs, which only the
scheduler container holds; the tool proves its features against the
pipeline's own test.parquet there, before measuring anything. What is tested
here is the arithmetic that proof and that measurement rest on.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd
import pytest

MODULE = Path(__file__).resolve().parents[1] / "tools" / "measure_capacity.py"
spec = importlib.util.spec_from_file_location("measure_capacity", MODULE)
mc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mc)


def _rows(*rows):
    """(cc_num, timestamp, amount) -> the CSV's columns the features read."""
    return pd.DataFrame([
        {"cc_num": cc, "txn_ts": pd.Timestamp(ts, tz="UTC"), "amt": str(amt),
         "lat": "40.0", "long": "-75.0", "merch_lat": "40.1", "merch_long": "-75.1",
         "trans_num": "t%d" % i, "txn_id": "t%d" % i, "category": "misc"}
        for i, (cc, ts, amt) in enumerate(rows)])


def test_a_first_transaction_counts_zero_and_averages_nothing():
    out = mc._features(_rows(("A", "2020-01-01 10:00", 10.00)))
    assert out.loc[0, "f_tx_count"] == 0
    assert pd.isna(out.loc[0, "f_avg_amount"])


def test_the_bound_is_strict_and_a_tie_excludes_its_peer():
    """Ruling 2 of B3-L4: two payments of the same second do not see each
    other -- RANGE ... EXCLUDE GROUP, not ROWS."""
    out = mc._features(_rows(("A", "2020-01-01 10:00", 10.00),
                             ("A", "2020-01-01 11:00", 20.00),
                             ("A", "2020-01-01 11:00", 30.00),
                             ("A", "2020-01-01 12:00", 40.00))).set_index("txn_id")
    assert list(out.loc[["t1", "t2"], "f_tx_count"]) == [1, 1]
    assert list(out.loc[["t1", "t2"], "f_avg_amount"]) == [10.0, 10.0]
    assert out.loc["t3", "f_tx_count"] == 3
    assert out.loc["t3", "f_avg_amount"] == 20.0


def test_another_cardholder_does_not_enter_the_count():
    out = mc._features(_rows(("A", "2020-01-01 10:00", 10.00),
                             ("B", "2020-01-01 11:00", 99.00))).set_index("txn_id")
    assert out.loc["t1", "f_tx_count"] == 0


def test_the_average_rounds_half_away_from_zero_to_the_cent():
    """As PostgreSQL's round(numeric, 2): 10.005 -> 10.01, never 10.00."""
    out = mc._features(_rows(("A", "2020-01-01 10:00", 10.00),
                             ("A", "2020-01-01 10:01", 10.01),
                             ("A", "2020-01-01 10:02", 1.00))).set_index("txn_id")
    assert out.loc["t2", "f_avg_amount"] == 10.01


def test_hour_and_weekday_are_those_of_the_payment_in_utc():
    out = mc._features(_rows(("A", "2020-06-23 23:15", 5.00)))   # a Tuesday
    assert out.loc[0, "txn_hour"] == 23
    assert out.loc[0, "txn_weekday"] == 2


def test_a_single_differing_value_is_reported():
    built = mc._features(_rows(("A", "2020-01-01 10:00", 10.00)))
    reference = built[["txn_id", "amt", "category"]].copy()
    assert mc._disagreements(built, reference, ["amt", "category"]) == {}
    reference.loc[0, "amt"] = 10.02
    assert mc._disagreements(built, reference, ["amt", "category"]) == {"amt": 1}


def _alerts(*times):
    return [pd.Timestamp(t, tz="UTC") for t in times]


def test_the_rolling_window_sees_what_two_calendar_days_hide():
    """60 at 23:50 and 60 more at 00:10 make two days of 60 and one window of
    120 -- the reason the notifier's window rolls."""
    times = (_alerts(*["2020-07-01 23:50"] * 3) + _alerts(*["2020-07-02 00:10"] * 3))
    stream = pd.DataFrame({"txn_ts": times, "score": 1.0, "label": False})
    assert mc._busiest_24h(stream, 0.5) == 6
    assert mc._daily(stream, 0.5)["alerts"].max() == 3


def test_an_alert_over_the_ceiling_waits_for_the_window_to_free():
    times = _alerts("2020-07-01 10:00", "2020-07-01 11:00", "2020-07-01 12:00")
    late, longest = mc._delayed(times, ceiling=2)
    assert late == 1
    assert longest == pytest.approx(22.0)        # sent at 10:00 the next day


def test_nothing_waits_under_the_ceiling():
    assert mc._delayed(_alerts("2020-07-01 10:00", "2020-07-02 11:00"), 1) == (0, 0.0)


def test_each_declared_figure_is_a_criterion():
    row = {"mean": 45.1, "p90": 68.0, "max": 83, "rolling_24h": 97, "late": (19, 7.1)}
    found = {name: ok for name, _, _, ok in
             mc._verdicts(row, {"mean": 50, "p90": 70, "max": 90})}
    assert found["moyenne des alertes par jour"]
    assert found["jour le plus charge"]
    assert not found["24 h glissantes les plus chargees (plafond du notificateur)"]
    assert not found["alertes retardees par le notificateur"]


def test_the_tool_reads_the_threshold_and_does_not_choose_it():
    source = MODULE.read_text(encoding="utf-8")
    assert 'threshold = float(payload["threshold"]["value"])' in source
    assert "th.choose" not in source
