"""The `since` client of the producer: one call a run, every status handled.

Block: B32.
Lot: B32-L1B.
Competency: B32-C2, B32-C4.

No network: a scripted session answers. The bodies are built the way the
producer builds them -- DataFrame.to_json(orient="split"), returned as a str by
FastAPI and so encoded a second time (step-2/producer/src/transaction.py).
"""
from __future__ import annotations

import json
import time

import pytest

from fraud import config, stream

COLUMNS = ["cc_num", "merchant", "category", "amt", "first", "last", "gender",
           "street", "city", "state", "zip", "lat", "long", "city_pop", "job",
           "dob", "trans_num", "unix_time", "merch_lat", "merch_long",
           "is_fraud", "current_time"]
T0_MS = 1797206400000
WINDOW_S = 86400
LIMIT = 2000


def row(n: int, ms: int, card=4992346398065154184):
    return [card, "fraud_M", "shopping_net", 106.96, "A", "B", "M", "1 rue",
            "Oaks", "PA", 19456, 40.1, -75.4, 737, "Job", "1987-04-24",
            "tn%04d" % n, 1592800000 + n, 39.6, -76.1, 0, ms]


def body(rows, index=None, columns=COLUMNS):
    inner = {"columns": list(columns),
             "index": list(index) if index is not None
             else list(range(1000, 1000 + len(rows))),
             "data": [list(r) for r in rows]}
    return json.dumps(json.dumps(inner))


class Response:
    def __init__(self, status, text="", detail=None):
        self.status_code, self.text, self._detail = status, text, detail

    def json(self):
        if self._detail is None:
            raise ValueError("no json")
        return {"detail": self._detail}


class Session:
    """Answers a script of Responses; records the since of every call."""

    def __init__(self, *script):
        self.script, self.asked = list(script), []

    def get(self, url, params=None, headers=None, timeout=None):
        self.asked.append(params["since"])
        self.headers = getattr(self, "headers", []) + [dict(headers or {})]
        self.limits = getattr(self, "limits", []) + [params["limit"]]
        return self.script.pop(0)


def ok(*rows):
    return Response(200, body(rows))


# --- 200 ------------------------------------------------------------------

def test_every_row_of_the_response_becomes_a_reading():
    session = Session(ok(row(1, T0_MS + 10), row(2, T0_MS + 20),
                         row(3, T0_MS + 30)))
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session)
    assert fetch.ok and fetch.calls == 1 and fetch.gap is None
    assert [r.trans_num for r in fetch.readings] == ["tn0001", "tn0002",
                                                     "tn0003"]
    assert fetch.last_ms == T0_MS + 30
    assert session.asked == [T0_MS]


def test_an_empty_response_is_a_success_with_no_rows():
    """]since ; now] may hold nothing at night: that is not a failure."""
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT,
                               session=Session(ok()))
    assert fetch.ok and fetch.readings == () and fetch.last_ms is None


def test_the_since_is_sent_as_epoch_milliseconds():
    session = Session(ok())
    stream.fetch_since("http://x", T0_MS + 1, WINDOW_S, LIMIT, session=session)
    assert session.asked == [T0_MS + 1]


def test_each_row_keeps_its_own_index_and_current_time():
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=Session(
        Response(200, body([row(1, T0_MS + 5), row(2, T0_MS + 9)],
                           index=[7, 42]))))
    assert [(r.source_index, r.server_ms) for r in fetch.readings] == [
        ("7", T0_MS + 5), ("42", T0_MS + 9)]


def test_a_nineteen_digit_card_crosses_intact_in_a_multi_row_body():
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT,
                               session=Session(ok(row(1, T0_MS + 1))))
    assert fetch.readings[0].row["cc_num"] == "4992346398065154184"


def test_one_misaligned_row_refuses_the_whole_response():
    """Keeping the others would move since past a row that never reached the
    raw zone: it would be lost for good."""
    bad = row(2, T0_MS + 2)[:-3]
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=Session(
        Response(200, body([row(1, T0_MS + 1), bad]))))
    assert not fetch.ok and fetch.status == 200 and fetch.readings == ()
    assert "row 2" in fetch.error


def test_an_index_that_does_not_match_the_rows_is_refused():
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=Session(
        Response(200, body([row(1, T0_MS + 1)], index=[]))))
    assert not fetch.ok and "index" in fetch.error


def test_a_row_without_current_time_refuses_the_response():
    columns = COLUMNS[:-1]
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=Session(
        Response(200, body([row(1, 0)[:-1]], columns=columns))))
    assert not fetch.ok and "current_time" in fetch.error


def test_a_body_that_is_not_json_is_a_failure_not_a_crash():
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT,
                               session=Session(Response(200, "<html>")))
    assert not fetch.ok and "not JSON" in fetch.error


# --- 410 ------------------------------------------------------------------

def test_a_410_says_the_replay_is_over_and_is_not_retried():
    session = Session(Response(410, detail="the replay ended at ..."))
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session)
    assert fetch.exhausted and not fetch.ok and fetch.calls == 1
    assert len(session.asked) == 1
    assert "replay ended" in fetch.error


# --- 422 ------------------------------------------------------------------

def test_a_422_resumes_at_the_edge_and_reports_the_gap():
    now = T0_MS + 3 * 86_400_000
    session = Session(Response(422, detail="since is ..., older than"),
                      ok(row(1, now - 1000)))
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session,
                               now_ms=lambda: now)
    edge = now - 1000 * (WINDOW_S - stream._WINDOW_MARGIN_S)
    assert session.asked == [T0_MS, edge]
    assert fetch.ok and fetch.calls == 2 and fetch.since_ms == edge
    assert fetch.gap == (T0_MS, edge)
    assert len(fetch.readings) == 1


def test_the_edge_is_inside_the_window_by_the_margin():
    """Our clock is not the producer's: asking exactly at its edge could be
    refused again."""
    now = T0_MS + 3 * 86_400_000
    session = Session(Response(422), ok())
    stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session,
                       now_ms=lambda: now)
    assert now - session.asked[1] < WINDOW_S * 1000


def test_a_422_for_a_since_already_inside_our_window_is_not_moved():
    """The two clocks or the two windows disagree; moving since could only go
    backwards, so the fetch stops and says why."""
    now = T0_MS + 3600_000
    session = Session(Response(422))
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session,
                               now_ms=lambda: now)
    assert not fetch.ok and fetch.gap is None and len(session.asked) == 1
    assert "desaccord" in fetch.error


def test_a_second_422_is_a_failure_with_the_gap_still_reported():
    now = T0_MS + 3 * 86_400_000
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=Session(
        Response(422), Response(422)), now_ms=lambda: now)
    assert not fetch.ok and fetch.status == 422 and fetch.gap is not None


# --- 429 ------------------------------------------------------------------

def test_a_429_is_retried_at_once_from_the_same_since():
    session = Session(Response(429), ok(row(1, T0_MS + 1)))
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session)
    assert fetch.ok and fetch.calls == 2 and session.asked == [T0_MS, T0_MS]
    assert fetch.gap is None


def test_a_persistent_429_is_a_failure_and_nothing_is_lost():
    """The next run asks again from the same since."""
    session = Session(Response(429), Response(429))
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session)
    assert not fetch.ok and fetch.status == 429 and fetch.since_ms == T0_MS
    assert len(session.asked) == 2


# --- 5xx and silence --------------------------------------------------------

@pytest.mark.parametrize("status", [500, 502, 503])
def test_a_server_error_is_not_retried_in_the_run(status):
    session = Session(Response(status))
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session)
    assert not fetch.ok and fetch.status == status and fetch.calls == 1
    assert len(session.asked) == 1


def test_a_network_error_is_a_failure_not_a_crash():
    import requests

    class Down:
        def get(self, url, params=None, headers=None, timeout=None):
            raise requests.exceptions.ConnectionError("refused")

    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=Down())
    assert not fetch.ok and fetch.status is None
    assert "ConnectionError" in fetch.error


def test_a_call_that_never_answers_is_abandoned_within_the_budget():
    import requests

    class Hanging:
        def get(self, url, params=None, headers=None, timeout=None):
            time.sleep(3)
            raise requests.exceptions.ReadTimeout("read timed out")

    started = time.monotonic()
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, timeout=0.2,
                               session=Hanging(), budget_s=1.5)
    assert time.monotonic() - started < 3.0
    assert not fetch.ok and "abandonne" in fetch.error


def test_an_exhausted_budget_makes_no_call():
    session = Session()
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session,
                               budget_s=0.5)
    assert fetch.calls == 0 and session.asked == [] and not fetch.ok


# --- the window, declared ----------------------------------------------------

def test_the_declared_window_is_the_producers_default():
    """PRODUCER_MAX_WINDOW_SECONDS defaults to 86400 (D1, section 1.1.6)."""
    import os
    os.environ.setdefault("POSTGRES_USER", "u")
    os.environ.setdefault("POSTGRES_PASSWORD", "p")
    os.environ.setdefault("POSTGRES_DB", "d")
    assert config.load().resume_window_s == 86400


def test_a_window_with_no_room_for_an_edge_is_refused():
    with pytest.raises(ValueError, match="resume_window_seconds"):
        config._window(60)


# --- step 4: the validity of a row under the `since` contract -----------------

from fraud import checks  # noqa: E402

TOL = 120.0


def readings_of(*rows, since=T0_MS, our_ms=None, latency=0.5):
    our = our_ms if our_ms is not None else T0_MS + 3 * 86_400_000
    return stream._read_readings(body(rows), our, latency, since)


def codes(readings):
    _, items = stream.validate(list(readings), 50_000.0, TOL)
    return [[r.reason_code for r in rejects] for _, _, rejects in items]


def test_rows_days_older_than_the_call_are_normal_under_since():
    """The catch-up from T0 delivers days of them: the former lower bound
    (120 s before our call) would have quarantined the whole catch-up."""
    assert codes(readings_of(row(1, T0_MS + 1), row(2, T0_MS + 86_400_000))) == []


def test_a_row_at_or_before_since_is_refused():
    """]since ; now] excludes since: a row there was not asked for."""
    got = codes(readings_of(row(1, T0_MS), row(2, T0_MS - 5000),
                            row(3, T0_MS + 1)))
    assert got == [[checks._BEFORE_SINCE], [checks._BEFORE_SINCE]]


def test_a_row_from_the_future_is_refused():
    our = T0_MS + 86_400_000
    got = codes(readings_of(row(1, our + int(1000 * (TOL + 60))), our_ms=our))
    assert got == [[checks._CLOCK_IMPLAUSIBLE]]


def test_a_row_just_after_the_call_is_within_the_tolerance():
    """The producer's now is not ours: a few seconds ahead is clock skew."""
    our = T0_MS + 86_400_000
    assert codes(readings_of(row(1, our + 30_000), our_ms=our)) == []


def test_the_since_travels_into_the_raw_zone():
    reading = readings_of(row(1, T0_MS + 1))[0]
    assert reading.as_payload()["since_ms"] == T0_MS


def test_the_raw_door_applies_the_since_bound_too():
    """Two doors, one rule: validate_raw reads the since from the envelope."""
    readings = readings_of(row(1, T0_MS - 1), row(2, T0_MS + 1))
    envelopes = [(n, r.as_payload()) for n, r in enumerate(readings, start=1)]
    _, items = stream.validate_raw(envelopes, 50_000.0, TOL)
    assert [(line, [r.reason_code for r in rej]) for line, _, rej in items] \
        == [(1, [checks._BEFORE_SINCE])]


def test_a_fetch_stamps_its_readings_with_the_since_asked():
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT,
                               session=Session(ok(row(1, T0_MS + 1))))
    assert fetch.readings[0].since_ms == T0_MS


def test_after_a_422_the_readings_carry_the_edge_not_the_old_since():
    now = T0_MS + 3 * 86_400_000
    fetch = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=Session(
        Response(422), ok(row(1, now - 1000))), now_ms=lambda: now)
    assert fetch.readings[0].since_ms == fetch.since_ms == fetch.gap[1]


def test_an_envelope_without_since_gets_the_upper_bound_only():
    """Written before B32-L1B: what was asked is unknown, so only a row from
    the future is refused, and an old row is not."""
    assert checks.check_clock({"current_time": "1000000"}, 1, 1_300_000,
                              5.0, TOL) == []
    rejects = checks.check_clock({"current_time": "1818400"}, 1, 1_000_000,
                                 7.5, TOL)
    assert rejects and rejects[0].reason_code == checks._CLOCK_IMPLAUSIBLE


# --- the catch-up, cut into runs (B32-L1B) ------------------------------------

def _at(*stamps):
    return [stream.Reading(row={}, source_index=str(n), trans_num="t%d" % n,
                           server_ms=ms, our_ms=0, latency_s=0.0)
            for n, ms in enumerate(stamps)]


def test_under_the_cap_everything_is_kept():
    readings = _at(1, 2, 3)
    assert stream.first_rows(readings, 5) == readings


def test_over_the_cap_the_first_rows_are_kept():
    assert [r.server_ms for r in stream.first_rows(_at(1, 2, 3, 4), 2)] == [1, 2]


def test_the_cut_never_falls_between_two_rows_of_the_same_millisecond():
    """]since ; now] excludes since: the second of a split pair would never be
    served again."""
    kept = stream.first_rows(_at(1, 2, 2, 3), 2)
    assert [r.server_ms for r in kept] == [1]


def test_a_block_of_equal_stamps_longer_than_the_cap_is_kept_whole():
    kept = stream.first_rows(_at(5, 5, 5, 6), 2)
    assert [r.server_ms for r in kept] == [5, 5, 5]


def test_the_next_since_after_a_cut_asks_for_the_rest():
    """The resume point is the last row written: the rest is served again."""
    readings = _at(1, 2, 3, 4)
    kept = stream.first_rows(readings, 2)
    rest = [r for r in readings if r.server_ms > kept[-1].server_ms]
    assert [r.server_ms for r in rest] == [3, 4]


def test_the_limit_is_sent_on_every_call():
    """The producer cuts its own answer; its `served` then counts exactly what
    this client stored (B32-L1B)."""
    now = T0_MS + 3 * 86_400_000
    session = Session(Response(422), ok())
    stream.fetch_since("http://x", T0_MS, WINDOW_S, 1234, session=session,
                       now_ms=lambda: now)
    assert session.limits == [1234, 1234]


def test_the_limit_must_be_stated():
    with pytest.raises(TypeError):
        stream.fetch_since("http://x", T0_MS, WINDOW_S, session=Session(ok()))


# --- the private producer (B32-L5.2) -------------------------------------------

SECRET = "scw-secret-0123456789"


def test_the_key_is_sent_as_x_auth_token():
    session = Session(ok())
    stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session,
                       token=SECRET)
    assert session.headers == [{"X-Auth-Token": SECRET}]


def test_no_key_no_header_for_the_local_producer():
    session = Session(ok())
    stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session)
    assert session.headers == [{}]


def test_the_key_goes_with_the_second_call_too():
    now = T0_MS + 3 * 86_400_000
    session = Session(Response(422), ok())
    stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT, session=session,
                       token=SECRET, now_ms=lambda: now)
    assert session.headers == [{"X-Auth-Token": SECRET}] * 2


@pytest.mark.parametrize("status", [401, 403])
def test_a_refusal_says_whether_a_key_was_sent_and_never_shows_it(status):
    with_key = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT,
                                  session=Session(Response(status)),
                                  token=SECRET)
    without = stream.fetch_since("http://x", T0_MS, WINDOW_S, LIMIT,
                                 session=Session(Response(status)))
    assert not with_key.ok and with_key.calls == 1
    assert "refusee" in with_key.error and SECRET not in with_key.error
    assert "vide" in without.error


def test_the_redacted_settings_never_show_the_key(monkeypatch):
    import os
    os.environ.setdefault("POSTGRES_USER", "u")
    os.environ.setdefault("POSTGRES_PASSWORD", "p")
    os.environ.setdefault("POSTGRES_DB", "d")
    monkeypatch.setenv("PRODUCER_AUTH_TOKEN", SECRET)
    settings = config.load()
    assert settings.producer_auth_token == SECRET
    assert SECRET not in str(settings.redacted())
