"""src/service.py: the service built by create_app -- state, routes, contract, limiter.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.

THE CONTRACT IS WHAT dag_ingest READS:

    GET /current-transactions?since=<epoch ms UTC>

returns a JSON string holding the pandas "split" encoding of every transaction
due in ]since ; now], each with its current_time. These tests pin it down from
the producer's side, on the small replay of conftest.py, with a clock of their
own: the service sees as "now" what the test sets.

THE TESTS USE THE PUBLIC INTERFACE ONLY: create_app (through the make_app
fixture of conftest.py), the HTTP routes, and app.state -- plan, index, served
-- which src/service.py documents as the service's public state.

Skipped where fastapi is not installed. The business functions behind the
service are tested alone, without FastAPI, in test_settings.py,
test_replay.py, test_corpus.py, test_transaction.py and test_fetch.py.
"""
from __future__ import annotations

import json
from datetime import timedelta

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx2")
from fastapi.testclient import TestClient   # noqa: E402

from tests.conftest import S0, T0, Clock, ms   # noqa: E402

MINUTE = timedelta(minutes=1)
WEEK = timedelta(weeks=1)


def decode(response) -> dict:
    """The body is a JSON string that itself holds JSON: decode both levels."""
    assert response.status_code == 200, response.text
    inner = response.json()
    assert isinstance(inner, str), "the double encoding of the original is gone"
    return json.loads(inner)


def column(payload, name):
    i = payload["columns"].index(name)
    return [row[i] for row in payload["data"]]


def since(client, t):
    return decode(client.get("/current-transactions", params={"since": ms(t)}))


# --- the public state ---------------------------------------------------------

def test_a_new_service_holds_its_plan_and_index_and_has_served_nothing(make_app):
    app = make_app(Clock(T0))
    assert (app.state.plan.t0, app.state.plan.s0) == (T0, S0)
    assert app.state.index.days[1] == "2020-06-22"
    assert app.state.served == 0


def test_two_services_share_no_state(make_app):
    clock = Clock(T0 + 2 * MINUTE)
    first, second = make_app(clock), make_app(clock)
    since(TestClient(first), T0)
    assert (first.state.served, second.state.served) == (2, 0)


# --- the contract ---------------------------------------------------------------

def test_every_transaction_due_since_is_returned_in_split_form(make_app):
    client = TestClient(make_app(Clock(T0 + 2 * MINUTE)))
    payload = since(client, T0)
    assert set(payload) == {"columns", "index", "data"}
    assert column(payload, "trans_num") == ["t1-r0", "t2-r0"]
    assert column(payload, "current_time") == [ms(T0 + timedelta(seconds=30)), ms(T0 + MINUTE)]
    assert "trans_date_trans_time" not in payload["columns"]
    assert "unix_time" not in payload["columns"]
    assert "is_fraud" in payload["columns"]


def test_nothing_is_due_before_the_replay_starts(make_app):
    client = TestClient(make_app(Clock(T0 - timedelta(hours=1))))
    assert decode(client.get("/current-transactions"))["data"] == []


def test_without_since_the_last_minute_is_returned(make_app):
    client = TestClient(make_app(Clock(T0 + timedelta(seconds=90))))
    payload = decode(client.get("/current-transactions"))
    assert column(payload, "trans_num") == ["t2-r0"]


def test_a_since_before_the_start_is_brought_back_to_it(make_app):
    client = TestClient(make_app(Clock(T0 + 2 * MINUTE)))
    assert column(since(client, T0 - timedelta(days=3)), "trans_num") == ["t1-r0", "t2-r0"]


def test_the_same_since_gives_the_same_rows(make_app):
    client = TestClient(make_app(Clock(T0 + timedelta(days=2))))
    first = client.get("/current-transactions", params={"since": ms(T0)})
    again = client.get("/current-transactions", params={"since": ms(T0)})
    assert first.json() == again.json()


def test_asking_from_the_last_current_time_never_repeats_a_row(make_app):
    clock = Clock(T0 + timedelta(seconds=45))
    client = TestClient(make_app(clock, max_window_s=3 * 86_400))
    first = since(client, T0)
    clock.advance(days=2)
    last = column(first, "current_time")[-1]
    second = decode(client.get("/current-transactions", params={"since": last}))
    assert column(first, "trans_num") == ["t1-r0"]
    assert column(second, "trans_num") == ["t2-r0", "t3-r0"]


def test_a_since_older_than_the_window_is_refused_with_422(make_app):
    client = TestClient(make_app(Clock(T0 + timedelta(days=2))))
    response = client.get("/current-transactions", params={"since": ms(T0 + MINUTE)})
    assert response.status_code == 422
    assert "PRODUCER_MAX_WINDOW_SECONDS" in response.text


def test_once_the_base_is_served_the_replay_answers_410(make_app):
    client = TestClient(make_app(Clock(T0 + WEEK + MINUTE)))
    response = client.get("/current-transactions", params={"since": ms(T0 + WEEK)})
    assert response.status_code == 410
    assert "PRODUCER_ON_EXHAUSTED" in response.text


def test_on_restart_a_new_cycle_serves_the_base_again_under_new_ids(make_app):
    client = TestClient(make_app(Clock(T0 + WEEK + 2 * MINUTE), on_exhausted="restart"))
    payload = since(client, T0 + WEEK)
    assert column(payload, "trans_num") == ["t1-r1", "t2-r1"]
    assert column(payload, "current_time")[0] == ms(T0 + WEEK + timedelta(seconds=30))


def test_a_load_factor_of_two_adds_the_reserve_at_the_same_time(make_app):
    client = TestClient(make_app(Clock(T0 + 2 * MINUTE), load_factor=2))
    assert column(since(client, T0), "trans_num") == ["t1-r0", "t4-r0", "t2-r0", "t5-r0"]


def test_each_transaction_served_is_counted(make_app):
    app = make_app(Clock(T0 + 2 * MINUTE))
    client = TestClient(app)
    since(client, T0)
    since(client, T0)
    assert app.state.served == 4


# --- the status -------------------------------------------------------------------

def test_the_status_describes_the_replay_and_counts_the_served(make_app):
    client = TestClient(make_app(Clock(T0 + timedelta(days=1))))
    since(client, T0)
    status = client.get("/status").json()
    assert status["source_now"] == (S0 + timedelta(days=1)).isoformat()
    assert (status["started"], status["exhausted"], status["cycle"]) == (True, False, 0)
    assert status["served"] == 2


# --- the rate limit ------------------------------------------------------------

def test_calls_beyond_the_limit_are_refused_with_429(make_app):
    client = TestClient(make_app(Clock(T0 + MINUTE), rate_limit="2/minute"))
    codes = [client.get("/current-transactions").status_code for _ in range(3)]
    assert codes == [200, 200, 429]


def test_an_empty_limit_disables_the_limiter(make_app):
    client = TestClient(make_app(Clock(T0 + MINUTE), rate_limit=""))
    assert all(client.get("/current-transactions").status_code == 200 for _ in range(20))


# --- the home page -------------------------------------------------------------

def test_the_home_page_answers(make_app):
    response = TestClient(make_app(Clock(T0))).get("/")
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]


def test_the_favicon_is_served(make_app):
    response = TestClient(make_app(Clock(T0))).get("/favicon.ico")
    assert response.status_code == 200
    assert response.content[:4] == b"\x00\x00\x01\x00"     # the ICO signature


def test_no_stream_trans_num_is_a_bare_corpus_trans_num(make_app):
    """Decision 1c of B32-L1B: every cycle is suffixed, the first included."""
    client = TestClient(make_app(Clock(T0 + 2 * MINUTE)))
    assert all(t.endswith("-r0") for t in column(since(client, T0), "trans_num"))


# --- limit (B32-L1B) ------------------------------------------------------------

def test_a_limit_serves_the_earliest_rows_and_counts_only_those(make_app):
    app = make_app(Clock(T0 + 2 * MINUTE))
    client = TestClient(app)
    payload = decode(client.get("/current-transactions",
                                params={"since": ms(T0), "limit": 1}))
    assert column(payload, "trans_num") == ["t1-r0"]
    assert app.state.served == 1


def test_asking_again_from_the_last_row_serves_the_rest(make_app):
    client = TestClient(make_app(Clock(T0 + 2 * MINUTE)))
    first = decode(client.get("/current-transactions",
                              params={"since": ms(T0), "limit": 1}))
    last = column(first, "current_time")[-1]
    rest = decode(client.get("/current-transactions",
                             params={"since": last, "limit": 1}))
    assert column(rest, "trans_num") == ["t2-r0"]


def test_a_limit_below_one_is_refused(make_app):
    client = TestClient(make_app(Clock(T0 + 2 * MINUTE)))
    response = client.get("/current-transactions",
                          params={"since": ms(T0), "limit": 0})
    assert response.status_code == 422


def test_the_default_limit_is_small_so_a_client_states_its_own():
    from src import transaction
    assert transaction.DEFAULT_LIMIT == 100


def test_the_status_names_the_commit_that_answers(make_app):
    """fd-producer.ps1 deploy passes PRODUCER_REVISION: cloud-status then says
    which code runs, not only which image was asked for."""
    client = TestClient(make_app(Clock(T0), revision="3f2a9c1-dirty"))
    assert client.get("/status").json()["revision"] == "3f2a9c1-dirty"


# --- the API's own page -----------------------------------------------------------

def test_the_api_page_states_the_defaults_in_force(make_app):
    """Built from the constants: a changed default cannot leave the page wrong."""
    from src import settings, transaction

    page = make_app(Clock(T0)).description
    assert "default %d:" % transaction.DEFAULT_LIMIT in page
    count, period = settings.DEFAULT_RATE_LIMIT.split("/")
    assert "%s calls/%s" % (count, period) in page
