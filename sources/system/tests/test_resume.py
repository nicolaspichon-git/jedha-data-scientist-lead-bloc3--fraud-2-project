"""The stream's resume point: where the next call to the producer starts.

Block: B32.
Lot: B32-L1B.
Competency: B32-C2.
Covers: B32-EC3-06.

No database. The arithmetic is pure (since_from); the query is held against
the index that serves it, as text, the way tests/test_indexes.py holds the
queries of fd_transactions.
"""
from __future__ import annotations

import datetime as dt
import re
from pathlib import Path

import pytest

from fraud import db, stream

ROOT = Path(__file__).resolve().parents[1]
QUERY = (ROOT / "sql" / stream._RESUME_QUERY).read_text(encoding="utf-8")
DDL = (ROOT / "sql" / "ddl" / "010_raw_events.sql").read_text(encoding="utf-8")

T0 = dt.datetime(2026, 12, 14, tzinfo=dt.timezone.utc)
T0_MS = 1797206400000


def _code(text: str) -> str:
    return " ".join(" ".join(line.split("--")[0] for line in
                             text.splitlines()).split())


# --- since_from: the arithmetic ----------------------------------------------

def test_t0_in_milliseconds():
    assert stream._epoch_ms(T0) == T0_MS


def test_a_naive_instant_is_refused():
    with pytest.raises(ValueError, match="aware"):
        stream._epoch_ms(dt.datetime(2026, 12, 14))


def test_an_instant_in_another_zone_is_the_same_millisecond():
    paris = dt.timezone(dt.timedelta(hours=1))
    assert stream._epoch_ms(dt.datetime(2026, 12, 14, 1, tzinfo=paris)) == T0_MS


def test_an_empty_raw_zone_starts_at_t0():
    assert stream._since_from(None, T0) == T0_MS


def test_the_last_current_time_received_is_the_next_since():
    """]since; now] excludes since: the last row is not sent back."""
    last = T0_MS + 3_600_000
    assert stream._since_from(last, T0) == last


def test_a_row_exactly_at_t0_is_resumed_from():
    assert stream._since_from(T0_MS, T0) == T0_MS


def test_a_row_older_than_t0_belongs_to_another_replay():
    """A raw zone left over from before the restart must not send since back
    into a window the producer refuses (422)."""
    assert stream._since_from(T0_MS - 1, T0) == T0_MS


def test_a_value_read_as_text_or_decimal_is_an_integer():
    """psycopg may hand back the max as a Decimal; since is an integer."""
    from decimal import Decimal
    out = stream._since_from(Decimal(T0_MS + 5), T0)
    assert out == T0_MS + 5 and isinstance(out, int)


# --- resume_since: reads the database, and nothing else ----------------------

def test_resume_since_reads_the_query_and_applies_the_rule(monkeypatch):
    calls = []

    def fake(conn, relative, **params):
        calls.append((conn, relative, params))
        return [(T0_MS + 42,)]

    monkeypatch.setattr(db, "query_file", fake)
    assert stream.resume_since("conn", T0, 120) == T0_MS + 42
    assert calls == [("conn", stream._RESUME_QUERY, {"tolerance_ms": 120_000})]


def test_resume_since_on_an_empty_raw_zone_is_t0(monkeypatch):
    """ORDER BY ... LIMIT 1 on no row returns no row, not a NULL."""
    monkeypatch.setattr(db, "query_file", lambda conn, relative, **p: [])
    assert stream.resume_since("conn", T0, 120) == T0_MS


def test_two_calls_with_the_same_database_agree(monkeypatch):
    """No state of its own: the answer depends on the database alone."""
    monkeypatch.setattr(db, "query_file",
                        lambda conn, relative, **p: [(T0_MS + 7,)])
    assert stream.resume_since("a", T0, 120) == stream.resume_since("b", T0, 120)


# --- the query and its index --------------------------------------------------

EXPRESSION = "(payload ->> 'server_ms')::bigint"


def test_the_query_reads_the_stream_source_and_nothing_else():
    literals = re.findall(r"source\s*=\s*'([^']*)'", _code(QUERY))
    assert literals == [stream.SOURCE]


def test_the_query_reads_what_as_payload_writes():
    """server_ms is the key Reading.as_payload stores current_time under."""
    assert "server_ms" in stream.Reading(
        row={}, source_index="1", trans_num="t", server_ms=1, our_ms=1,
        latency_s=0.0).as_payload()
    assert "SELECT " + EXPRESSION + " AS last_ms" in _code(QUERY)


def test_the_query_walks_the_index_from_the_top():
    """ORDER BY the indexed expression DESC LIMIT 1: the first row inside the
    bound ends the read. A max() under a filter would read the whole stream."""
    code = _code(QUERY)
    assert "ORDER BY " + EXPRESSION + " DESC LIMIT 1" in code
    assert "max(" not in code


def test_the_query_skips_a_row_from_the_future():
    """The bound of checks.check_clock: our call, its latency, the tolerance."""
    code = _code(QUERY)
    assert "(payload ->> 'our_ms')::bigint" in code
    assert "(payload ->> 'latency_ms')::bigint" in code
    assert "%(tolerance_ms)s" in code


def test_the_partial_index_matches_the_query_word_for_word():
    """The planner uses a partial expression index only when both the
    expression and the predicate are those of the query."""
    match = re.search(
        r"CREATE INDEX IF NOT EXISTS fd_raw_events_stream_time_idx "
        r"ON fd_raw_events \(\((.*?)\)\) WHERE source = '([^']*)'",
        _code(DDL))
    assert match, "fd_raw_events_stream_time_idx is not declared"
    assert match.group(1) == EXPRESSION
    assert match.group(2) == stream.SOURCE


def test_the_source_is_not_a_parameter():
    """A literal source, so the partial index is always provable. The only
    parameter is the tolerance, which the index does not depend on."""
    assert re.findall(r"%\((\w+)\)s", QUERY) == ["tolerance_ms"]
