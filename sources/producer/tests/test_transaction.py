"""src/transaction.py: the response body for the parts of the corpus due.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.
Covers: B32-EC1-01, B32-EC5-04, B32-EI2-01.

THE CONTRACT IS WHAT dag_ingest READS: the pandas "split" encoding -- columns,
index, data -- of 0..n rows, without the CSV's own time columns, with
current_time in epoch milliseconds UTC, ordered by it.
"""
from __future__ import annotations

import json
from datetime import timedelta

import pytest

from src import corpus, replay, transaction
from tests.conftest import OFFSET, S0, T0, ms

MINUTE = timedelta(minutes=1)
WEEK = timedelta(weeks=1)


@pytest.fixture
def index(sample_csv):
    return corpus.build_index(sample_csv)


def body(index, parts):
    text, count = transaction.build_body(index, parts)
    payload = json.loads(text)
    assert len(payload["data"]) == count
    return payload


def column(payload, name):
    i = payload["columns"].index(name)
    return [row[i] for row in payload["data"]]


def test_the_body_is_split_form_without_the_csv_times(index):
    payload = body(index, [replay.Interval(S0, S0 + MINUTE, OFFSET, "", 0)])
    assert set(payload) == {"columns", "index", "data"}
    assert payload["index"] == [1, 2]
    assert not set(corpus.PRODUCER_DROPPED_FEATURES) & set(payload["columns"])
    assert "_source_time" not in payload["columns"]
    assert payload["columns"][-1] == "current_time"
    assert "is_fraud" in payload["columns"]


def test_current_time_is_the_source_time_shifted_in_epoch_ms_utc(index):
    payload = body(index, [replay.Interval(S0, S0 + MINUTE, OFFSET, "", 0)])
    assert column(payload, "current_time") == [ms(T0 + timedelta(seconds=30)), ms(T0 + MINUTE)]


def test_no_part_or_no_row_gives_an_empty_body_with_the_same_columns(index):
    full = body(index, [replay.Interval(S0, S0 + MINUTE, OFFSET, "", 0)])
    for parts in ([], [replay.Interval(S0 + timedelta(days=3), S0 + timedelta(days=4), OFFSET, "", 0)]):
        empty = body(index, parts)
        assert empty["data"] == [] and empty["columns"] == full["columns"]


def test_a_suffix_marks_the_transactions_of_a_later_cycle(index):
    payload = body(index, [replay.Interval(S0, S0 + MINUTE, OFFSET + WEEK, "-r1", 0)])
    assert column(payload, "trans_num") == ["t1-r1", "t2-r1"]
    assert column(payload, "current_time")[0] == ms(T0 + WEEK + timedelta(seconds=30))


def test_the_streams_of_a_load_are_merged_in_time_order(index):
    payload = body(index, [replay.Interval(S0, S0 + MINUTE, OFFSET, "", 0),
                           replay.Interval(S0 + WEEK, S0 + WEEK + MINUTE, OFFSET - WEEK, "", 1)])
    assert column(payload, "trans_num") == ["t1", "t4", "t2", "t5"]
    times = column(payload, "current_time")
    assert times == sorted(times)


def test_the_same_parts_give_the_same_body(index):
    parts = [replay.Interval(S0, S0 + timedelta(days=2), OFFSET, "", 0)]
    assert transaction.build_body(index, parts) == transaction.build_body(index, parts)


def test_the_text_fields_survive_the_encoding(index):
    payload = body(index, [replay.Interval(S0, S0 + MINUTE, OFFSET, "", 0)])
    assert column(payload, "zip") == ["84002", "06103"]
    assert column(payload, "job")[0] == "Librarian, public"
