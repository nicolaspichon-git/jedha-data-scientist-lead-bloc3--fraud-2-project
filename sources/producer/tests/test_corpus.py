"""src/corpus.py: which corpus is served, its day index, the rows of a range.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.
"""
from __future__ import annotations

from datetime import timedelta

import pytest

from src import corpus
from tests.conftest import HEADER, ROWS, S0


def test_a_key_is_served_from_the_cache_under_its_file_name(sample_csv):
    assert corpus.corpus("kaggle-datasets/fraudTest.csv", sample_csv.parent) == sample_csv


def test_another_file_name_serves_another_corpus(sample_csv):
    other = sample_csv.parent / "other.csv"
    other.write_text(sample_csv.read_text(encoding="utf-8"), encoding="utf-8")
    assert corpus.corpus("other.csv", sample_csv.parent) == other


def test_the_bucket_is_handed_to_the_download(tmp_path, monkeypatch):
    buckets = []

    def fake_s3(bucket, key, part):
        buckets.append(bucket)
        part.write_bytes(b"x")
        return 1, 1

    monkeypatch.setattr(corpus.fetch, "download_s3", fake_s3)
    corpus.corpus("fraudTest.csv", tmp_path, "my-bucket")
    assert buckets == ["my-bucket"]


def test_an_empty_key_is_refused(tmp_path):
    with pytest.raises(RuntimeError, match="no corpus to serve"):
        corpus.corpus("", tmp_path)


# --- the index ------------------------------------------------------------------

def test_the_index_holds_one_entry_per_day_and_the_end_of_file(sample_csv):
    index = corpus.build_index(sample_csv)
    assert index.days == ("2020-06-21", "2020-06-22", "2020-06-23",
                          "2020-06-29", "2020-07-06")
    assert len(index.offsets) == len(index.days) + 1
    assert index.offsets[-1] == sample_csv.stat().st_size


def test_each_offset_points_at_the_first_line_of_its_day(sample_csv):
    index = corpus.build_index(sample_csv)
    data = sample_csv.read_bytes()
    for day, offset in zip(index.days, index.offsets):
        assert data[offset:].split(b",", 2)[1].startswith(day.encode())


def test_an_unsorted_corpus_is_refused_before_any_index(tmp_path):
    path = tmp_path / "unsorted.csv"
    path.write_text(HEADER + "\n" + "\n".join([ROWS[2], ROWS[1]]) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="not sorted.*line 3"):
        corpus.build_index(path)


# --- the rows of a range ----------------------------------------------------------

def test_a_range_is_open_on_the_left_and_closed_on_the_right(sample_csv):
    index = corpus.build_index(sample_csv)
    rows = corpus.read_range(index, S0 + timedelta(seconds=30), S0 + timedelta(minutes=1))
    assert list(rows["trans_num"]) == ["t2"]


def test_a_range_over_several_days_reads_them_all(sample_csv):
    index = corpus.build_index(sample_csv)
    rows = corpus.read_range(index, S0, S0 + timedelta(weeks=1, minutes=1))
    assert list(rows["trans_num"]) == ["t1", "t2", "t3", "t4", "t5"]


def test_a_range_with_no_row_is_empty_but_keeps_the_columns(sample_csv):
    index = corpus.build_index(sample_csv)
    rows = corpus.read_range(index, S0 + timedelta(days=3), S0 + timedelta(days=4))
    assert rows.empty
    assert "trans_num" in rows.columns and "_source_time" in rows.columns


def test_source_times_are_utc(sample_csv):
    index = corpus.build_index(sample_csv)
    rows = corpus.read_range(index, S0, S0 + timedelta(minutes=1))
    assert list(rows["_source_time"]) == [S0 + timedelta(seconds=30), S0 + timedelta(minutes=1)]
    assert str(rows["_source_time"].dt.tz) == "UTC"


def test_card_numbers_and_zips_stay_text(sample_csv):
    index = corpus.build_index(sample_csv)
    rows = corpus.read_range(index, S0, S0 + timedelta(minutes=1))
    assert list(rows["zip"]) == ["84002", "06103"]
    assert rows["cc_num"].iloc[0] == "3573030041201292"


def test_a_quoted_comma_stays_in_its_field(sample_csv):
    index = corpus.build_index(sample_csv)
    rows = corpus.read_range(index, S0, S0 + timedelta(seconds=30))
    assert list(rows["job"]) == ["Librarian, public"]
