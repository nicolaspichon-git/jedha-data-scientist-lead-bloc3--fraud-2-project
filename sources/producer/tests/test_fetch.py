"""src/fetch.py: the corpus in the cache, whichever way it arrives.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.
Covers: B32-EC4-08A, B32-EI2-06.

No network: download_s3 is replaced by a fake, so both ways of fetch_csv --
cache only and S3 key -- run offline. The fake writes the .part file and
returns the announced and written sizes, as the real one does.
"""
from __future__ import annotations

import hashlib

import pytest

from src import fetch


# --- helpers ------------------------------------------------------------------


def _no_network(*args, **kwargs):
    raise AssertionError("fetch_csv went to S3 when the cache should answer")


# --- sha256_of ----------------------------------------------------------------

def test_sha256_of_matches_hashlib(tmp_path):
    path = tmp_path / "f.csv"
    path.write_bytes(b"a,b\n1,2\n")
    assert fetch.sha256_of(path) == hashlib.sha256(b"a,b\n1,2\n").hexdigest()


def test_sha256_of_reads_past_one_chunk(tmp_path, monkeypatch):
    monkeypatch.setattr(fetch, "CHUNK", 4)
    path = tmp_path / "f.csv"
    path.write_bytes(b"0123456789")
    assert fetch.sha256_of(path) == hashlib.sha256(b"0123456789").hexdigest()


# --- cache only (a bare file name, no bucket) ----------------------------------

def test_a_bare_name_absent_from_the_cache_is_refused_with_the_remedy(tmp_path, monkeypatch):
    monkeypatch.delenv("PRODUCER_CORPUS_BUCKET", raising=False)
    with pytest.raises(FileNotFoundError, match="PRODUCER_CORPUS_BUCKET"):
        fetch.fetch_csv("fraudTest.csv", tmp_path)


def test_a_first_cache_hit_records_the_checksum(sample_csv, monkeypatch):
    monkeypatch.delenv("PRODUCER_CORPUS_BUCKET", raising=False)
    path = fetch.fetch_csv("fraudTest.csv", sample_csv.parent)
    sidecar = sample_csv.with_suffix(".csv.sha256")
    assert path == sample_csv
    assert sidecar.read_text(encoding="utf-8").split() == [fetch.sha256_of(sample_csv), "fraudTest.csv"]


def test_a_later_cache_hit_verifies_the_recorded_checksum(sample_csv, monkeypatch):
    monkeypatch.delenv("PRODUCER_CORPUS_BUCKET", raising=False)
    fetch.fetch_csv("fraudTest.csv", sample_csv.parent)
    assert fetch.fetch_csv("fraudTest.csv", sample_csv.parent) == sample_csv


def test_a_cached_file_that_changed_is_reported_not_served(sample_csv, monkeypatch):
    monkeypatch.delenv("PRODUCER_CORPUS_BUCKET", raising=False)
    fetch.fetch_csv("fraudTest.csv", sample_csv.parent)
    with sample_csv.open("a", encoding="utf-8") as fh:
        fh.write("tampered\n")
    with pytest.raises(ValueError, match="no longer matches"):
        fetch.fetch_csv("fraudTest.csv", sample_csv.parent)


def test_the_cache_is_named_after_the_last_segment_of_the_key(sample_csv, monkeypatch):
    monkeypatch.delenv("PRODUCER_CORPUS_BUCKET", raising=False)
    path = fetch.fetch_csv("kaggle-datasets/fraudTest.csv", sample_csv.parent)
    assert path == sample_csv


# --- S3 object key -------------------------------------------------------------

def test_a_key_with_a_bucket_goes_through_s3(tmp_path, monkeypatch):
    body = b",amt\n0,3.0\n"
    calls = []

    def fake_s3(bucket, key, part):
        calls.append((bucket, key))
        part.write_bytes(body)
        return len(body), len(body)

    monkeypatch.setenv("PRODUCER_CORPUS_BUCKET", "my-bucket")
    monkeypatch.setattr(fetch, "download_s3", fake_s3)
    path = fetch.fetch_csv("kaggle-datasets/fraudTest.csv", tmp_path)
    assert calls == [("my-bucket", "kaggle-datasets/fraudTest.csv")]
    assert path.read_bytes() == body


def test_a_key_already_cached_is_not_downloaded_from_s3(sample_csv, monkeypatch):
    monkeypatch.setenv("PRODUCER_CORPUS_BUCKET", "my-bucket")
    monkeypatch.setattr(fetch, "download_s3", _no_network)
    assert fetch.fetch_csv("kaggle-datasets/fraudTest.csv", sample_csv.parent) == sample_csv


def test_an_url_is_refused(tmp_path):
    with pytest.raises(ValueError, match="is a URL"):
        fetch.fetch_csv("https://example.org/fraudTest.csv", tmp_path)


def test_a_truncated_s3_transfer_leaves_no_cache_behind(tmp_path, monkeypatch):
    def short(bucket, key, part):
        part.write_bytes(b",amt\n")
        return 100, 5

    monkeypatch.setenv("PRODUCER_CORPUS_BUCKET", "my-bucket")
    monkeypatch.setattr(fetch, "download_s3", short)
    with pytest.raises(IOError, match="truncated"):
        fetch.fetch_csv("kaggle-datasets/fraudTest.csv", tmp_path)
    assert not (tmp_path / "fraudTest.csv").exists()
    assert not (tmp_path / "fraudTest.csv.part").exists()


def test_force_downloads_a_key_even_when_cached(sample_csv, monkeypatch):
    def fresh(bucket, key, part):
        part.write_bytes(b",amt\n0,9.0\n")
        return 11, 11

    monkeypatch.setenv("PRODUCER_CORPUS_BUCKET", "my-bucket")
    monkeypatch.setattr(fetch, "download_s3", fresh)
    path = fetch.fetch_csv("kaggle-datasets/fraudTest.csv", sample_csv.parent, force=True)
    assert path.read_bytes() == b",amt\n0,9.0\n"
