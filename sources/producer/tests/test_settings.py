"""src/settings.py: the environment over the defaults.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from src import paths, settings


def test_the_defaults_need_no_environment():
    s = settings.settings_from_env({})
    assert s.cache == paths.PRODUCER_ROOT_PATH / "data" / "cache"
    assert s.corpus_key == "kaggle-datasets/fraudTest.csv"
    assert (s.rate_limit, s.port) == ("10/minute", 4000)
    assert s.replay_start == datetime(2026, 12, 14, tzinfo=timezone.utc)
    assert s.source_start == datetime(2020, 6, 22, tzinfo=timezone.utc)
    assert (s.base_weeks, s.reserve_weeks, s.load_factor) == (13, 14, 1)
    assert (s.max_window_s, s.on_exhausted) == (86_400, "error")


def test_the_environment_overrides_each_setting(tmp_path):
    s = settings.settings_from_env({
        "PRODUCER_CACHE": str(tmp_path / "c"), "PRODUCER_CORPUS_KEY": " fraudTest.csv ",
        "PRODUCER_RATE_LIMIT": "3/minute", "PORT": "8000",
        "PRODUCER_REPLAY_STARTING_TIMEPOINT": "2027-01-04T00:00:00Z",
        "PRODUCER_SOURCE_STARTING_TIMEPOINT": "2020-06-29",
        "PRODUCER_BASE_WEEKS": "2", "PRODUCER_RESERVE_WEEKS": "3",
        "PRODUCER_LOAD_FACTOR": "2", "PRODUCER_MAX_WINDOW_SECONDS": "600",
        "PRODUCER_ON_EXHAUSTED": "restart"})
    assert s.cache == tmp_path / "c"
    assert s.corpus_key == "fraudTest.csv"
    assert (s.rate_limit, s.port) == ("3/minute", 8000)
    assert s.replay_start == datetime(2027, 1, 4, tzinfo=timezone.utc)
    assert s.source_start == datetime(2020, 6, 29, tzinfo=timezone.utc)
    assert (s.base_weeks, s.reserve_weeks, s.load_factor) == (2, 3, 2)
    assert (s.max_window_s, s.on_exhausted) == (600, "restart")


def test_an_empty_rate_limit_disables_and_an_absent_one_defaults():
    assert settings.settings_from_env({"PRODUCER_RATE_LIMIT": ""}).rate_limit == ""
    assert settings.settings_from_env({}).rate_limit == "10/minute"


def test_empty_values_fall_back_to_the_defaults():
    s = settings.settings_from_env({"PRODUCER_CACHE": "", "PRODUCER_CORPUS_KEY": " ",
                                    "PRODUCER_ON_EXHAUSTED": "", "PRODUCER_BASE_WEEKS": ""})
    assert s.cache == paths.PRODUCER_ROOT_PATH / "data" / "cache"
    assert s.corpus_key == "kaggle-datasets/fraudTest.csv"
    assert (s.on_exhausted, s.base_weeks) == ("error", 13)


def test_an_unknown_end_of_replay_action_is_refused():
    with pytest.raises(ValueError, match="PRODUCER_ON_EXHAUSTED"):
        settings.settings_from_env({"PRODUCER_ON_EXHAUSTED": "loop"})


def test_dates_are_utc_with_or_without_a_zone():
    utc = datetime(2026, 12, 21, 8, tzinfo=timezone.utc)
    assert settings.parse_utc("2026-12-21T08:00:00") == utc
    assert settings.parse_utc("2026-12-21T08:00:00Z") == utc
    assert settings.parse_utc("2026-12-21T09:00:00+01:00") == utc


def test_quoted_values_are_read_as_python_dotenv_reads_them():
    s = settings.settings_from_env({
        "PRODUCER_ON_EXHAUSTED": '"restart"', "PRODUCER_CORPUS_KEY": "'fraudTest.csv'",
        "PRODUCER_BASE_WEEKS": ' "2" ', "PRODUCER_REPLAY_STARTING_TIMEPOINT": '"2027-01-04T00:00:00Z"',
        "PRODUCER_RATE_LIMIT": '"3/minute"'})
    assert (s.on_exhausted, s.corpus_key, s.base_weeks) == ("restart", "fraudTest.csv", 2)
    assert s.replay_start == datetime(2027, 1, 4, tzinfo=timezone.utc)
    assert s.rate_limit == "3/minute"


def test_empty_quotes_mean_empty():
    assert settings.settings_from_env({"PRODUCER_RATE_LIMIT": '""'}).rate_limit == ""
    assert settings.settings_from_env({"PRODUCER_ON_EXHAUSTED": "''"}).on_exhausted == "error"


@pytest.mark.parametrize("raw, value", [
    ('"restart"', "restart"), ("'restart'", "restart"), ("  restart ", "restart"),
    ('"restart', '"restart'), ('"a" "b"', 'a" "b'), ('it\'s', "it's"),
])
def test_only_one_pair_of_matching_quotes_is_removed(raw, value):
    assert settings.unquote(raw) == value


# --- the bucket of the corpus ---------------------------------------------------

def test_no_bucket_unless_the_environment_names_one():
    assert settings.settings_from_env({}).corpus_bucket == ""
    assert settings.settings_from_env({"PRODUCER_CORPUS_BUCKET": " "}).corpus_bucket == ""


def test_a_quoted_bucket_is_read_like_the_other_settings():
    s = settings.settings_from_env({"PRODUCER_CORPUS_BUCKET": '"my-bucket"'})
    assert s.corpus_bucket == "my-bucket"


# --- the revision (B32-L5O) ---------------------------------------------------

def test_the_revision_is_unknown_unless_the_deployment_says_it():
    assert settings.settings_from_env({}).revision == "unknown"


def test_the_deployment_sets_the_revision():
    s = settings.settings_from_env({"PRODUCER_REVISION": "3f2a9c1"})
    assert s.revision == "3f2a9c1"
