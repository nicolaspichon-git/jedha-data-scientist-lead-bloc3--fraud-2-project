"""Loading governance.yml for real.

Block: B3.
Lot: B3-L0, B3-M5.
Competency: B32-C4, B32-C5.
Covers: B32-EI1-04, B32-EC4-08A.

The gap this file closes. Every other test builds its objects by hand, so a
Settings method reaching for an attribute that does not exist passed all 157 of
them and failed in Airflow -- `AttributeError: 'Settings' object has no
attribute 'governance'`. A frozen dataclass is not a dict. Unit tests
of the callers do not catch that; loading the real file does.
"""
import datetime as dt
import inspect
import os
import pathlib
import tempfile

import pytest
import yaml

from fraud import config, health

# Fake values: these three are only needed because load()
# refuses to run without them. Nothing here connects to anything.
os.environ.setdefault("POSTGRES_USER", "test_user")
os.environ.setdefault("POSTGRES_PASSWORD", "test_password")
os.environ.setdefault("POSTGRES_DB", "test_db")


def test_the_real_governance_file_loads():
    assert config.load() is not None


def test_every_no_argument_method_of_settings_actually_runs():
    """The test that would have caught the failure, and will catch the next one.

    A method is not covered by the callers' tests: it is covered by being
    called. This walks every public no-argument method and property on the
    loaded Settings and runs it, so an attribute that does not exist is found
    here and not in a DAG log at one in the morning.
    """
    settings = config.load()
    called = []
    for name, member in inspect.getmembers(type(settings)):
        if name.startswith("_"):
            continue
        if isinstance(member, property):
            getattr(settings, name)
            called.append(name)
        elif inspect.isfunction(member):
            signature = inspect.signature(member)
            if len(signature.parameters) == 1:        # self only
                getattr(settings, name)()
                called.append(name)
    assert called, "no method was exercised: the walk is broken, not the code"


def test_every_declared_field_is_populated():
    """A field left to a default nobody meant is a configuration that lies."""
    settings = config.load()
    for name in type(settings).__dataclass_fields__:
        assert hasattr(settings, name)


# --- the governance decisions, read back ----------------------------------

def test_the_analyst_rule_is_the_one_declared():
    amount, hours = config.load().rule_baseline()
    assert amount == 300.0
    assert set(hours) == {22, 23, 0, 1, 2, 3}


def test_the_labelling_horizon_is_aware_and_utc():
    horizon = config.load().label_horizon
    assert horizon.tzinfo is not None
    assert horizon.utcoffset() == dt.timedelta(0)


def test_the_verdict_delay_comes_from_the_single_switch():
    settings = config.load()
    assert settings.verdict_delay() > dt.timedelta(0)


def test_the_redacted_view_hides_the_pepper_and_the_password():
    rendered = config.load().redacted()
    flattened = repr(rendered)
    assert "test_password" not in flattened
    assert os.environ.get("FRAUD_PEPPER", "absent-from-this-environment") \
        not in flattened or not os.environ.get("FRAUD_PEPPER")


# --- the hour list, refused rather than interpreted -----------------------

@pytest.mark.parametrize("value", [[], None, [24], [-1], [0, 23, 24]])
def test_an_hour_outside_the_day_is_refused(value):
    """An hour of 24 would silently match nothing, and the rule would then look
    merely weak instead of broken."""
    with pytest.raises(ValueError, match="between 0 and 23"):
        config._hours(value)


@pytest.mark.parametrize("value", [[0], [23], [22, 23, 0, 1, 2, 3]])
def test_a_valid_hour_list_is_accepted(value):
    assert config._hours(value) == tuple(value)


# --- the dataset root, absolute ------------------------------------------

def test_the_dataset_root_is_absolute():
    """A bare "datasets" is resolved against the process's working directory.
    An Airflow task runs from /opt/airflow, so the Parquet, the model and the
    manifest landed inside the container and outside the mounted volume -- while
    fd_datasets recorded the rows and every SQL criterion passed."""
    root = config.load().datasets_root
    assert os.path.isabs(root), root


def test_the_dataset_root_sits_under_the_project_not_the_cwd():
    root = config.load().datasets_root
    project = os.path.dirname(os.path.dirname(os.path.abspath(config.__file__)))
    assert root.startswith(project), (root, project)


def test_an_absolute_root_is_left_alone():
    """The absolute path is built for this platform, not written as POSIX.

    "/opt/project/datasets" is absolute on Linux and not on Windows, where a
    path needs a drive letter: the first version of this test passed in the
    container and failed on the machine that runs pytest.
    """
    absolute = str(pathlib.Path(tempfile.gettempdir()).resolve())
    assert pathlib.Path(absolute).is_absolute()      # the premise, stated
    assert config._datasets_root(absolute) == absolute


def test_a_relative_root_does_not_depend_on_the_working_directory():
    """The property that was missing, stated as a test."""
    here = os.getcwd()
    try:
        first = config._datasets_root("datasets")
        os.chdir(tempfile.gettempdir())              # exists on both platforms
        assert config._datasets_root("datasets") == first
    finally:
        os.chdir(here)


# --- the cadence ----------------------------------------------------------------
#
# B3-N7's calibration invariants (calls a day against the 7,200 announced,
# calls a minute under the limiter of 13) went with the former API in B32-L1B:
# one `since` call a run receives every transaction due, whatever the cadence.

def test_runs_per_day_reads_the_two_declared_forms():
    assert config.runs_per_day("* * * * *") == 1440
    assert config.runs_per_day("*/5 * * * *") == 288
    assert config.runs_per_day("*/15 * * * *") == 96


def test_runs_per_day_refuses_what_it_cannot_justify():
    """A general cron parser would be a second implementation of something
    Airflow already does, and a wrong one would answer a question about the
    calibration with a guess."""
    for schedule in ("0 3 * * 1", "", "every minute", "0 */2 * * *"):
        with pytest.raises(ValueError, match="realtime.schedule"):
            config.runs_per_day(schedule)


def test_runs_per_day_refuses_a_zero_step():
    with pytest.raises(ValueError, match="not a cadence"):
        config.runs_per_day("*/0 * * * *")


def test_the_poll_budget_fits_in_one_cadence_step():
    """The whole fetch, both calls, must end before the next run is due."""
    settings = config.load()
    seconds_between_runs = 86400 / config.runs_per_day(settings.realtime_schedule)
    assert settings.poll_budget_s <= seconds_between_runs


def test_the_catch_up_cap_is_declared_and_positive():
    assert config.load().max_rows_per_run >= 1


@pytest.mark.parametrize("value", [0, -1, 2.5, True, "x"])
def test_a_cap_that_is_not_a_positive_integer_is_refused(value):
    with pytest.raises((ValueError, TypeError)):
        config._at_least_one(value, "realtime.max_rows_per_run")


# --- la decision de B3-N4, declaree dans la gouvernance --------------------------

def test_the_governance_declares_the_columns_the_model_does_not_use():
    """None since B32-L2B: on the payment's own clock (the producer) the
    7-feature recipe won the paired comparison of 9 December 2026, +22 frauds
    out of 838, p = 0.002. (Dropped from 16 November, when the former API
    stamped rows with the time of our call.)"""
    assert config.load().drop_features == ()


def test_the_declared_recipe_reads_the_payments_clock():
    from fraud import datasets

    kept = datasets.without(config.load().drop_features)
    assert len(kept) == 7
    assert "txn_hour" in kept and "txn_weekday" in kept


def test_a_name_that_is_not_a_column_is_refused():
    for bad in (["txn hour"], "txn-hour", ["amt;"]):
        with pytest.raises(ValueError, match="not a column name"):
            config._columns(bad)


def test_an_absent_or_empty_declaration_removes_nothing():
    """Governance may legitimately declare no removal; it must not then be read
    as a missing key and crash the whole load."""
    assert config._columns(None) == ()
    assert config._columns([]) == ()
    assert config._columns("") == ()


def test_the_shape_is_checked_here_and_membership_elsewhere():
    """Whether a name is a feature of the recipe is datasets.without()'s
    business -- one place deciding. This module stays free of any fraud import,
    so a governance file cannot be read differently depending on what else
    happens to be loaded."""
    assert config._columns(["not_a_feature"]) == ("not_a_feature",)
    from pathlib import Path

    body = Path(config.__file__).read_text(encoding="utf-8")
    assert "from fraud" not in body


# --- B3-N9: the operations channel is declared, and its declaration is checked ---

def test_the_operations_channel_is_declared():
    settings = config.load()
    assert settings.ops_channel in health._CHANNELS
    assert settings.ops_window_minutes > 0
    assert settings.ops_freshness_minutes > 0


def test_the_two_channels_write_to_different_places():
    """The one thing they must not share. The analyst's queue is read
    transaction by transaction under a capacity of 60 a day; the operations
    channel carries states of the chain. Merged, pipeline noise would sit in
    the queue the capacity policy exists to protect, and the separation this
    lot was built for would be undone by two equal lines of configuration."""
    settings = config.load()
    assert pathlib.Path(settings.alert_file) != pathlib.Path(settings.ops_file)


def test_two_equal_destinations_are_refused():
    with pytest.raises(ValueError, match="distinct destinations"):
        config._distinct_destinations("/ws/alerts.jsonl", "/ws/alerts.jsonl")


def test_the_same_path_spelled_differently_is_still_refused():
    """Compared as PATHS and not as strings, or ws/alerts.jsonl and
    ws/./alerts.jsonl would pass as two destinations and be one file."""
    with pytest.raises(ValueError, match="distinct destinations"):
        config._distinct_destinations("/ws/alerts.jsonl", "/ws/./alerts.jsonl")


@pytest.mark.parametrize("value", [0, 0.0, 1, 1.0, -0.1, 2])
def test_a_share_outside_the_open_interval_is_refused(value):
    """At 0 the control is in permanent alert -- any rejection at all, any empty
    minute -- and at 1 it never fires. Both are ways of having no control while
    governance.yml claims one."""
    with pytest.raises(ValueError, match="strictly between 0 and 1"):
        config._share_under_one(value, "ops.max_rejection_rate")


def test_the_declared_rejection_share_clears_the_measured_floor():
    """B3-N0 saw one call in 57 (1.75 %) carrying an 818 s gap, which quarantines
    on the clock tolerance: the normal rejection rate is not zero, and a
    threshold below the measured floor would hold the control in permanent
    alert. Measured, then declared above it."""
    assert config.load().ops_max_rejection_share > 1 / 57


# --- the connection (B32-L2) ------------------------------------------------------

def test_the_local_stack_is_the_default_connection():
    host, port, sslmode = config._connection({})
    assert (host, port, sslmode) == ("postgres", 5432, "prefer")


def test_empty_values_mean_the_defaults():
    """docker compose hands an unset ${VAR:-} over as an empty string."""
    env = {"POSTGRES_HOST": "", "POSTGRES_PORT": "", "POSTGRES_SSLMODE": ""}
    assert config._connection(env) == ("postgres", 5432, "prefer")


def test_a_managed_database_is_reached_by_host_port_and_tls():
    env = {"POSTGRES_HOST": "51.15.0.1", "POSTGRES_PORT": "18432",
           "POSTGRES_SSLMODE": "verify-full"}
    assert config._connection(env) == ("51.15.0.1", 18432, "verify-full")


@pytest.mark.parametrize("sslmode", ["disable", "allow", "prefer"])
def test_a_remote_host_without_encryption_is_refused(sslmode):
    """The connection carries the owner's password and personal data."""
    with pytest.raises(ValueError, match="unencrypted"):
        config._connection({"POSTGRES_HOST": "db.example.org",
                            "POSTGRES_SSLMODE": sslmode})
    with pytest.raises(ValueError, match="unencrypted"):
        config._connection({"POSTGRES_HOST": "db.example.org"})   # the default


@pytest.mark.parametrize("env, word", [
    ({"POSTGRES_PORT": "port"}, "port number"),
    ({"POSTGRES_PORT": "70000"}, "out of range"),
    ({"POSTGRES_SSLMODE": "on"}, "expected one of"),
])
def test_a_malformed_setting_is_refused_with_its_name(env, word):
    with pytest.raises(ValueError, match=word):
        config._connection(env)


def test_the_parameters_carry_port_and_tls_and_the_certificate_only_if_set():
    settings = config.load()
    params = settings.pg_params()
    assert {"host", "port", "dbname", "user", "password", "sslmode"} <= set(params)
    assert "sslrootcert" not in params or params["sslrootcert"]


def test_the_redacted_view_names_the_port_and_the_tls_mode():
    rendered = config.load().redacted()["postgres"]
    assert ":" in rendered and "sslmode=" in rendered


def test_the_calibration_rate_is_the_producers():
    """B32-L2B: the threshold and the capacity are read at the rate the
    producer serves, measured at 2,730 a day on its base range -- not at the
    7,200 of the former API."""
    assert config.load().expected_txn_per_day == 2730


def test_a_rate_that_calibrates_nothing_is_refused():
    with pytest.raises(ValueError, match="expected_txn_per_day"):
        config._positive_rate(0)


# --- the analysts' capacity, in three figures (B32-L2B) ---------------------

def test_the_capacity_is_declared_in_three_figures():
    s = config.load()
    assert s.alert_capacity_mean <= s.alert_capacity_p90 <= s.alert_capacity_per_day
    assert s.threshold_alerts_per_day <= s.alert_capacity_per_day
    assert s.analyst_minutes_per_alert > 0


@pytest.mark.parametrize("change, message", [
    ({"alert_capacity_mean": 80}, "alert_capacity_mean"),
    ({"alert_capacity_p90": 95}, "alert_capacity_mean"),
    ({"threshold_alerts_per_day": 120}, "threshold_alerts_per_day"),
    ({"analyst_minutes_per_alert": 0}, "analyst_minutes_per_alert"),
])
def test_a_capacity_that_cannot_describe_a_staffing_is_refused(change, message):
    scoring = {"alert_capacity_mean": 50, "alert_capacity_p90": 70,
               "alert_capacity_per_day": 90, "threshold_alerts_per_day": 60,
               "analyst_minutes_per_alert": 4}
    scoring.update(change)
    with pytest.raises(ValueError, match=message):
        config._capacity(scoring)


def test_the_stream_is_a_training_source():
    assert config.load().include_stream is True


def test_a_quoted_false_is_not_read_as_true():
    with pytest.raises(ValueError, match="include_stream"):
        config._flag("false", "datasets.include_stream")


# --- T0, where the stream starts (B32-L1B) ----------------------------------

def test_the_stream_starts_at_the_declared_t0():
    """Decided 2026-12-09: Monday 14 December 2026, 00:00 UTC."""
    start = config.load().stream_start
    assert start == dt.datetime(2026, 12, 14, tzinfo=dt.timezone.utc)


def test_t0_is_a_whole_number_of_weeks_after_the_producers_s0():
    """The producer refuses any other T0 (D1, section 1.1.6): S0 is Monday
    2020-06-22, and the replay keeps the weekday of every transaction."""
    start = config.load().stream_start
    s0 = dt.datetime(2020, 6, 22, tzinfo=dt.timezone.utc)
    assert (start - s0) % dt.timedelta(weeks=1) == dt.timedelta(0)


def test_t0_agrees_with_the_producers_default():
    """The two sides declare T0 separately, so they are held together here."""
    producer = (pathlib.Path(__file__).resolve().parents[2] / "producer"
                / "src" / "settings.py")
    if not producer.exists():
        pytest.skip("the producer is not beside this stack")
    text = producer.read_text(encoding="utf-8")
    assert '_DEFAULT_REPLAY_START = "2026-12-14T00:00:00Z"' in text


def test_a_t0_without_a_time_zone_is_refused_with_its_name():
    with pytest.raises(ValueError, match="realtime.start_since"):
        config._as_utc(dt.datetime(2026, 12, 14), "realtime.start_since")


# --- what no message may carry (personal_data) ----------------------------------

def _personal(**changes):
    section = yaml.safe_load(config.governance_path().read_text(
        encoding="utf-8"))["personal_data"]
    return {**section, **changes}


def test_the_forbidden_fields_are_the_declared_ones_and_the_pseudonym():
    section = _personal()
    assert config.load().forbidden_fields == (
        *section["identifying_fields"], *section["excluded"], "client_key")


def test_a_field_added_to_the_governance_becomes_forbidden():
    section = _personal(identifying_fields=[*config._PERSONAL_COLUMNS, "email"])
    assert "email" in config._forbidden_fields(section)


@pytest.mark.parametrize("name", config._PERSONAL_COLUMNS)
def test_a_personal_column_cannot_be_withdrawn(name):
    section = _personal()
    section["identifying_fields"] = [n for n in section["identifying_fields"] if n != name]
    section["excluded"] = {n: why for n, why in section["excluded"].items() if n != name}
    with pytest.raises(ValueError, match=name):
        config._forbidden_fields(section)


@pytest.mark.parametrize("section", [
    {}, {"identifying_fields": "cc_num", "excluded": {}},
    {"identifying_fields": ["cc_num"], "excluded": ["gender"]}])
def test_a_malformed_personal_section_is_refused(section):
    with pytest.raises(ValueError, match="personal_data"):
        config._forbidden_fields(section)
