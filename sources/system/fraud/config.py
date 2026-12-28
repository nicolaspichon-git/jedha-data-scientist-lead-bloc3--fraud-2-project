"""Configuration: governance.yml and environment variables.

Block: B3.
Lot: B3-L0, B3-M5.
Competency: B32-C4, B32-C5.
Covers: B32-EI2-03, B32-EI1-04, B32-EC4-08A.

Durations that outlast the demonstration itself (verdict delay, retention) live
here and nowhere else. Secrets never live in governance.yml: they come from the
environment.
"""
from __future__ import annotations

import datetime as dt
import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

__all__ = [
    "DAG_DIRS", "STORAGE_SCHEME", "Settings", "runs_per_day", "storage_root",
    "declared_report_schedule", "governance_path", "dags_dir", "load",
]

# Internal, read by the unit tests, not exported:
#   _PERSONAL_COLUMNS, _PSEUDONYM, _REPORT_MODES, _positive_rate, _flag,
#   _capacity, _connection, _as_utc, _at_least_one, _window, _poll_budget,
#   _hours, _columns, _forbidden_fields, _share_under_one, _retention,
#   _distinct_destinations, _distinct_webhooks, _timeout, _datasets_root,
#   _report_mode

# --- local constants ---------------------------------------------------------

# Inside the container the file is mounted under /opt/project; outside it sits at
# the root of step-2/system. Look in both places.
_CANDIDATES = (
    Path(os.environ.get("FRAUD_GOVERNANCE", "")),
    Path("/opt/project/governance.yml"),
    Path(__file__).resolve().parent.parent / "governance.yml",
)

_REQUIRED_ENV = ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB")

# The connection is parameterised (B32-L2), so the business database can leave
# this machine without a line of code changing: host, port and TLS come from
# the environment, with the local stack's values as defaults.
#
# libpq's own sslmode values. "prefer" is libpq's default and the local one:
# TLS when the server offers it, a clear connection otherwise.
_SSL_MODES = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")

# A host that is not this machine or this stack gets encryption, or nothing.
# The connection carries the owner's password and personal data; across a
# network, "prefer" would let a man in the middle answer in clear.
_LOCAL_HOSTS = ("postgres", "localhost", "127.0.0.1", "::1")
_STRONG_SSL_MODES = ("require", "verify-ca", "verify-full")

# The two cron forms this project declares, and no others. A general parser
# would be a second implementation of something Airflow already does, and a
# wrong one would answer a question about the calibration with a guess.
_EVERY_N_MINUTES = re.compile(r"^\*(?:/(\d+))? \* \* \* \*$")

_POLICIES = ("cost", "capacity")

_STORAGE_ROOT_ENV = "FRAUD_STORAGE_ROOT"

# The personal columns of the source. governance.yml may declare more of them,
# never fewer: without this floor, a line removed there by mistake would let the
# field out in a notification.
_PERSONAL_COLUMNS = ("first", "last", "street", "city", "state", "zip", "lat",
                     "long", "job", "dob", "cc_num", "city_pop", "gender")

# The pseudonym of the cardholder, computed by fraud/transform.py.
_PSEUDONYM = "client_key"

_REPORT_MODES = ("nominal", "demo")

# --- exported constants ------------------------------------------------------

# Where the DAG files can be, and the repo layout is not the container's.
# docker-compose.yml mounts ./airflow/dags at /opt/airflow/dags -- NOT under
# /opt/project -- so a tool running inside the scheduler with root=/opt/project
# finds no airflow/ directory at all.
#
# One definition, here, because it was written twice and wrong twice. The B3-S3
# checker derived the path under the root and read both DAGs absent for a whole
# lot; it was fixed there, with a test on its constant -- and the B3-S4 checker,
# written afterwards with its own derivation, read dag_daily absent the same
# way. A test guarding one copy says nothing about the next copy. So there is
# no copy: tools ask dags_dir(), and tests/test_dag_paths.py refuses any tool
# that builds the path itself.
DAG_DIRS = ("airflow/dags", "/opt/airflow/dags")

STORAGE_SCHEME = "s3://"


def _positive_rate(value) -> float:
    """realtime.expected_txn_per_day, refused when it cannot calibrate anything.

    Lot: B32-L2B.
    Competency: B32-C5.
    """
    rate = float(value)
    if rate <= 0:
        raise ValueError("realtime.expected_txn_per_day must be positive, not %r"
                         % value)
    return rate


def _flag(value, name: str) -> bool:
    """A yes/no setting, refused unless it IS a boolean: YAML reads "false" in
    quotes as a non-empty string, which bool() would turn into True.

    Lot: B32-L2B.
    """
    if not isinstance(value, bool):
        raise ValueError("%s must be true or false, not %r" % (name, value))
    return value

def _capacity(scoring: dict) -> dict:
    """The analysts' capacity in three figures, and the figure the threshold
    is chosen on -- refused when they cannot describe a staffing.

    mean <= p90 <= max is what three quantiles of one distribution must
    satisfy; a selection figure above the maximum would choose a threshold the
    notifier then has to throttle every day.

    Lot: B32-L2B.
    Competency: B32-C5.
    """
    mean = int(scoring["alert_capacity_mean"])
    p90 = int(scoring["alert_capacity_p90"])
    top = int(scoring["alert_capacity_per_day"])
    chosen_on = int(scoring["threshold_alerts_per_day"])
    minutes = float(scoring["analyst_minutes_per_alert"])
    if not 0 < mean <= p90 <= top:
        raise ValueError(
            "scoring: alert_capacity_mean (%d) <= alert_capacity_p90 (%d) <= "
            "alert_capacity_per_day (%d) is required, all positive"
            % (mean, p90, top))
    if not 0 < chosen_on <= top:
        raise ValueError(
            "scoring.threshold_alerts_per_day is %d: it must be positive and at "
            "most alert_capacity_per_day (%d), or the notifier would throttle "
            "the threshold's own alerts" % (chosen_on, top))
    if minutes <= 0:
        raise ValueError("scoring.analyst_minutes_per_alert must be positive")
    return {"alert_capacity_per_day": top, "alert_capacity_mean": mean,
            "alert_capacity_p90": p90, "analyst_minutes_per_alert": minutes,
            "threshold_alerts_per_day": chosen_on}

@dataclass(frozen=True)
class Settings:
    verdict_mode: str
    verdict_delay_days: int
    demo_delay_seconds: int
    raw_retention_days: int
    quarantine_retention_days: int
    airflow_logs_retention_days: int
    purge_max_share: float
    purge_schedule: str
    decision_threshold: float
    rule_min_amount: float
    rule_night_hours: tuple[int, ...]
    drop_features: tuple[str, ...]
    alert_channel: str
    alert_file: str
    alert_delivery: str
    enforce_capacity: bool
    ops_channel: str
    ops_file: str
    ops_window_minutes: int
    ops_freshness_minutes: int
    ops_max_empty_share: float
    ops_max_rejection_share: float
    ops_max_waiting_minutes: int    # ops.max_waiting_minutes (B32-L4B)
    ops_max_disk_share: float       # ops.max_disk_used_share (B32-L3)
    report_timezone: str
    report_root: str
    report_schedule: str
    api_endpoint: str
    api_timeout_s: float
    poll_budget_s: float
    realtime_schedule: str
    clock_tolerance_s: float
    threshold_policy: str
    alert_capacity_per_day: int     # the MAXIMUM, enforced by the notifier
    alert_capacity_mean: int
    alert_capacity_p90: int
    analyst_minutes_per_alert: float
    threshold_alerts_per_day: int   # what the threshold is chosen on (B32-L2B)
    expected_txn_per_day: float     # realtime.expected_txn_per_day (B32-L2B)
    stream_start: dt.datetime       # realtime.start_since, T0 (B32-L1B)
    resume_window_s: float          # realtime.resume_window_seconds (B32-L1B)
    max_rows_per_run: int           # realtime.max_rows_per_run (B32-L1B)
    cost_false_alert: float
    validation_share: float
    max_amount: float
    systematic_share: float
    csv_url: str
    label_horizon: dt.datetime
    min_positives: int
    datasets_root: str
    dataset_family: str
    dataset_schema_version: str
    split_rule: str
    # What no message may carry: personal_data of governance.yml, see _forbidden_fields().
    forbidden_fields: tuple[str, ...]
    pepper: str                 # never logged, never in governance.yml
    # The key the producer's private endpoint asks for (B32-L5.2): the secret
    # of a Scaleway IAM API key, sent as X-Auth-Token. Empty for the local
    # producer, which asks for none. Never logged, never in governance.yml.
    producer_auth_token: str
    pg_host: str
    pg_db: str
    pg_user: str
    pg_password: str
    # report.mode, and the start of the reported day in force (B32-EI1-02). With
    # defaults, so that a namespace built by a test without them still reads
    # as nominal: the calendar day.
    report_mode: str = "nominal"
    report_day_start: dt.time = dt.time(0, 0)
    # The rest of the connection (B32-L2), with the local stack's values as
    # defaults, so a namespace built by a test without them still connects
    # the way the stack does.
    pg_port: int = 5432
    pg_sslmode: str = "prefer"
    pg_sslrootcert: str = ""
    # datasets.include_stream (B32-L2B). Defaulted to the behaviour before it:
    # a namespace built by a test without it trains on the history alone.
    include_stream: bool = False
    # The two Discord webhooks (B32-L3), one per audience: FRAUDS_WEBHOOK_URL
    # for the analyst, OPS_WEBHOOK_URL for the pipeline owner. A webhook URL is
    # a SECRET -- whoever holds it can write in the channel -- so it comes from
    # .env, never from governance.yml, and is never logged. Empty by default:
    # only the `webhook` channel needs them, and it refuses to send without.
    fraud_webhook_url: str = ""
    ops_webhook_url: str = ""
    # The watcher's sign of life (B32-L3, 18 December 2026): an URL of an
    # external dead man's switch, pinged by dag_watch after each complete run.
    # A SECRET like the webhooks (whoever holds it can fake the sign), from
    # .env, never logged. Empty: no ping, and nobody watches the watcher.
    ops_heartbeat_url: str = ""
    webhook_timeout_s: float = 10.0
    # ops.schedule, the cadence of dag_watch (B32-L3).
    ops_schedule: str = "*/5 * * * *"
    # The bucket behind runtime/datasets and runtime/reports (B32-L5K, see
    # fraud/storage.py). storage_root comes from FRAUD_STORAGE_ROOT (.env):
    # empty, the default, keeps everything on the local disk, as before.
    # The endpoint and the region are declared in governance.yml (storage).
    storage_root: str = ""
    storage_endpoint: str = ""
    storage_region: str = ""

    def verdict_delay(self) -> dt.timedelta:
        """The delay in force, from the single verdicts.mode switch.

        B3-S1 and B3-S3 both call this rather than reading a figure of their own: the
        historical labels and the real-time ones must sit on the same delay, or
        the blind band differs between training and scoring.

        Lot: B3-L5.
        Competency: B32-C2.
        Covers: B32-EI5-01, B32-EI1-04.
        """
        if self.verdict_mode == "nominal":
            return dt.timedelta(days=self.verdict_delay_days)
        if self.verdict_mode == "demo":
            return dt.timedelta(seconds=self.demo_delay_seconds)
        raise ValueError(
            "verdicts.mode is %r; expected 'nominal' or 'demo'" % self.verdict_mode)

    def rule_baseline(self) -> tuple[float, tuple[int, ...]]:
        """The analyst's rule the model must beat: (min_amount, night_hours).

        Settings is a FLAT frozen dataclass: it keeps no copy of the parsed
        governance file, so everything a caller needs is a field, read in
        load(). Reaching for an attribute that does not exist is how this
        method failed the first time -- after I had read the dataclass and
        written down that it was flat.

        Lot: B3-M5.
        Competency: B32-C5.
        Covers: B32-EI2-03.
        """
        return self.rule_min_amount, self.rule_night_hours

    def pg_params(self) -> dict[str, str | int]:
        """Connection parameters, passed to psycopg as keywords.

        A dict rather than a hand-assembled DSN string: a password holding a
        space, a quote or an equals sign would break the string silently, and
        libpq's error would not name the cause.

        sslrootcert only when it is set: an empty value would make libpq look
        for a file named "" rather than fall back to its default.
        """
        params: dict[str, str | int] = {
            "host": self.pg_host, "port": self.pg_port, "dbname": self.pg_db,
            "user": self.pg_user, "password": self.pg_password,
            "sslmode": self.pg_sslmode}
        if self.pg_sslrootcert:
            params["sslrootcert"] = self.pg_sslrootcert
        return params

    def redacted(self) -> dict:
        """A loggable view: no pepper, no password."""
        return {
            "verdict_mode": self.verdict_mode,
            "label_horizon": self.label_horizon.isoformat(),
            "verdict_delay": str(self.verdict_delay()),
            "raw_retention_days": self.raw_retention_days,
            "quarantine_retention_days": self.quarantine_retention_days,
            "airflow_logs_retention_days": self.airflow_logs_retention_days,
            "purge_max_share": self.purge_max_share,
            "purge_schedule": self.purge_schedule,
            "decision_threshold": self.decision_threshold,
            "postgres": "%s@%s:%d/%s (sslmode=%s)" % (self.pg_user, self.pg_host,
                                                       self.pg_port, self.pg_db,
                                                       self.pg_sslmode),
            "pepper": "<%d bytes>" % len(self.pepper) if self.pepper else "<MISSING>",
            "producer_auth_token": ("<set>" if self.producer_auth_token
                                    else "<none: public producer>"),
            "fraud_webhook_url": "<set>" if self.fraud_webhook_url else "<none>",
            "ops_webhook_url": "<set>" if self.ops_webhook_url else "<none>",
        }


def _connection(environ) -> tuple[str, int, str]:
    """Host, port and sslmode of the business database, from the environment.

    An empty value means the default, as docker compose hands an unset
    ${VAR:-} over as "". Refused rather than guessed: a port that is not a
    number, an sslmode libpq does not know, and -- the one that matters -- a
    remote host without encryption.

    Lot: B32-L2.
    Competency: B32-C4.
    Covers: B32-EC4-12.
    """
    host = environ.get("POSTGRES_HOST") or "postgres"
    port_text = environ.get("POSTGRES_PORT") or "5432"
    sslmode = environ.get("POSTGRES_SSLMODE") or "prefer"
    try:
        port = int(port_text)
    except ValueError:
        raise ValueError("POSTGRES_PORT is %r: expected a port number." % port_text) from None
    if not 0 < port < 65536:
        raise ValueError("POSTGRES_PORT is %d: out of range." % port)
    if sslmode not in _SSL_MODES:
        raise ValueError("POSTGRES_SSLMODE is %r: expected one of %s."
                         % (sslmode, ", ".join(_SSL_MODES)))
    if host not in _LOCAL_HOSTS and sslmode not in _STRONG_SSL_MODES:
        raise ValueError(
            "POSTGRES_HOST is %r, a remote host, and POSTGRES_SSLMODE is %r: the "
            "connection would carry the password and personal data unencrypted. "
            "Set POSTGRES_SSLMODE to verify-full (with POSTGRES_SSLROOTCERT), or "
            "at least require." % (host, sslmode))
    return host, port, sslmode


def _as_utc(value, key: str = "labels.horizon") -> dt.datetime:
    """Read a governance date into an aware UTC datetime.

    PyYAML already parses an ISO date with a zone into an aware datetime, but a
    date written without one comes back naive. Refusing a naive value rather
    than assuming a zone: a horizon off by a few hours would silently let
    unlabelled rows into a dataset.
    """
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            raise ValueError(
                "%s has no time zone (%s): write it in UTC, as "
                "2020-06-21T03:59:46Z" % (key, value))
        return value.astimezone(dt.timezone.utc)
    raise ValueError("%s is not a date: %r" % (key, value))


def _at_least_one(value, key: str) -> int:
    """A count that must be a positive integer, refused by name otherwise."""
    if isinstance(value, bool) or int(value) != value or int(value) < 1:
        raise ValueError("%s is %r: expected a positive integer" % (key, value))
    return int(value)


def _window(value) -> float:
    """realtime.resume_window_seconds, refused when a 422 could not be repaired.

    The edge a 422 resumes from is this window less stream._WINDOW_MARGIN_S;
    a window of a few minutes or less would leave no edge to resume from.
    """
    seconds = float(value)
    if seconds < 3600:
        raise ValueError("realtime.resume_window_seconds is %g s: under an "
                         "hour, a since refused with a 422 has no edge to "
                         "resume from" % seconds)
    return seconds


def _poll_budget(budget, timeout) -> float:
    """realtime.poll_budget_seconds, refused below one call's timeout.

    A budget shorter than timeout_seconds would cut off a call that was about
    to succeed -- B3-N0 measured a 502 at 25 s, which is why the timeout is 35.
    """
    budget, timeout = float(budget), float(timeout)
    if budget < timeout:
        raise ValueError(
            "realtime.poll_budget_seconds is %g s, below timeout_seconds (%g s): "
            "a single slow call could not complete within the poll" % (budget, timeout))
    return budget


def runs_per_day(schedule: str) -> int:
    """Runs a day for a minute-based cron expression.

    Deliberately narrow: it accepts "* * * * *" and "*/N * * * *" and refuses
    everything else by name rather than returning a number it cannot justify.
    """
    match = _EVERY_N_MINUTES.match((schedule or "").strip())
    if not match:
        raise ValueError(
            "realtime.schedule is %r. This function reads only minute-based "
            "cron (\"* * * * *\" or \"*/N * * * *\"), because the number it "
            "returns is what the threshold calibration is checked against -- a "
            "guess there would be worse than a refusal. Either declare a "
            "minute-based cadence or extend runs_per_day deliberately."
            % schedule)
    step = int(match.group(1) or 1)
    if not 1 <= step <= 1440:
        raise ValueError("realtime.schedule steps every %d minutes, which is "
                         "not a cadence" % step)
    return 1440 // step


def _hours(value) -> tuple[int, ...]:
    """Read a list of hours, refusing anything outside 0-23.

    An hour of 24 would silently match nothing, and the rule would then look
    merely weak instead of broken.
    """
    hours = tuple(int(h) for h in value or ())
    if not hours or not all(0 <= h <= 23 for h in hours):
        raise ValueError(
            "scoring.rule_baseline.night_hours must list hours between 0 and "
            "23, read %r" % (value,))
    return hours


def _columns(value) -> tuple[str, ...]:
    """A list of column names, checked for SHAPE and not for membership.

    Whether a name is a feature of the recipe is fraud/datasets.without()'s
    business, and it refuses an unknown one there -- one place deciding, called
    by the DAG. This module stays free of any fraud import, so a governance file
    cannot be read differently depending on what else is loaded.
    """
    if value is None:
        return ()
    if isinstance(value, str):
        value = value.split(",")
    names = tuple(str(name).strip() for name in value if str(name).strip())
    bad = [name for name in names if not name.replace("_", "").isalnum()]
    if bad:
        raise ValueError(
            "scoring.drop_features holds %s, which is not a column name"
            % ", ".join(repr(name) for name in bad))
    return names


def _forbidden_fields(section: dict) -> tuple[str, ...]:
    """What no message may carry: the identifying fields, the excluded ones and
    the pseudonym. Read by both channels and by tools/check_s3.py."""
    declared = section.get("identifying_fields")
    excluded = section.get("excluded")
    if not isinstance(declared, list) or not isinstance(excluded, dict):
        raise ValueError("personal_data must declare identifying_fields (a list) "
                         "and excluded (a name and its reason)")
    names = tuple(str(name) for name in [*declared, *excluded])
    missing = [name for name in _PERSONAL_COLUMNS if name not in names]
    if missing:
        raise ValueError(
            "personal_data no longer declares %s: a personal column of the source "
            "belongs in identifying_fields or in excluded" % ", ".join(missing))
    return names + (_PSEUDONYM,)


def _delivery(value) -> str:
    """The declared delivery semantics.

    Refused if unknown, because the two differ in which failure they accept: at
    least once can duplicate a notification, at most once can lose one. A value
    nobody recognises would fall through to whatever the code happens to do.
    """
    declared = str(value or "").strip()
    if declared not in ("at-least-once", "at-most-once"):
        raise ValueError(
            "notifications.delivery must be at-least-once or at-most-once, "
            "read %r. The project declares at-least-once: a fraud notified "
            "twice is better than a fraud never notified." % value)
    return declared


def _share_under_one(value, key: str) -> float:
    """A declared share, refused outside ]0, 1[.

    Zero would put a control in permanent alert -- any rejection at all, any
    empty minute -- and one would put it permanently asleep. Both are ways of
    having no control while governance.yml claims one.
    """
    share = float(value)
    if not 0 < share < 1:
        raise ValueError(
            "%s must sit strictly between 0 and 1, read %r. At 0 the control "
            "is always in alert and at 1 it never is; either way the "
            "declaration would describe a control that does not exist."
            % (key, value))
    return share


def _days(value, key: str) -> int:
    """A declared duration or count: a whole number, at least 1.

    Zero would purge everything on the first run and a negative number would
    reach into the future; a boolean is an integer to Python and a mistake here.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError("%s must be a whole number of at least 1, read %r"
                         % (key, value))
    return value


def _retention(section: dict) -> dict:
    """The retention section, with the two orderings B3-S5 depends on.

    A store that may quote the raw data cannot outlive it: fd_quarantine holds
    the raw payload of a rejected record and Airflow's logs can hold a line of
    it in a stack trace. A longer duration for either would keep personal data
    after the zone that was supposed to limit it had been purged -- so it is
    refused here, where the declaration is read, and not found at audit.

    Every `kept` store needs a written reason: "not purged" without one is a
    store nobody decided about.
    """
    out = {key: _days(section[key], "retention.%s" % key)
           for key in ("raw_events_days", "quarantine_days",
                       "airflow_logs_days")}
    for key in ("quarantine_days", "airflow_logs_days"):
        if out[key] > out["raw_events_days"]:
            raise ValueError(
                "retention.%s (%d) is longer than retention.raw_events_days "
                "(%d). It holds data quoted from the raw zone, so it would "
                "keep personal data after the raw zone had been purged."
                % (key, out[key], out["raw_events_days"]))
    kept = section.get("kept") or {}
    if not isinstance(kept, dict) or not kept:
        raise ValueError("retention.kept must name each store that is not "
                         "purged, with the reason")
    for store, reason in kept.items():
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(
                "retention.kept.%s has no reason. A store that is not purged "
                "without a written reason is one nobody decided about." % store)
    return out


def _distinct_destinations(alert_file: str, ops_file: str) -> str:
    """The two channels must not write to the same place.

    The one thing they must not share. The analyst's queue exists to be read
    transaction by transaction under a capacity of 100 a day; the operations
    channel carries states of the chain. Merged into one file, pipeline noise
    would sit in the queue the capacity policy exists to protect, and the
    separation this lot was built for would be undone by two equal lines of
    configuration.
    """
    if Path(alert_file) == Path(ops_file):
        raise ValueError(
            "notifications.file and ops.file both resolve to %s. The analyst's "
            "queue and the operations channel must have distinct destinations: "
            "an analyst who receives pipeline messages stops reading alerts."
            % alert_file)
    return ops_file


def _distinct_webhooks(fraud_url: str, ops_url: str) -> str:
    """The two webhooks must not be the same one (B32-L3).

    The same rule as _distinct_destinations, for the same reason, applied to
    the real channels: one Discord channel receiving both audiences undoes the
    separation as surely as one file. Checked only when both are set -- an
    empty one is refused by the channel itself, at the first send.
    """
    if fraud_url and fraud_url == ops_url:
        raise ValueError(
            "FRAUDS_WEBHOOK_URL and OPS_WEBHOOK_URL are the same webhook. The "
            "analyst's channel and the operations channel must be distinct: "
            "an analyst who receives pipeline messages stops reading alerts.")
    return ops_url


def _timeout(value, key: str) -> float:
    """A timeout in seconds, strictly positive."""
    seconds = float(value)
    if seconds <= 0:
        raise ValueError("%s is %r; a timeout must be positive" % (key, value))
    return seconds


def _policy(value) -> str:
    """Read the threshold policy, refusing an unknown one.

    A policy nobody recognises would otherwise fall through to a default, and
    the threshold would then be chosen by a rule nobody declared.
    """
    policy = str(value or "").strip()
    if policy not in _POLICIES:
        raise ValueError(
            "scoring.threshold_policy must be one of %s, read %r"
            % (", ".join(_POLICIES), value))
    return policy


def _share(value) -> float:
    """Read the validation share, refusing a slice that cannot hold a threshold."""
    share = float(value)
    if not 0.05 <= share <= 0.5:
        raise ValueError(
            "scoring.validation_share must sit between 0.05 and 0.5: below "
            "that the slice is too small to choose a threshold on, above it the "
            "model is fitted on too little. Read %r" % value)
    return share


def _under_project(value) -> str:
    """Resolve a declared path to an ABSOLUTE one, against the PROJECT.

    Never against the process's working directory. An Airflow task runs from
    /opt/airflow, so a bare "datasets" landed in /opt/airflow/datasets --
    inside the container, outside the mounted volume. The rows were registered
    in fd_datasets, the acceptance criteria on those rows all passed, and the
    Parquet, the model and the manifest vanished with the container. Only the
    artefact check found it.

    Used by every declared path, not just the dataset root: an alert file
    written to /opt/airflow/runtime/channels/ would disappear exactly the same
    way, and a notification nobody can find has not been delivered.
    """
    path = Path(value)
    if path.is_absolute():
        return str(path)
    return str(Path(__file__).resolve().parent.parent / path)


def storage_root(value) -> str:
    """FRAUD_STORAGE_ROOT checked: empty, or s3://<bucket>[/<prefix>] (B32-L5K).

    Refused rather than guessed: a root without its scheme could be a local
    directory somebody meant, and writing the datasets of the instance there
    would lose them with the container. Here and not in fraud.storage, which
    uses it: this module imports nothing of fraud.
    """
    text = str(value or "").strip().rstrip("/")
    if not text:
        return ""
    if not text.startswith(STORAGE_SCHEME) or len(text) == len(STORAGE_SCHEME):
        raise ValueError(
            "%s is %r: expected s3://<bucket>, or empty to keep the datasets "
            "and the reports on the local disk only." % (_STORAGE_ROOT_ENV, value))
    return text


def _storage_root() -> str:
    """FRAUD_STORAGE_ROOT from the environment, checked."""
    return storage_root(os.environ.get(_STORAGE_ROOT_ENV, ""))


def _datasets_root(value) -> str:
    """Kept as the name load() has always used for the dataset root."""
    return _under_project(value)


def _report_mode(section: dict) -> tuple[str, dt.time, str]:
    """(mode, day_start, schedule) from report.mode and its block.

    One switch, like verdicts.mode: the day and the hour it is delivered move
    together, or a report would be produced before the day it covers is over
    -- which report.Window refuses anyway.
    """
    mode = str(section.get("mode", "nominal"))
    if mode not in _REPORT_MODES:
        raise ValueError("report.mode is %r; expected one of %s"
                         % (mode, ", ".join(_REPORT_MODES)))
    block = section.get(mode)
    if not isinstance(block, dict):
        raise ValueError("report.mode is %r but governance.yml has no "
                         "report.%s block" % (mode, mode))
    text = str(block["day_start"])
    if not re.fullmatch(r"([01][0-9]|2[0-3]):[0-5][0-9]", text):
        raise ValueError("report.%s.day_start is %r; expected HH:MM"
                         % (mode, text))
    hours, minutes = (int(x) for x in text.split(":"))
    return mode, dt.time(hours, minutes), str(block["schedule"])


def declared_report_schedule(path: Path | None = None) -> str:
    """The cadence of dag_daily in the mode in force. GOVERNANCE ONLY.

    Read when Airflow PARSES the DAG file, where load() would also demand the
    connection variables: this reads the one section it needs and nothing
    else, so the DAG and governance.yml cannot drift apart.
    """
    g = yaml.safe_load((path or governance_path()).read_text(encoding="utf-8"))
    return _report_mode(g["report"])[2]


def governance_path() -> Path:
    for p in _CANDIDATES:
        if p and p.is_file():
            return p
    raise FileNotFoundError(
        "governance.yml not found; looked in: %s"
        % ", ".join(str(p) for p in _CANDIDATES if p)
    )


def dags_dir(root: Path, candidates=None) -> Path | None:
    """The first candidate that exists, or None. Relative ones against root.

    The candidates default to DAG_DIRS, read at CALL time so that a test can
    put the container's layout in its place.

    None rather than an exception: the callers are checkers, and "not found,
    looked in ..." is a criterion they report, naming DAG_DIRS.
    """
    for candidate in (DAG_DIRS if candidates is None else candidates):
        path = Path(candidate)
        path = path if path.is_absolute() else Path(root) / path
        if path.is_dir():
            return path
    return None


def load(path: Path | None = None) -> Settings:
    """Read governance.yml, then complete it from the environment."""
    g = yaml.safe_load((path or governance_path()).read_text(encoding="utf-8"))

    # Fail early and name the variable: an empty string here yields
    # "fe_sendauth: no password supplied", which does not say where to look.
    missing = [k for k in _REQUIRED_ENV if not os.environ.get(k)]
    if missing:
        raise EnvironmentError(
            "connection variables missing from the environment: %s. Inside a "
            "container, check they appear in the service's environment section "
            "(docker-compose.yml) and not only in .env; outside one, export "
            "them before running." % ", ".join(missing)
        )

    retention = _retention(g["retention"])
    report_mode, report_day_start, report_schedule = _report_mode(g["report"])
    pg_host, pg_port, pg_sslmode = _connection(os.environ)

    return Settings(
        verdict_mode=str(g["verdicts"]["mode"]),
        verdict_delay_days=int(g["verdicts"]["delay_days"]),
        demo_delay_seconds=int(g["verdicts"]["demo_delay_seconds"]),
        raw_retention_days=retention["raw_events_days"],
        quarantine_retention_days=retention["quarantine_days"],
        airflow_logs_retention_days=retention["airflow_logs_days"],
        purge_max_share=_share_under_one(
            g["purge"]["max_share"], "purge.max_share"),
        purge_schedule=str(g["purge"]["schedule"]),
        decision_threshold=float(g["scoring"]["decision_threshold"]),
        rule_min_amount=float(g["scoring"]["rule_baseline"]["min_amount"]),
        rule_night_hours=_hours(g["scoring"]["rule_baseline"]["night_hours"]),
        drop_features=_columns(g["scoring"].get("drop_features")),
        alert_channel=str(g["notifications"]["channel"]),
        alert_file=_under_project(g["notifications"]["file"]),
        alert_delivery=_delivery(g["notifications"]["delivery"]),
        enforce_capacity=bool(g["notifications"]["enforce_capacity"]),
        ops_channel=str(g["ops"]["channel"]),
        ops_file=_distinct_destinations(
            _under_project(g["notifications"]["file"]),
            _under_project(g["ops"]["file"])),
        ops_window_minutes=int(g["ops"]["window_minutes"]),
        ops_freshness_minutes=int(g["ops"]["freshness_minutes"]),
        ops_max_empty_share=_share_under_one(
            g["ops"]["max_empty_run_share"], "ops.max_empty_run_share"),
        ops_max_rejection_share=_share_under_one(
            g["ops"]["max_rejection_rate"], "ops.max_rejection_rate"),
        ops_max_waiting_minutes=_at_least_one(
            g["ops"]["max_waiting_minutes"], "ops.max_waiting_minutes"),
        ops_max_disk_share=_share_under_one(
            g["ops"]["max_disk_used_share"], "ops.max_disk_used_share"),
        report_timezone=str(g["report"]["timezone"]),
        report_root=_under_project(g["report"]["root"]),
        report_schedule=report_schedule,
        api_endpoint=str(g["realtime"]["endpoint"]),
        api_timeout_s=float(g["realtime"]["timeout_seconds"]),
        poll_budget_s=_poll_budget(g["realtime"]["poll_budget_seconds"],
                                   g["realtime"]["timeout_seconds"]),
        realtime_schedule=str(g["realtime"]["schedule"]),
        clock_tolerance_s=float(g["realtime"]["clock_tolerance_seconds"]),
        threshold_policy=_policy(g["scoring"]["threshold_policy"]),
        **_capacity(g["scoring"]),
        expected_txn_per_day=_positive_rate(g["realtime"]["expected_txn_per_day"]),
        stream_start=_as_utc(g["realtime"]["start_since"], "realtime.start_since"),
        resume_window_s=_window(g["realtime"]["resume_window_seconds"]),
        max_rows_per_run=_at_least_one(g["realtime"]["max_rows_per_run"],
                                       "realtime.max_rows_per_run"),
        cost_false_alert=float(g["scoring"]["cost_false_alert"]),
        validation_share=_share(g["scoring"]["validation_share"]),
        max_amount=float(g["validation"]["max_amount"]),
        systematic_share=float(g["validation"]["systematic_share"]),
        csv_url=g["sources"]["historical_csv"],
        label_horizon=_as_utc(g["labels"]["horizon"]),
        min_positives=int(g["labels"]["min_positives"]),
        datasets_root=_datasets_root(g["datasets"]["root"]),
        dataset_family=str(g["datasets"]["family"]),
        dataset_schema_version=str(g["datasets"]["schema_version"]),
        split_rule=str(g["datasets"]["split_rule"]),
        include_stream=_flag(g["datasets"].get("include_stream", False),
                             "datasets.include_stream"),
        forbidden_fields=_forbidden_fields(g["personal_data"]),
        pepper=os.environ.get("FRAUD_PEPPER", ""),
        producer_auth_token=os.environ.get("PRODUCER_AUTH_TOKEN", "").strip(),
        pg_host=pg_host,
        pg_db=os.environ["POSTGRES_DB"],
        pg_user=os.environ["POSTGRES_USER"],
        pg_password=os.environ["POSTGRES_PASSWORD"],
        report_mode=report_mode,
        report_day_start=report_day_start,
        pg_port=pg_port,
        pg_sslmode=pg_sslmode,
        pg_sslrootcert=os.environ.get("POSTGRES_SSLROOTCERT") or "",
        fraud_webhook_url=os.environ.get("FRAUDS_WEBHOOK_URL", "").strip(),
        ops_webhook_url=_distinct_webhooks(
            os.environ.get("FRAUDS_WEBHOOK_URL", "").strip(),
            os.environ.get("OPS_WEBHOOK_URL", "").strip()),
        ops_heartbeat_url=os.environ.get("OPS_HEARTBEAT_URL", "").strip(),
        ops_schedule=str(g["ops"]["schedule"]),
        storage_root=_storage_root(),
        storage_endpoint=str(g.get("storage", {}).get("endpoint", "")),
        storage_region=str(g.get("storage", {}).get("region", "")),
        webhook_timeout_s=_timeout(
            g["notifications"]["webhook_timeout_seconds"],
            "notifications.webhook_timeout_seconds"),
    )
