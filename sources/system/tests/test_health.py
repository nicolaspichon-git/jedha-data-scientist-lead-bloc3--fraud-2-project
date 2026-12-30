"""The four controls, and the one property that makes the channel usable.

Block: B3.
Lot: B3-N9.
Competency: B32-C5.
Covers: B32-EC4-03, B32-EC4-06, B32-EC4-02, B32-EC4-11.

The controls are pure functions of a Facts record, so every verdict here is
exercised without a database: fraud/health.py is split this way, which
lets the thresholds be tested against the figures B3-N0 measured rather
than against a mock.

The decisions worth testing are the ones this module makes -- which control
fires at which share, that a red control is announced once and not 1,440 times,
what may travel in an operations payload, and that a send which fails leaves the
state alone so the next run retries. None of them is something PostgreSQL does.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import types
from pathlib import Path

import pytest
import yaml

from fraud import config, health

# The declared list, from the real governance.yml.
FORBIDDEN = config._forbidden_fields(yaml.safe_load(
    config.governance_path().read_text(encoding="utf-8"))["personal_data"])

ROOT = Path(__file__).resolve().parents[1]

# The SELECT's column order. facts_of() unpacks BY POSITION, so a reordering of
# the query would land the rejected lines in the read lines and every share
# would be wrong while every number stayed plausible.
SQL_ORDER = ("seconds_since_success", "runs_ended", "runs_failed", "runs_empty",
             "lines_read", "lines_rejected", "batches_breaking_invariant",
             "batches_waiting", "oldest_waiting_s")

# The declared limits of governance.yml, so the tests judge the SHIPPED values.
LIMIT_S, MAX_EMPTY, MAX_REJECT = 600.0, 0.10, 0.05
MAX_WAIT_S = 600.0
MAX_DISK = 0.85

# The window facts_of() is handed. Explicit instants and not a duration: the
# same query serves B3-N9's rolling hour and B3-S4's calendar day, and only the caller
# knows which it wants.
WINDOW_END = dt.datetime(2026, 11, 16, 17, 0, tzinfo=dt.timezone.utc)
WINDOW_START = WINDOW_END - dt.timedelta(minutes=60)


def _facts(**over):
    """A healthy hour at the declared cadence: 60 runs, one failed, 300 lines."""
    base = dict(dag_id="dag_ingest", window_minutes=60,
                seconds_since_success=30.0, runs_ended=60, runs_failed=1,
                runs_empty=0, lines_read=300, lines_rejected=2,
                batches_breaking_invariant=0)
    base.update(over)
    return health.Facts(**base)


def _settings(channel="log", ops_file="/tmp/ops.jsonl"):
    return types.SimpleNamespace(
        ops_channel=channel, ops_file=str(ops_file), ops_window_minutes=60,
        ops_freshness_minutes=10, ops_max_empty_share=MAX_EMPTY,
        ops_max_rejection_share=MAX_REJECT, ops_max_waiting_minutes=10,
        ops_max_disk_share=MAX_DISK, datasets_root="/nonexistent/runtime/datasets",
        forbidden_fields=FORBIDDEN)


def _verdicts(facts):
    return health._controls(facts, LIMIT_S, MAX_EMPTY, MAX_REJECT, MAX_WAIT_S,
                            MAX_DISK)


def _by_name(facts):
    return {control.control: control for control in _verdicts(facts)}


# --- the four controls are the diagram's four ---------------------------------

def test_the_controls_are_the_four_of_diagram_3_3():
    """The omission this lot repairs. Diagram 3.3 names freshness, empty run,
    rejection rate and volume invariant; the first breakdown of B3-S3 listed five tasks and
    none was the stage carrying them. A control dropped from here must fail a
    test rather than wait for somebody to read the diagram again."""
    assert health.CONTROLS == ("freshness", "empty_run", "rejection_rate",
                               "volume_invariant", "backlog", "disk")
    assert tuple(c.control for c in _verdicts(_facts())) == health.CONTROLS


def test_a_healthy_hour_lights_nothing():
    assert all(not control.alert for control in _verdicts(_facts()))


# --- freshness ----------------------------------------------------------------

def test_a_pipeline_that_never_succeeded_is_an_alert():
    control = _by_name(_facts(seconds_since_success=None))["freshness"]
    assert control.alert
    assert "jamais" in control.detail


def test_freshness_fires_past_the_declared_limit():
    control = _by_name(_facts(seconds_since_success=11 * 60))["freshness"]
    assert control.alert
    # Both figures in the sentence: what was observed and what was declared.
    assert "11" in control.detail and "10" in control.detail


def test_freshness_holds_just_inside_the_limit():
    assert not _by_name(_facts(seconds_since_success=9 * 60))["freshness"].alert


def test_freshness_looks_past_the_window():
    """A day's outage must not read as "no data for an hour". The query asks the
    whole journal for the last success, so the verdict can say how long."""
    control = _by_name(_facts(seconds_since_success=86_400))["freshness"]
    assert control.alert
    assert "1440" in control.detail.replace(" ", "")


# --- empty runs ---------------------------------------------------------------

def test_empty_runs_fire_above_the_declared_share():
    control = _by_name(_facts(runs_ended=60, runs_empty=7))["empty_run"]
    assert control.alert          # 11.7 % > 10 %
    assert "7" in control.detail


def test_a_few_empty_runs_do_not_fire():
    """B3-N0 measured about 5 % of calls failing and a run makes five, so an
    entirely empty run is rare but not impossible. The control must tolerate
    what the measurement predicts."""
    assert not _by_name(_facts(runs_ended=60, runs_empty=5))["empty_run"].alert


def test_no_ended_run_defers_to_the_freshness():
    """Both controls firing on one outage would send two messages for one
    event, and the second says nothing the first did not."""
    control = _by_name(_facts(runs_ended=0, runs_empty=0))["empty_run"]
    assert not control.alert
    assert "fraicheur" in control.detail


# --- rejection rate -----------------------------------------------------------

def test_the_rejection_rate_fires_above_the_declared_share():
    control = _by_name(_facts(lines_read=300, lines_rejected=20))["rejection_rate"]
    assert control.alert          # 6.7 % > 5 %
    assert "scorees" in control.detail


def test_the_measured_floor_does_not_fire():
    """B3-N0 saw one call in 57 (1.75 %) with an 818 s gap, which quarantines on
    the clock tolerance. The normal rate is not zero, and a threshold at zero
    would hold this control in permanent alert -- which is why config refuses
    a share of 0."""
    control = _by_name(_facts(lines_read=5700, lines_rejected=100))["rejection_rate"]
    assert not control.alert


def test_no_line_read_judges_nothing():
    control = _by_name(_facts(lines_read=0, lines_rejected=0))["rejection_rate"]
    assert not control.alert
    assert "rien a juger" in control.detail


# --- volume invariant ---------------------------------------------------------

def test_a_broken_invariant_is_an_alert():
    control = _by_name(_facts(batches_breaking_invariant=2))["volume_invariant"]
    assert control.alert
    assert "nulle part" in control.detail


def test_closing_counters_light_nothing():
    assert not _by_name(_facts())["volume_invariant"].alert


# --- the shares are computed, not guessed -------------------------------------

def test_the_shares_are_zero_rather_than_undefined_when_nothing_happened():
    """A division by zero inside a control would turn a quiet window into a
    red task -- the control failing the run it watches."""
    facts = _facts(runs_ended=0, runs_empty=0, lines_read=0, lines_rejected=0)
    assert facts.empty_share == 0.0
    assert facts.rejection_share == 0.0


def test_controls_refuses_to_return_a_different_set():
    """The order and the membership are asserted inside controls() itself, so a
    control removed in a hurry fails loudly here rather than silently there."""
    saved = health._freshness
    try:
        health._freshness = lambda facts, limit: health.Control(
            "fraicheur", health.OK, "renamed")
        with pytest.raises(AssertionError, match="diagram 3.3"):
            _verdicts(_facts())
    finally:
        health._freshness = saved


# --- THE property: on transition, never on condition --------------------------

def test_a_control_that_stays_red_is_announced_once_not_1440_times():
    """The reason fd_ops_state exists, and the arithmetic that justifies the
    whole table: the DAG runs 1,440 times a day, so notifying on the CONDITION
    would send 1,440 identical messages and the channel would be ignored by the
    second day. B3-N5's capacity policy does not help -- it caps the volume of a
    day's fraud alerts, which is a different failure."""
    facts = _facts(seconds_since_success=3600)       # freshness red, and stays
    stored, sent = {}, 0
    for _ in range(1440):
        changed = health.transitions(_verdicts(facts), stored)
        sent += len(changed)
        for change in changed:                       # send, THEN record
            stored[change.control] = change.state
    assert sent == 1
    assert stored == {"freshness": health.ALERT}


def test_the_return_to_green_is_announced_too():
    """An operator told that ingestion stopped and never told it resumed has to
    go and look, which is the pull model this channel exists to replace."""
    stored = {"freshness": health.ALERT}
    changed = health.transitions(_verdicts(_facts()), stored)
    assert [c.control for c in changed] == ["freshness"]
    assert changed[0].state == health.OK


def test_an_unrecorded_control_counts_as_ok():
    """What makes the first run of a healthy pipeline silent, and what keeps
    1,440 daily runs from writing to the table for nothing."""
    assert health.transitions(_verdicts(_facts()), {}) == []


def test_two_controls_changing_make_two_messages():
    facts = _facts(seconds_since_success=3600, batches_breaking_invariant=1)
    changed = health.transitions(_verdicts(facts), {})
    assert sorted(c.control for c in changed) == ["freshness", "volume_invariant"]


# --- what an operations payload may carry -------------------------------------

def _report(facts=None, transitions=None):
    facts = facts or _facts()
    verdicts = _verdicts(facts)
    changed = transitions if transitions is not None else health.transitions(
        verdicts, {})
    return {"dag_id": facts.dag_id, "run_id": "manual__2026-11-16T16:00:00",
            "window_minutes": facts.window_minutes, "facts": facts.as_dict(),
            "controls": [v.as_dict() for v in verdicts],
            "transitions": [c.as_dict() for c in changed],
            "in_alert": sum(1 for v in verdicts if v.alert)}


def test_the_payload_holds_only_the_declared_fields():
    report = _report(_facts(seconds_since_success=3600))
    payload = health.payload_of(
        health.Transition(*report["transitions"][0].values()), report, FORBIDDEN)
    assert set(payload) == set(health._OPS_FIELDS)


def test_the_transition_travels_as_became_and_not_as_state():
    """Found by the whitelist refusing the payload.
    The forbidden fields hold
    "state" -- the CARDHOLDER'S US state, one of the thirteen identifying
    columns of the source. A key named "state" would mean the control's state
    in the operations file and a person's address in the alert file, and a
    consumer reading both with one schema would read one as the other."""
    assert "state" in FORBIDDEN
    assert "state" not in health._OPS_FIELDS
    report = _report(_facts(seconds_since_success=3600))
    payload = health.payload_of(
        health.Transition("freshness", health.ALERT, "d"), report, FORBIDDEN)
    assert payload["became"] == health.ALERT
    assert "state" not in payload


def test_no_transaction_travels_on_the_operations_channel():
    """NOT because these fields are personal -- they are not. Because an
    operations channel accumulating them would become a second, unmanaged copy
    of the alert stream, outside the capacity policy and outside the queue the
    analyst reads."""
    for name in ("txn_id", "amt", "merchant", "score", "threshold"):
        assert name in health._TRANSACTION_FIELDS

    report = _report(_facts(seconds_since_success=3600))
    payload = health.payload_of(
        health.Transition("freshness", health.ALERT, "d"), report, FORBIDDEN)
    body = json.dumps(payload)
    for name in (*FORBIDDEN, *health._TRANSACTION_FIELDS):
        assert '"%s"' % name not in body


def test_a_forbidden_field_smuggled_through_the_facts_is_refused():
    report = _report(_facts(seconds_since_success=3600))
    report["facts"]["txn_id"] = "abc:1794792372826"
    with pytest.raises(AssertionError, match="analyst"):
        health.payload_of(health.Transition("freshness", health.ALERT, "d"),
                          report, FORBIDDEN)


def test_a_free_text_fact_is_refused():
    """The facts of this payload are counts. A free-text field here is exactly
    how a transaction would arrive -- in a "detail" nobody reviewed."""
    report = _report(_facts(seconds_since_success=3600))
    report["facts"]["note"] = "cc_num 4532..."
    with pytest.raises(AssertionError, match="counts"):
        health.payload_of(health.Transition("freshness", health.ALERT, "d"),
                          report, FORBIDDEN)


# --- the channel --------------------------------------------------------------

def test_an_unknown_channel_is_refused_rather_than_defaulted():
    with pytest.raises(ValueError, match="ops.channel"):
        health.channel_of("pigeon")


def test_the_file_channel_writes_to_the_operations_path(tmp_path):
    """And nowhere near the analyst's. The two share one implementation of
    "append a JSON line" and nothing else."""
    ops = tmp_path / "deep" / "ops.jsonl"
    health._send_file({"control": "freshness"}, _settings(ops_file=ops))
    assert json.loads(ops.read_text(encoding="utf-8").strip()) == {
        "control": "freshness"}
    assert not (tmp_path / "alerts.jsonl").exists()


def test_the_journal_channel_separates_the_two_audiences(caplog):
    """One grep separates them even when both channels are the journal."""
    import logging
    with caplog.at_level(logging.ERROR, logger="fraud.health"):
        health._send_log({"control": "freshness"}, _settings())
    assert "EXPLOITATION" in caplog.text


# --- send, then record --------------------------------------------------------

class _Fake:
    """A connection answering the two queries this module runs."""

    def __init__(self, stored=None):
        self.stored = dict(stored or {})
        self.recorded = []
        self.journaled = []
        self.commits = 0
        self.order = []

    def commit(self):
        self.commits += 1
        self.order.append("commit")

    def cursor(self):
        """Only rolling_window() uses one: it asks the server for its clock,
        because the container's and the server's can differ and the journal's
        timestamps are the server's."""
        fake = self

        class _Cursor:
            def __enter__(self): return self
            def __exit__(self, *exc): return False

            def execute(self, sql, params=None):
                fake.order.append("query:now")
                self.row = (WINDOW_START, WINDOW_END)

            def fetchone(self):
                return self.row

        return _Cursor()


class _patched:
    """Replace fraud.db's two entry points, and optionally break the channel.

    A context manager and not an autouse fixture: the restoration belongs to
    the same three lines as the patch.
    """

    def __init__(self, fake, facts=None, breaking=False):
        self.fake = fake
        self.facts = facts or _facts()
        self.breaking = breaking

    def __enter__(self):
        fake, facts = self.fake, self.facts
        self.saved = (health.db.query_file, health.db.execute_file,
                      health._CHANNELS["log"], health._disk_facts)

        def query_file(conn, relative, **params):
            conn.order.append("query:%s" % relative)
            if relative == health._STATE_SQL:
                return [(name, state, None, "")
                        for name, state in conn.stored.items()]
            if relative == health._FACTS_SQL:
                return [tuple(getattr(facts, name) for name in SQL_ORDER)]
            raise AssertionError("requete inattendue : %s" % relative)

        def execute_file(conn, relative, **params):
            conn.order.append("execute:%s" % relative)
            if relative == health._JOURNAL_SQL:
                conn.journaled.append(params)
                return 1
            assert relative == health._RECORD_SQL
            conn.recorded.append(params)
            return 1

        def send(payload, settings):
            fake.order.append("send:%s" % payload["control"])
            if self.breaking:
                raise OSError("read-only file system")

        health.db.query_file = query_file
        health.db.execute_file = execute_file
        health._CHANNELS["log"] = send
        # The disks of the machine running the tests are not the instance's:
        # left out, so a full test disk cannot turn a verdict red.
        health._disk_facts = lambda settings: {}
        return fake

    def __exit__(self, *exc):
        (health.db.query_file, health.db.execute_file,
         health._CHANNELS["log"], health._disk_facts) = self.saved
        return False


def test_the_message_goes_out_before_the_state_is_recorded():
    """THE ORDER, and the reason is B3-N5's turned around: recording first would
    mark the control as announced while nobody was told, and no later run would
    announce it -- there would no longer be a transition to see. That failure is
    silent and PERMANENT; a duplicate is neither."""
    fake = _Fake()
    with _patched(fake, facts=_facts(seconds_since_success=3600)):
        report = health.check(fake, _settings(), "dag_ingest", "r1")
        sent = health.notify_ops(fake, _settings(), report)
    assert sent["sent"] == 1
    assert fake.order.index("send:freshness") < fake.order.index(
        "execute:%s" % health._RECORD_SQL)


def test_a_failed_send_records_nothing_so_the_next_run_retries():
    fake = _Fake()
    with _patched(fake, facts=_facts(seconds_since_success=3600),
                  breaking=True):
        report = health.check(fake, _settings(), "dag_ingest", "r1")
        sent = health.notify_ops(fake, _settings(), report)
    assert (sent["sent"], sent["failed"]) == (0, 1)
    assert fake.recorded == [] and fake.journaled == []
    assert fake.commits == 0


def test_the_state_is_committed_per_transition():
    """A crash is then bounded to one repeated message instead of all of them."""
    fake = _Fake()
    facts = _facts(seconds_since_success=3600, batches_breaking_invariant=1)
    with _patched(fake, facts=facts):
        report = health.check(fake, _settings(), "dag_ingest", "r1")
        health.notify_ops(fake, _settings(), report)
    assert fake.commits == 2


def test_check_raises_on_nothing_a_control_found():
    """A red control is the output, not an error: failing the run on one would
    stop the ingestion the control exists to watch."""
    fake = _Fake()
    facts = _facts(seconds_since_success=86_400, runs_ended=60, runs_empty=60,
                   lines_read=10, lines_rejected=10,
                   batches_breaking_invariant=9)
    with _patched(fake, facts=facts):
        report = health.check(fake, _settings(), "dag_ingest", "r1")
    assert report["in_alert"] == 4


# --- the query and the reader agree on the column order -----------------------

def test_the_facts_are_read_in_the_order_the_query_returns_them():
    """facts_of() unpacks BY POSITION. A reordered SELECT would land the
    rejected lines in the read lines and every share would be wrong while every
    number stayed plausible -- the failure mode of to_alert() in B3-N5, which is
    guarded the same way."""
    text = (ROOT / "sql" / "checks" / "pipeline_health.sql").read_text(
        encoding="utf-8")
    code = "\n".join(line for line in text.splitlines()
                     if not line.lstrip().startswith("--"))
    # The OUTER select only: the CTEs above it carry aliases of their own, and
    # reading those put "instant" at the head of the column order the first
    # time the query grew a CTE.
    outer = code[code.rindex("\nSELECT\n"):]
    assert tuple(re.findall(r"AS\s+(\w+)", outer)) == SQL_ORDER

    fake = _Fake()
    expected = _facts(seconds_since_success=611.0, runs_ended=59, runs_failed=3,
                      runs_empty=4, lines_read=281, lines_rejected=7,
                      batches_breaking_invariant=1)
    with _patched(fake, facts=expected):
        read = health.facts_of(fake, "dag_ingest", WINDOW_START, WINDOW_END)
    for name in SQL_ORDER:
        assert getattr(read, name) == getattr(expected, name), name


def test_the_report_is_json_serialisable():
    """It crosses an XCom boundary, which carries JSON and not Python objects --
    the defect of 16 November 2026, one task earlier in this same DAG."""
    fake = _Fake()
    with _patched(fake, facts=_facts(seconds_since_success=3600)):
        report = health.check(fake, _settings(), "dag_ingest", "r1")
    assert json.loads(json.dumps(report))["in_alert"] == 1


def test_the_rendering_is_one_line():
    fake = _Fake()
    with _patched(fake, facts=_facts(seconds_since_success=3600)):
        report = health.check(fake, _settings(), "dag_ingest", "r1")
    line = health.render(report)
    assert "\n" not in line
    # Out of len(CONTROLS): the four of diagram 3.3 and the queue (B32-L4B).
    assert "1/%d" % len(health.CONTROLS) in line


def test_the_facts_of_a_payload_are_only_numbers():
    """Found by payload_of() refusing its own report. Facts.as_dict() carried
    dag_id, a string, among the counts -- and the rule that keeps free text out
    of this payload is the rule that keeps a transaction out of it. The DAG's
    name is identity, not a fact about health, and the payload carries it at the
    top level once."""
    facts = _facts().as_dict()
    assert "dag_id" not in facts
    for name, value in facts.items():
        assert value is None or isinstance(value, (int, float)), name


# --- one query, two windows ----------------------------------------------------

def test_the_window_is_the_callers_and_the_query_holds_no_clock():
    """Found while implementing B3-P2, and it was a defect of B3-P0's own decision.
    The report reuses this query for its section 4, and the query anchored its
    window on now() -- so a replay of 3 November would have reported the health
    of today. The central trap of B3-S4, in the file B3-S4 was told to reuse.

    The bounds are parameters now, and the instant of reference is one too. The
    control task passes null for as_of and gets the DATABASE clock, which is the
    right one for a freshness reading; the report passes explicit instants and
    is replayable.
    """
    sql = (ROOT / "sql" / "checks" / "pipeline_health.sql").read_text(
        encoding="utf-8")
    code = "\n".join(line for line in sql.splitlines()
                     if not line.lstrip().startswith("--"))
    assert "%(window_start)s" in code and "%(window_end)s" in code
    assert "%(window_minutes)s" not in code
    # now() survives only inside the coalesce that makes as_of optional.
    assert code.count("now()") == 1
    assert "coalesce(%(as_of)s::timestamptz, now())" in code


def test_the_window_in_the_facts_is_derived_from_the_bounds():
    """So a report covering a day reports 1 440 minutes without being told."""
    fake = _Fake()
    start = dt.datetime(2026, 11, 16, tzinfo=dt.timezone.utc)
    end = start + dt.timedelta(days=1)
    with _patched(fake, facts=_facts()):
        read = health.facts_of(fake, "dag_ingest", start, end)
    assert read.window_minutes == 1440


def test_the_control_task_asks_the_server_for_its_clock():
    """And not the container's: the journal's timestamps are the server's."""
    fake = _Fake()
    with _patched(fake, facts=_facts(seconds_since_success=3600)):
        health.check(fake, _settings(), "dag_ingest", "r1")
    assert "query:now" in fake.order


# --- the journal of the channel (B3-S6/B3-R9) ---------------------------------------

def test_a_sent_message_is_journaled_with_its_state_in_one_transaction():
    """Record, journal, commit: a state without its journal row would be a
    message the dashboard never saw."""
    fake = _Fake()
    with _patched(fake, facts=_facts(seconds_since_success=3600)):
        report = health.check(fake, _settings(), "dag_ingest", "r1",
                              run_dag_id="dag_watch")
        health.notify_ops(fake, _settings(), report)
    steps = [s for s in fake.order if s.startswith(("send:", "execute:", "commit"))]
    assert steps == ["send:freshness", "execute:%s" % health._RECORD_SQL,
                     "execute:%s" % health._JOURNAL_SQL, "commit"]
    row = fake.journaled[0]
    assert (row["control"], row["state"], row["channel"]) == ("freshness", "alert", "log")
    # B32-L3: (dag_id, run_id) is the run that looked, the watcher's own; the
    # DAG the message is about is watched_dag. One field held both before.
    assert (row["dag_id"], row["run_id"]) == ("dag_watch", "r1")
    assert row["watched_dag"] == "dag_ingest"
    assert (fake.recorded[0]["dag_id"], fake.recorded[0]["run_id"]) == \
        ("dag_watch", "r1")
    facts = json.loads(row["facts"])
    assert all(v is None or isinstance(v, (int, float)) for v in facts.values())


def test_the_journal_insert_casts_what_psycopg_leaves_untyped():
    code = (ROOT / "sql" / "ops" / "journal_notification.sql").read_text(encoding="utf-8")
    assert "%(facts)s::jsonb" in code and "%(window_minutes)s::integer" in code


def test_the_journal_is_append_only_for_its_writer():
    ddl = (ROOT / "sql" / "ddl" / "135_ops_notifications.sql").read_text(encoding="utf-8")
    assert "GRANT SELECT, INSERT ON fd_ops_notifications TO fd_ingest" in ddl
    assert "REVOKE UPDATE, DELETE, TRUNCATE ON fd_ops_notifications FROM fd_ingest" in ddl
    assert "fd_ops_notifications_notification_id_seq TO fd_ingest" in ddl


# --- the producer's own signals (B32-L1B) --------------------------------------

def _fetch(**over):
    from fraud import stream
    values = dict(since_ms=1797206400000, status=200, readings=(), error="",
                  latency_s=0.1, calls=1, gap=None)
    values.update(over)
    return stream.Fetch(**values)


def test_a_gap_is_an_alert_naming_the_stretch_lost():
    state, detail, facts, event = health._stream_signal(_fetch(
        gap=(1797206400000, 1797292800000)))
    assert (state, event) == (health.ALERT, True)
    assert "2026-12-14 00:00:00 UTC" in detail and "2026-12-15" in detail
    assert facts == {"lost_from_ms": 1797206400000,
                     "lost_to_ms": 1797292800000}


def test_the_end_of_the_replay_is_a_state_not_an_event():
    state, detail, _, event = health._stream_signal(_fetch(status=410,
                                                           error="HTTP 410"))
    assert (state, event) == (health.ALERT, False) and "410" in detail


def test_a_plain_failure_says_nothing_on_this_channel():
    """A 502 loses nothing; the controls already count the failed run."""
    assert health._stream_signal(_fetch(status=502, error="HTTP 502")) is None


def test_a_gap_is_sent_every_time_even_when_already_in_alert():
    fake = _Fake(stored={health.STREAM: health.ALERT})
    with _patched(fake):
        sent = health.notify_stream(fake, _settings(), "dag_ingest", "r1",
                                    _fetch(gap=(1, 2)))
    assert sent["sent"] == 1 and fake.recorded and fake.journaled


def test_a_410_every_minute_is_one_message():
    fake = _Fake(stored={health.STREAM: health.ALERT})
    with _patched(fake):
        sent = health.notify_stream(fake, _settings(), "dag_ingest", "r1",
                                    _fetch(status=410, error="HTTP 410"))
    assert sent["sent"] == 0 and fake.recorded == []


def test_a_healthy_stream_with_no_history_is_silent():
    fake = _Fake()
    with _patched(fake):
        sent = health.notify_stream(fake, _settings(), "dag_ingest", "r1",
                                    _fetch())
    assert sent["sent"] == 0


def test_the_return_to_normal_is_announced():
    fake = _Fake(stored={health.STREAM: health.ALERT})
    with _patched(fake):
        sent = health.notify_stream(fake, _settings(), "dag_ingest", "r1",
                                    _fetch())
    assert sent["sent"] == 1 and fake.recorded[0]["state"] == health.OK


def test_a_failed_send_of_a_gap_is_reported_and_not_recorded():
    fake = _Fake()
    with _patched(fake, breaking=True):
        sent = health.notify_stream(fake, _settings(), "dag_ingest", "r1",
                                    _fetch(gap=(1, 2)))
    assert sent["failed"] == 1 and fake.recorded == [] and fake.journaled == []


def test_the_stream_is_not_one_of_the_four_controls():
    assert health.STREAM not in health.CONTROLS


def test_a_successful_empty_run_is_not_an_empty_run():
    """B32-L1B: nothing due is a quiet minute, not a lost one."""
    from pathlib import Path
    sql = (Path(__file__).resolve().parents[1] / "sql" / "checks"
           / "pipeline_health.sql").read_text(encoding="utf-8")
    assert "state NOT IN ('running', 'success')" in sql


def test_the_stream_has_a_label_where_the_journal_is_shown():
    from fraud import dashboard, report
    assert health.STREAM in dashboard._CONTROL_LABELS
    assert health.STREAM in report.CONTROL_LABELS


# --- the queue (B32-L4B) ------------------------------------------------------

def test_a_batch_waiting_a_few_seconds_is_the_normal_case():
    """Every run's own batch waits between the poll and the scoring."""
    control = _by_name(_facts(batches_waiting=1, oldest_waiting_s=20.0))["backlog"]
    assert not control.alert and "1 lot(s) en attente" in control.detail


def test_a_queue_that_no_longer_drains_is_an_alert():
    """The incident of 17 December: six batches, an hour and a half."""
    control = _by_name(_facts(batches_waiting=6,
                              oldest_waiting_s=5400.0))["backlog"]
    assert control.alert
    assert "6 lot(s)" in control.detail and "90.0 min" in control.detail
    assert "10 min" in control.detail


def test_an_empty_queue_says_so():
    control = _by_name(_facts())["backlog"]
    assert not control.alert and control.detail.startswith("aucun lot")


def test_the_limit_is_the_declared_one():
    """controls_for() reads ops.max_waiting_minutes, not a constant."""
    import types

    settings = types.SimpleNamespace(
        ops_freshness_minutes=10, ops_max_empty_share=MAX_EMPTY,
        ops_max_rejection_share=MAX_REJECT, ops_max_waiting_minutes=120,
        ops_max_disk_share=MAX_DISK)
    facts = _facts(batches_waiting=2, oldest_waiting_s=5400.0)
    verdict = {c.control: c for c in health.controls_for(facts, settings)}
    assert not verdict["backlog"].alert


def test_the_queue_is_read_at_the_instant_of_reference():
    """A morning report replayed tomorrow must say what was waiting this
    morning: the stages are compared with the instant, not read as columns."""
    text = (ROOT / "sql" / "checks" / "pipeline_health.sql").read_text(
        encoding="utf-8")
    code = "\n".join(line for line in text.splitlines()
                     if not line.lstrip().startswith("--"))
    waiting = code[code.index("waiting AS ("):code.index("recent AS (")]
    for clause in ("w.received_at < (SELECT instant FROM at)",
                   "w.skipped_at > (SELECT instant FROM at)",
                   "w.typed_at  > (SELECT instant FROM at)",
                   "w.scored_at > (SELECT instant FROM at)"):
        assert clause in waiting, clause


# --- the disks (B32-L3) -------------------------------------------------------

GB = 10 ** 9


def test_disks_not_measured_are_said_so_and_never_red():
    """A replayed morning report reads the journal, not today's disks."""
    control = _by_name(_facts())["disk"]
    assert not control.alert and control.detail.startswith("non mesure")


def test_a_system_disk_past_the_limit_is_an_alert():
    """17 December: the system disk full, nothing said so."""
    control = _by_name(_facts(disk_system_used_share=0.92,
                              disk_system_free_bytes=2 * GB,
                              disk_data_used_share=0.03,
                              disk_data_free_bytes=17 * GB))["disk"]
    assert control.alert
    assert "disque systeme 92 %" in control.detail
    assert "disque systeme au-dela de la limite declaree de 85 %" in control.detail


def test_a_data_volume_past_the_limit_is_an_alert_too():
    control = _by_name(_facts(disk_system_used_share=0.31,
                              disk_system_free_bytes=19 * GB,
                              disk_data_used_share=0.90,
                              disk_data_free_bytes=2 * GB))["disk"]
    assert control.alert and "volume de donnees au-dela" in control.detail


def test_disks_under_the_limit_are_ok_and_say_what_is_left():
    control = _by_name(_facts(disk_system_used_share=0.31,
                              disk_system_free_bytes=19 * GB))["disk"]
    assert not control.alert
    assert control.detail == "disque systeme 31 % occupe (19.0 Go libres)"


def test_the_data_volume_is_measured_only_when_it_is_another_disk(tmp_path):
    """In the dashboard's container runtime/ is a directory of the overlay:
    the same disk twice would read as two."""
    import types

    (tmp_path / "runtime" / "datasets").mkdir(parents=True)
    settings = types.SimpleNamespace(
        datasets_root=str(tmp_path / "runtime" / "datasets"))
    measured = health._disk_facts(settings)
    assert 0 < measured["disk_system_used_share"] < 1
    assert measured["disk_system_free_bytes"] > 0
    import os
    if os.stat(tmp_path).st_dev == os.stat("/").st_dev:
        assert "disk_data_used_share" not in measured


def test_the_disk_facts_are_numbers_the_channel_accepts():
    facts = _facts(disk_system_used_share=0.3123456, disk_system_free_bytes=19 * GB)
    payload = health.payload_of(health.Transition("disk", health.ALERT, "x"),
                                {"facts": facts.as_dict()}, FORBIDDEN)
    assert payload["facts"]["disk_system_used_share"] == 0.3123



# --- the watcher's sign of life ----------------------------------------------

class _Answer:
    def __init__(self, status):
        self.status_code = status


class _Session:
    def __init__(self, status=200, raising=None):
        self.status, self.raising, self.urls = status, raising, []

    def get(self, url, timeout):
        self.urls.append(url)
        if self.raising is not None:
            raise self.raising
        return _Answer(self.status)


SECRET = "https://hc-ping.com/0000-secret-0000"


def _beat_settings(url=SECRET):
    import types
    return types.SimpleNamespace(ops_heartbeat_url=url, webhook_timeout_s=10.0)


def test_no_url_no_ping():
    session = _Session()
    assert health.heartbeat(_beat_settings(""), session) is False
    assert session.urls == []


def test_the_sign_of_life_goes_out():
    session = _Session()
    assert health.heartbeat(_beat_settings(), session) is True
    assert session.urls == [SECRET]


def test_a_failed_sign_never_shows_its_url():
    import requests

    for session in (_Session(status=404),
                    _Session(raising=requests.ConnectionError(SECRET))):
        with pytest.raises(health.HeartbeatError) as info:
            health.heartbeat(_beat_settings(), session)
        assert SECRET not in str(info.value)
        # Nothing chained either: the original exception holds the URL.
        assert info.value.__cause__ is None
        assert info.value.__context__ is None or info.value.__suppress_context__


def test_the_producer_s_signal_is_journaled_under_dag_ingest_s_own_run():
    """notify_stream is called from dag_ingest's poll: the run that saw the
    signal and the DAG it is about are the same one (B32-L3)."""
    payload = health.payload_of(health.Transition(health.STREAM, health.ALERT,
                                                  "trou"),
                                {"run_id": "r9", "dag_id": "dag_ingest",
                                 "run_dag_id": "dag_ingest",
                                 "window_minutes": None, "facts": {}}, FORBIDDEN)
    assert (payload["dag_id"], payload["run_id"], payload["watched_dag"]) == \
        ("dag_ingest", "r9", "dag_ingest")


def test_a_message_sent_by_hand_names_no_run_but_says_what_it_is_about():
    payload = health.payload_of(health.Transition("backlog", health.ALERT, "x"),
                                {"run_id": None, "dag_id": "dag_ingest",
                                 "window_minutes": None, "facts": {}}, FORBIDDEN)
    assert payload["dag_id"] is None and payload["run_id"] is None
    assert payload["watched_dag"] == "dag_ingest"
