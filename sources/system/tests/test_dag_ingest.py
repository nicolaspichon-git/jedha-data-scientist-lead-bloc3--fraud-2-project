"""The shape of the real-time DAG, read from its source.

Block: B3.
Lot: B3-N7.
Competency: B32-C5.
Covers: B32-EI1-01, B32-EC3-02, B32-EC4-03, B32-EC5-04.

Airflow is not installed in the authoring environment, so this reads the file.
A weaker test than running the DAG, and still the one that catches what matters
here: a cadence that no longer matches the declared capacity, a retry on the
only task that must not be retried, or a failure that leaves the run counted as
neither a success nor a failure.
"""
from __future__ import annotations

import ast
from pathlib import Path

from fraud import config

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "airflow" / "dags" / "dag_ingest.py"

# Stage (3c) of diagram 3.3 -- check and raise_and_notify_ops, B3-N9 -- ran
# here until B32-L3 moved it to dag_watch: tests/test_dag_watch.py.
EXPECTED_TASKS = ("poll", "validate", "type_and_feature", "score_batch",
                  "raise_and_notify_fraud", "close_run")


def _body() -> str:
    return SOURCE.read_text(encoding="utf-8")


def _tasks() -> dict:
    """Every @task function of the DAG, with its decorator keywords."""
    tree = ast.parse(_body())
    found = {}
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            name = getattr(decorator, "id", None)
            call = decorator if isinstance(decorator, ast.Call) else None
            if call is not None:
                name = getattr(call.func, "id", None)
            if name != "task":
                continue
            keywords = {}
            if call is not None:
                for keyword in call.keywords:
                    try:
                        keywords[keyword.arg] = ast.literal_eval(keyword.value)
                    except ValueError:
                        keywords[keyword.arg] = "<expression>"
            found[node.name] = keywords
    return found


def _value(node):
    """A literal where possible, and a dict evaluated KEY BY KEY otherwise.

    default_args holds a timedelta, which literal_eval cannot evaluate: an
    all-or-nothing reading would turn the whole dict into a placeholder and the
    retry count with it. That is how the first version of this file failed --
    on itself, not on the DAG.
    """
    if isinstance(node, ast.Dict):
        out = {}
        for key, value in zip(node.keys, node.values):
            try:
                out[ast.literal_eval(key)] = ast.literal_eval(value)
            except ValueError:
                try:
                    out[ast.literal_eval(key)] = "<expression>"
                except ValueError:
                    pass
        return out
    try:
        return ast.literal_eval(node)
    except ValueError:
        return "<expression>"


def _function(name: str) -> str:
    """The source of a module-level function of the DAG."""
    body = _body()
    for node in ast.parse(body).body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return ast.get_source_segment(body, node) or ""
    raise AssertionError("pas de fonction %s dans %s" % (name, SOURCE))


def _calls(source: str) -> set:
    """Every function CALLED in a piece of source, by name.

    Read from the syntax and not from the text: the third time in this project
    that a test grepping for a call matched the docstring explaining why that
    call is not used.
    """
    return {ast.unparse(node.func)
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Call)}


def _dag_callback() -> str:
    """on_failure_callback as written -- a NAME, which no literal_eval reads."""
    body = _body()
    for node in ast.walk(ast.parse(body)):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "dag":
            for keyword in node.keywords:
                if keyword.arg == "on_failure_callback":
                    return ast.unparse(keyword.value)
    return ""


def _dag_keywords() -> dict:
    tree = ast.parse(_body())
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call)
                and getattr(node.func, "id", None) == "dag"):
            return {keyword.arg: _value(keyword.value)
                    for keyword in node.keywords}
    raise AssertionError("aucun appel a @dag dans %s" % SOURCE)


# --- the cadence, and what depends on it --------------------------------------

def test_the_cadence_is_the_declared_one():
    """governance.yml declares it, and config checks the product against
    the DAG must not drift from the declaration."""
    assert _dag_keywords()["schedule"] == config.load().realtime_schedule


def test_only_one_run_at_a_time():
    """One 502 costs 25 s and brings the worst realistic run to about 47 s,
    still inside the minute; two would overrun. A slow run must DELAY the next,
    never run beside it, or two collectors would write the same batch."""
    assert _dag_keywords()["max_active_runs"] == 1


def test_a_run_that_overruns_is_cut_off():
    """Without a timeout, a stuck run at this cadence builds a queue of
    minute-runs behind it."""
    assert "dagrun_timeout" in _dag_keywords()


def test_it_never_backfills():
    """1,440 runs a day: a backfill would try to replay a past it cannot
    collect -- the API returns the transaction of the instant and nothing
    else."""
    assert _dag_keywords()["catchup"] is False


# --- the tasks ----------------------------------------------------------------

def test_the_tasks_are_the_expected_ones():
    assert sorted(_tasks()) == sorted(EXPECTED_TASKS)


def test_the_network_task_is_never_retried():
    """THE asymmetry of this DAG. A retry would make five fresh calls and throw
    the first five away: the API returns the transaction of the instant, so a
    reading not written is a transaction nobody will see again."""
    assert _tasks()["poll"].get("retries") == 0


def test_everything_after_the_poll_may_be_retried():
    """It is replayable from the raw zone, which is why the hand-off goes
    through the table."""
    defaults = _dag_keywords()["default_args"]
    assert defaults["retries"] >= 1


def test_a_failure_closes_the_run_as_failed():
    """WITHOUT THIS THE GUARD OF B3-M1 COUNTS WRONG. It counts state = 'success'
    and state = 'failed'; a run abandoned in 'running' is in neither, so a
    window of 1,440 runs a day could be full of silent failures and look like a
    window with none."""
    assert _dag_callback() == "_mark_failed"
    assert "runs.abandon" in _calls(_function("_mark_failed"))


def test_the_marking_is_not_a_task_with_a_trigger_rule():
    """B3-N9 REPLACED B3-N7's TASK, and this is the regression to guard.

    trigger_rule="one_failed" needs an upstream task in the failed state and
    the scheduler to place one more task. dagrun_timeout fails the RUN and kills
    what is running, so the task could be skipped in exactly the case the
    two-minute timeout exists to catch -- leaving the row in 'running', the hole
    the marking exists to close. The callback fires on the run's failure.
    """
    for name, keywords in _tasks().items():
        assert "trigger_rule" not in keywords, name
    # And nowhere else either -- read from the syntax, not from the text, or
    # the paragraph above would match itself.
    for node in ast.walk(ast.parse(_body())):
        if isinstance(node, ast.Call):
            for keyword in node.keywords:
                assert keyword.arg != "trigger_rule", ast.unparse(node.func)


def test_the_callback_never_raises():
    """A callback that throws loses the run it was closing AND the traceback of
    the failure that called it. Best effort, logged, never propagated."""
    source = _function("_mark_failed")
    tree = ast.parse(source)
    handlers = [handler for node in ast.walk(tree)
                if isinstance(node, ast.Try) for handler in node.handlers]
    assert handlers, "aucun try/except dans _mark_failed"
    assert any(getattr(handler.type, "id", None) == "Exception"
               for handler in handlers)
    assert "log.exception" in source


def test_both_dags_close_a_failure_the_same_way():
    """ONE CONVENTION FOR ONE JOB. dag_load_history has used the callback since
    B3-L2; B3-N7 invented a second mechanism for the same thing, and nothing held the
    two files to the same answer. This does."""
    other = (ROOT / "airflow" / "dags" / "dag_load_history.py").read_text(
        encoding="utf-8")
    assert "on_failure_callback=_mark_failed" in other
    assert "on_failure_callback=_mark_failed" in _body()


def test_the_callback_marks_only_what_nobody_closed():
    """B3-N9 HUNG TWO TASKS AFTER close_run, which records the success. With
    runs.finish the callback would overwrite that success with a failure, and
    the journal would report a failed ingestion while the transactions sit in
    the table -- which B3-M1's guard reads as a reason to refuse training."""
    called = _calls(_function("_mark_failed"))
    assert "runs.abandon" in called
    assert "runs.finish" not in called


# --- B3-N9 / B32-L3: the controls left for dag_watch ----------------------------

def test_the_controls_no_longer_run_in_the_dag_they_watch():
    """A control inside dag_ingest could not say that dag_ingest had stopped:
    a paused DAG or a failing poll runs no control task. They are in dag_watch
    (tests/test_dag_watch.py), and the run ends at close_run."""
    tasks = _tasks()
    assert "check" not in tasks and "raise_and_notify_ops" not in tasks
    called = _calls(_body())
    assert "health.check" not in called
    assert "health.notify_ops" not in called
    wiring = _body()[_body().index("    polled = poll()"):]
    assert "close_run(polled, counts, alerted)" in wiring


def test_the_analyst_task_is_named_for_its_reader():
    """The analyst is told a TRANSACTION was flagged here; the pipeline owner
    is told a STATE OF THE CHAIN changed, by dag_watch."""
    tasks = _tasks()
    assert "raise_and_notify_fraud" in tasks
    assert "raise_and_notify" not in tasks


def test_the_callback_announces_only_a_closure_that_happened():
    """runs.finish logged "run ... closed" even when the UPDATE matched no row
    -- the case where the failure precedes runs.start(). It now returns the
    count, and the callback reports on that count."""
    import inspect

    from fraud import runs

    closing = inspect.getsource(runs.finish)
    assert "closed = cur.rowcount" in closing
    assert "return closed" in closing
    assert "if closed:" in _function("_mark_failed")


# --- the hand-off goes through the raw zone -----------------------------------

def test_every_stage_after_the_poll_rereads_the_raw_zone():
    """Airflow passes JSON between tasks, not Python objects -- and re-polling
    is not an option, since five calls cost about 27 s and the API will never
    return the same five transactions again."""
    body = _body()

    # ONE task touches the network. That is the property; the rest follows.
    assert body.count("stream.fetch_since(") == 1

    # And each stage that needs the records goes back to the table for them --
    # by whichever route fits: validate needs the ENVELOPES, because the clock
    # bound reads our_ms and latency_ms, while type_and_feature needs the rows.
    validate_task = body[body.index("def validate("):
                         body.index("def type_and_feature(")]
    typing_task = body[body.index("def type_and_feature("):
                       body.index("def score_batch(")]
    assert "raw.read_batch(conn, batch_id)" in validate_task
    assert "stream.records_from_raw(conn, batch_id)" in typing_task
    for task_body in (validate_task, typing_task):
        assert "stream.fetch_since(" not in task_body


def test_the_validation_task_keeps_the_clock_bound():
    """B3-N7's first draft called checks.validate_batch on the rows alone, which
    silently dropped CLOCK_IMPLAUSIBLE from the DAG while the manual runner kept
    it -- the rule B3-N0 earned by measuring one reading 818 s out, our own process
    suspended. The envelope carries our_ms and latency_ms; the row does not."""
    body = _body()
    validate_task = body[body.index("def validate("):
                         body.index("def type_and_feature(")]
    assert "stream.validate_raw(" in validate_task
    assert "settings.clock_tolerance_s" in validate_task
    # The rule lives in ONE place, reachable from both doors.
    assert "checks.validate_batch(" not in validate_task


def test_the_quarantined_lines_are_read_back_and_not_carried():
    """A set of line numbers crossing the task boundary as JSON would be a
    second record of something the quarantine table already holds."""
    assert "quarantine.rejected_lines(conn, batch_id)" in _body()


def test_the_counters_close_on_what_reached_the_raw_zone():
    """A FAILED HTTP CALL IS NOT A READ LINE: fd_pipeline_runs carries
    CHECK (n_read = n_valid + n_rejected), and a failed call produced no
    record."""
    body = _body()
    assert "runs.record_counts(" in body
    assert '"n_valid": n_read - rejected_lines' in body


# --- B3-N6's fourth guarantee still holds ----------------------------------------

def test_the_realtime_dag_writes_no_verdict():
    """B3-N6: the write lives in dag_ingest_verdicts, daily, sharing no task with
    the scoring."""
    tree = ast.parse(_body())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                imported.add(alias.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name.split(".")[0])
    assert "truth" not in imported
    assert "verdicts" not in imported
    assert "load_ground_truth" not in _body()


def test_the_scoring_is_a_task_of_its_own():
    """A tracking server that is down must show as a RED TASK and not as a
    warning line inside a green run: the operator who reads `fd-manager
    progress` has to see which stage stopped."""
    assert "score_batch" in _tasks()
    body = _body()
    scoring = body[body.index("def score_batch"):body.index("def raise_and_notify")]
    # No swallowing of the failure inside the task.
    assert "except Exception" not in scoring


def test_the_dag_declares_the_lot_and_the_competencies():
    keywords = _dag_keywords()
    assert "B3-N7" in keywords["tags"]
    assert "B3-S3" in keywords["tags"]


def test_the_module_header_states_the_since_contract():
    """Since B32-L1B the header explains the producer's contract, and no longer
    the five calls a minute of the former API."""
    header = _body()[:_body().index('"""', 10)]
    assert "since" in header and "2,730" in header
    assert "7,200 a day, which is exactly" not in header


# --- the since client, wired in (B32-L1B) -------------------------------------

def _poll_task():
    body = _body()
    return body[body.index("def poll("):body.index("def validate(")]


def test_the_poll_resumes_from_the_raw_zone_and_makes_one_fetch():
    task = _poll_task()
    assert "stream.resume_since(conn, settings.stream_start," in task
    assert task.count("stream.fetch_since(") == 1
    assert task.index("resume_since(") < task.index("fetch_since(")


def test_a_catch_up_is_cut_before_the_raw_zone_is_written():
    task = _poll_task()
    assert "stream.first_rows(fetch.readings, settings.max_rows_per_run)" in task
    assert "stream.write_batch(conn, batch_id, kept)" in task
    assert task.index("first_rows(") < task.index("write_batch(")


def test_the_producer_signals_go_out_after_the_rows_are_committed():
    task = _poll_task()
    assert "health.notify_stream(" in task
    assert task.index("conn.commit()", task.index("write_batch(")) \
        < task.index("health.notify_stream(")


def test_an_empty_answer_is_not_a_failure():
    """Nothing due is normal at night (about 1.6 transactions a minute)."""
    task = _poll_task()
    assert "aucune lecture" not in task
    assert "if fetch.exhausted:" in task and "if not fetch.ok:" in task


# --- XCom ne transporte que du JSON -------------------------------------------

def test_every_task_receiving_the_batch_converts_it_back_to_a_uuid():
    """THE defect of 16 November 2026. XCom carries JSON, so the identifier
    arrives as a string, and raw.read_batch touches .hex first thing: it failed
    on "'str' object has no attribute 'hex'", eleven frames deep, naming neither
    the parameter nor the fix. dag_load_history has converted at the top of
    three tasks since B3-L2; this DAG did not.
    """
    body = _body()
    # score_batch no longer receives the batch: since B32-L4B it scores every
    # typed batch that waits, whatever run received it (see the queue tests).
    bounds = {"validate": "def type_and_feature(",
              "type_and_feature": "def score_batch("}
    for name, following in bounds.items():
        task_body = body[body.index("def %s(" % name):body.index(following)]
        assert 'polled["batch_id"]' in task_body, name
        assert '_uuid.UUID(polled["batch_id"])' in task_body, name
        # And never the raw string handed to a function.
        assert 'batch_id = polled["batch_id"]' not in task_body, name


def test_the_poll_serialises_the_identifier_as_a_string():
    """It must, since XCom is JSON -- which is exactly why the others
    convert."""
    body = _body()
    poll_body = body[body.index("def poll("):body.index("def validate(")]
    assert '"batch_id": str(batch_id)' in poll_body


def test_the_raw_reader_refuses_a_string_and_names_the_fix():
    """A guard where the failure happened, so the next one is a named error
    instead of an AttributeError eleven frames down."""
    import pytest as _pytest

    from fraud import raw

    with _pytest.raises(TypeError, match="uuid.UUID"):
        list(raw.read_batch(None, "4d4fb164-3734-57ff-a04c-01ea278876b8"))


# --- the raw zone is a queue (B32-L4B) ----------------------------------------

def _task_body(name: str, following: str) -> str:
    body = _body()
    return body[body.index("def %s(" % name):body.index("def %s(" % following)]


def test_the_poll_queues_its_batch_in_the_commit_that_writes_it():
    """A batch received and not queued would be the orphan L4B removes."""
    task = _poll_task()
    written = task.index("stream.write_batch(conn, batch_id, kept)")
    queued = task.index("backlog.record_received(conn, batch_id, n_read)")
    committed = task.index("conn.commit()", written)
    assert written < queued < committed


def test_every_processing_stage_drains_the_queue_and_goes_red_on_a_failure():
    """One transaction per batch (drain commits it), stop at the first
    failure, and the failure raised after the loop -- never swallowed."""
    stages = {"validate": ("type_and_feature", "validation"),
              "type_and_feature": ("score_batch", "typage"),
              "score_batch": ("raise_and_notify_fraud", "scoring")}
    for name, (following, stage) in stages.items():
        task = _task_body(name, following)
        assert "backlog.drain(" in task and ", conn)" in task, name
        assert 'drained.raise_if_failed("%s")' % stage in task, name
        assert "except Exception" not in task, name


def test_the_typing_follows_the_queue_and_not_the_runs_batch():
    task = _task_body("type_and_feature", "score_batch")
    assert 'counts["queue"]' in task
    assert "backlog.drain(queue, type_one, conn)" in task
    # The mark commits with the rows and their features.
    assert task.index("features.apply_batch(conn, batch_id)") < \
        task.index("backlog.mark_typed(conn, batch_id)")


def test_the_validation_takes_the_queue_and_always_the_runs_own_batch():
    """Its counters close the run, so the run's batch is validated even beyond
    the cap; only the queue is handed to the typing."""
    task = _task_body("validate", "type_and_feature")
    assert "backlog.to_type(conn, settings.max_rows_per_run)" in task
    assert 'backlog.validation_order(queue, own, polled["n_read"])' in task
    assert '"queue": [str(batch_id) for batch_id in queue]' in task


def test_the_scoring_takes_every_typed_batch_and_loads_no_model_for_nothing():
    task = _task_body("score_batch", "raise_and_notify_fraud")
    assert "backlog.to_score(conn, settings.max_rows_per_run)" in task
    assert 'polled["batch_id"]' not in task
    assert task.index("if not queue:") < task.index("score.load(")
    assert task.index("score.write(conn, rows)") < \
        task.index("backlog.mark_scored(conn, batch_id)")
