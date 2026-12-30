"""The health of the ingestion pipeline, and telling the operator about it.

Block: B3.
Lot: B3-N9.
Competency: B32-C1, B32-C2, B32-C4.
Covers: B32-EC4-03, B32-EC4-06, B32-EC4-02, B32-EC4-11.

The stage the design had and the code did not. Diagram 3.3 of the project
specifies a third stage of the ingestion DAG -- "(3c) dag_ingest : check" --
carrying four controls (freshness, empty run, rejection rate, volume invariant),
reading the last runs and the last rows, and emitting a "pipeline alert" to an
"ops channel (pipeline owner)". The first breakdown of B3-S3 into tasks listed
five, and none of them was that one, so the stage was never built: the breakdown
recorded its own amputated version of the design as if it were the design.

The traceability table could not see it, which is the part worth remembering.
B32-EC4-03 states three of these four controls in so many words -- "detect the
absence: missing run, zero-row run, stale data" -- and the table showed B32-EC4-03 as
carried by code. It was: by fraud/guard.py, which is B3-S2's training gate. That
code looks at a window, before training, and refuses to train. This module looks
at the last minute, after ingesting, and TELLS SOMEBODY. A requirement can be
satisfied in a traceability table by code that does the job in another process,
at another moment, for another reader, and the table cannot tell the difference.

Gathered, then judged -- the split of guard.py, for the same reason: the
decision becomes a pure function of numbers and can be exercised without a
database. sql/checks/pipeline_health.sql collects the facts; _controls() decides.

Notified on transition, never on condition. The controls run every five
minutes (dag_watch, B32-L3; every minute inside dag_ingest before), so a
control that goes red stays red at every run until somebody acts: on the
condition this channel would send 288 identical messages a day and be ignored
by the second day. fd_ops_state holds the last state of each control and only a
change is sent -- including the change back to green, because an operator told
that ingestion stopped and never told it resumed still has to go and look, which
is the pull model this channel exists to replace.

A different audience, so a different destination. The analyst's channel of B3-N5
notifies a flagged transaction; this one notifies a state of the CHAIN. Routing
pipeline noise into the analyst's queue would poison exactly the queue the
100-alerts-a-day capacity exists to protect -- an analyst who receives pipeline
messages stops reading alerts. The two share one implementation of "append a
JSON line" (notify.append_json_line) and nothing else: not the destination, not
the payload, not the policy.

And no transaction ever travels here. The payload carries a control, a state, a
sentence and counts. _TRANSACTION_FIELDS adds txn_id, amt, merchant, score and
threshold to the forbidden fields of governance.yml: not because they are
personal -- they are not -- but because an operations channel accumulating them
would become a second, unmanaged copy of the alert stream, outside the capacity
policy and outside the analyst's queue.

Run outside the DAG they watch, since B32-L3: dag_watch calls check() and
notify_ops() every five minutes. Inside dag_ingest they could not report that
dag_ingest had stopped -- a paused DAG or a failing poll runs no control task.

A red control is not an error. _controls() returns a verdict; it raises nothing.
A control task that failed the run on a red light would stop the ingestion it
exists to watch, and the DAG-level callback would then mark a successful run as
failed -- which is why runs.abandon() marks only what is still running.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import json
import logging
import os
import shutil
from dataclasses import asdict, dataclass
from pathlib import Path

from fraud import db, notify

__all__ = [
    "OK", "ALERT", "CONTROLS", "WATCHED_DAG", "STREAM", "Facts", "Control",
    "Transition", "HeartbeatError", "facts_of", "measured_facts",
    "controls_for", "transitions", "stored_rows", "stored_state", "journal",
    "payload_of", "channel_of", "rolling_window", "check", "notify_ops",
    "notify_stream", "render", "heartbeat",
]

# Internal, read by the unit tests, not exported:
#   _FACTS_SQL, _STATE_SQL, _RECORD_SQL, _JOURNAL_SQL, _OPS_FIELDS,
#   _TRANSACTION_FIELDS, _freshness, _disk_facts, _controls, _send_log,
#   _send_file, _ops_message, _send_webhook, _CHANNELS, _stream_signal

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_FACTS_SQL = "checks/pipeline_health.sql"
_STATE_SQL = "ops/state.sql"
_RECORD_SQL = "ops/record_state.sql"
_JOURNAL_SQL = "ops/journal_notification.sql"

# What an operations message may hold. A declared whitelist and not "whatever
# the report has", so a later field added to the report cannot leave by this
# door without somebody naming it here.
#
# The transition travels as "became" AND NOT AS "state", and the reason was
# found by the whitelist refusing the payload. The forbidden fields
# (governance.yml, personal_data) hold "state" -- the CARDHOLDER'S US state, one
# of the thirteen identifying columns of the source. A key named "state" would
# therefore mean the control's state in this file and a person's address in the other, and a
# consumer reading both with one schema would read one as the other. "became"
# is also the more accurate word: what is sent is a change, not a condition.
# dag_id is the DAG of run_id, and watched_dag the DAG the message is about
# (B32-L3, 21 December 2026). They were one field: dag_id said "dag_ingest"
# beside the run_id of dag_watch, a pair that named no run -- Airflow's run_id
# is unique within its DAG only. A message sent by hand has no run: both run
# fields are null, watched_dag is still said.
_OPS_FIELDS = ("control", "became", "detail", "run_id", "dag_id", "watched_dag",
               "window_minutes", "raised_at", "facts")

# The transaction's own facts, refused here in addition to the personal fields
# of governance.yml. See the module docstring: the reason is not
# confidentiality, it is that this channel must not become a second copy of the
# alert stream.
_TRANSACTION_FIELDS = ("txn_id", "amt", "merchant", "score", "threshold")

# --- exported constants ------------------------------------------------------

OK, ALERT = "ok", "alert"

# The four controls of diagram 3.3, in the order the diagram names them, then
# the queue of B32-L4B. The tuple is the reference: _controls() returns exactly
# these, and a test compares the two so a control cannot be dropped the way the
# whole stage once was.
CONTROLS = ("freshness", "empty_run", "rejection_rate", "volume_invariant",
            "backlog", "disk")

# The DAG these controls watch, named once. It was spelled in the DAG, in
# report.py, in tools/ops_check.py and in tools/check_s3.py; the dashboard of
# B3-S6 would have been the fifth. tests/test_dashboard_operations.py ties the
# DAG's own _DAG_ID and the tools' defaults to this value.
WATCHED_DAG = "dag_ingest"

STREAM = "stream"


# --- the facts ----------------------------------------------------------------

@dataclass(frozen=True)
class Facts:
    """What the journal knows about the recent runs. No judgement here."""
    dag_id: str
    window_minutes: int
    seconds_since_success: float | None
    runs_ended: int
    runs_failed: int
    runs_empty: int
    lines_read: int
    lines_rejected: int
    batches_breaking_invariant: int
    # B32-L4B: the stream batches waiting to be typed or scored at the instant
    # of reference, and the age of the oldest. Defaults so that a caller built
    # before the queue still constructs its facts.
    batches_waiting: int = 0
    oldest_waiting_s: float | None = None
    # B32-L3 (18 December 2026): the disks, as the process that judges sees
    # them at this instant -- not from the journal, so None wherever they are
    # not measured (a replayed morning report, a caller of facts_of alone).
    disk_system_used_share: float | None = None
    disk_system_free_bytes: int | None = None
    disk_data_used_share: float | None = None
    disk_data_free_bytes: int | None = None

    @property
    def empty_share(self) -> float:
        """Share of ended runs that stored nothing. Zero when none ended."""
        return self.runs_empty / self.runs_ended if self.runs_ended else 0.0

    @property
    def rejection_share(self) -> float:
        """Share of read lines that went to quarantine. Zero when none read."""
        return self.lines_rejected / self.lines_read if self.lines_read else 0.0

    def as_dict(self) -> dict:
        """The COUNTS, JSON-ready: XCom carries JSON, and so does the channel.

        dag_id is deliberately left out, and a test enforces it: payload_of()
        refuses a fact that is not a number, because a free-text field among
        the counts is exactly how a transaction would arrive in a message that
        must carry none. The DAG's name is identity rather than a fact about
        health, and the payload carries it at the top level, once.
        """
        out = asdict(self)
        out.pop("dag_id", None)
        out["empty_share"] = round(self.empty_share, 6)
        out["rejection_share"] = round(self.rejection_share, 6)
        if self.seconds_since_success is not None:
            out["seconds_since_success"] = round(self.seconds_since_success, 1)
        if self.oldest_waiting_s is not None:
            out["oldest_waiting_s"] = round(self.oldest_waiting_s, 1)
        for name in ("disk_system_used_share", "disk_data_used_share"):
            if out[name] is not None:
                out[name] = round(out[name], 4)
        return out


def facts_of(conn, dag_id: str, window_start, window_end, as_of=None) -> Facts:
    """Read the facts of one DAG's runs over an EXPLICIT window.

    The bounds are the caller's, which is what lets this serve two callers that
    need opposite windows: B3-N9's control task wants the last hour before now,
    B3-S4's morning report wants the calendar day it covers and must be replayable.
    as_of=None leaves the instant of reference to the DATABASE clock, which is
    the right one for a freshness reading since the journal's timestamps are the
    server's.
    """
    row = db.query_file(conn, _FACTS_SQL, dag_id=dag_id,
                        window_start=window_start, window_end=window_end,
                        as_of=as_of)[0]
    minutes = round((window_end - window_start).total_seconds() / 60)
    since = row[0]
    return Facts(
        dag_id=dag_id,
        window_minutes=int(minutes),
        seconds_since_success=None if since is None else float(since),
        runs_ended=int(row[1]),
        runs_failed=int(row[2]),
        runs_empty=int(row[3]),
        lines_read=int(row[4]),
        lines_rejected=int(row[5]),
        batches_breaking_invariant=int(row[6]),
        batches_waiting=int(row[7]),
        oldest_waiting_s=None if row[8] is None else float(row[8]),
    )


# --- the judgement, a pure function of the facts ------------------------------

@dataclass(frozen=True)
class Control:
    """One control's verdict, with a sentence an operator can act on."""
    control: str
    state: str
    detail: str

    @property
    def alert(self) -> bool:
        return self.state == ALERT

    def as_dict(self) -> dict:
        return {"control": self.control, "state": self.state,
                "detail": self.detail}


def _freshness(facts: Facts, limit_s: float) -> Control:
    """How long since this pipeline last succeeded.

    Looks at the whole journal and not at the window: "nothing succeeded in the
    last hour" cannot distinguish an hour's outage from a day's, and the
    operator needs to know which.
    """
    if facts.seconds_since_success is None:
        return Control("freshness", ALERT,
                       "aucune execution reussie dans le journal : ce pipeline "
                       "n'a jamais abouti")
    minutes = facts.seconds_since_success / 60
    if facts.seconds_since_success > limit_s:
        return Control("freshness", ALERT,
                       "derniere execution reussie il y a %.0f min, limite "
                       "declaree %.0f min : l'ingestion est interrompue"
                       % (minutes, limit_s / 60))
    return Control("freshness", OK,
                   "derniere execution reussie il y a %.1f min" % minutes)


def _empty_run(facts: Facts, max_share: float) -> Control:
    """Runs that ended having stored nothing, and did not succeed.

    A share and not a count, because B3-N0 measured about 5 % of calls failing: an
    empty minute happens and must not light the channel. A share above a few
    per cent is a different event -- the API down, or the chain stopping
    before close_run.

    A successful empty run is not counted (B32-L1B). Under the producer's
    `since` contract a run that asked and received nothing simply had nothing
    due: about 1.6 transactions a minute at night, so roughly one minute in five
    is empty by Poisson alone. Under the former API that case could not occur
    -- the poll failed a run that read nothing -- so the control means the
    same thing it always did: minutes lost, not minutes quiet.
    """
    if not facts.runs_ended:
        return Control("empty_run", OK,
                       "aucune execution terminee dans la fenetre de %d min : "
                       "c'est la fraicheur qui le dit" % facts.window_minutes)
    share = facts.empty_share
    detail = ("%d execution(s) vide(s) sur %d terminee(s) (%.1f %%), dont %d "
              "en echec" % (facts.runs_empty, facts.runs_ended, 100 * share,
                            facts.runs_failed))
    if share > max_share:
        return Control("empty_run", ALERT,
                       detail + ", au-dela de la part declaree de %.1f %%"
                       % (100 * max_share))
    return Control("empty_run", OK, detail)


def _rejection_rate(facts: Facts, max_share: float) -> Control:
    """Share of read lines sent to quarantine.

    A rise means the stream changed shape -- a renamed field, a clock drifting
    past the tolerance -- and the transactions concerned are not scored. It is
    the control that catches a silent change at the source.
    """
    if not facts.lines_read:
        return Control("rejection_rate", OK,
                       "aucune ligne lue dans la fenetre de %d min : rien a "
                       "juger" % facts.window_minutes)
    share = facts.rejection_share
    detail = ("%d ligne(s) rejetee(s) sur %d lue(s) (%.2f %%)"
              % (facts.lines_rejected, facts.lines_read, 100 * share))
    if share > max_share:
        return Control("rejection_rate", ALERT,
                       detail + ", au-dela de la part declaree de %.2f %% : "
                       "le flux a change de forme et ces transactions ne sont "
                       "pas scorees" % (100 * max_share))
    return Control("rejection_rate", OK, detail)


def _volume_invariant(facts: Facts) -> Control:
    """n_read = rows stored + lines quarantined, per batch.

    The CHECK on fd_pipeline_runs closes n_read against n_valid + n_rejected --
    the counters the run DECLARED. This closes the declaration against what is
    actually in the tables, which is the part no constraint can see.
    """
    broken = facts.batches_breaking_invariant
    if broken:
        return Control("volume_invariant", ALERT,
                       "%d lot(s) ou n_read differe des lignes stockees plus "
                       "les lignes mises en quarantaine : des transactions ont "
                       "ete lues et ne sont nulle part" % broken)
    return Control("volume_invariant", OK,
                   "les compteurs ferment sur tous les lots de la fenetre")


def _backlog(facts: Facts, max_wait_s: float) -> Control:
    """The age of the oldest stream batch still to type or to score (B32-L4B).

    The control the incident of 17 December 2026 lacked. A full disk stopped
    the scoring for an hour and a half; freshness went red because each run
    failed, but nothing said that six batches were waiting, nor since when.
    Since the raw zone is a queue, a run can also SUCCEED while the queue grows
    -- a batch that never completes its scoring, a backlog larger than a run
    can drain -- and then no other control moves at all.

    The AGE and not the count: a batch waits a few seconds in every run, its
    own, between the poll and the scoring. Ten minutes is an anomaly whatever
    the number. A batch the operator SET ASIDE no longer waits: it is in the
    volume invariant, its lines stored nowhere.
    """
    if not facts.batches_waiting or facts.oldest_waiting_s is None:
        return Control("backlog", OK, "aucun lot en attente de typage ou de "
                                      "scoring")
    detail = ("%d lot(s) en attente de typage ou de scoring, le plus ancien "
              "recu il y a %.1f min" % (facts.batches_waiting,
                                        facts.oldest_waiting_s / 60))
    if facts.oldest_waiting_s > max_wait_s:
        return Control("backlog", ALERT,
                       detail + ", au-dela de la limite declaree de %.0f min : "
                       "la file ne se vide plus (fd_stream_batches)"
                       % (max_wait_s / 60))
    return Control("backlog", OK, detail)


def _disk_facts(settings) -> dict:
    """The system disk and the data volume, measured here and now.

    The system disk is "/": in a container, its overlay sits on the host's
    system disk, which holds Docker, the images and the containers' logs --
    the disk that filled up on 17 December 2026. The data volume is the disk
    of runtime/ (Airflow's metadata, its logs, the caches), measured only when
    it IS another disk: in the dashboard's container runtime/ is a directory of
    the overlay, and the same figure twice would read as two disks.
    """
    out = {}
    system = shutil.disk_usage("/")
    out["disk_system_used_share"] = system.used / system.total
    out["disk_system_free_bytes"] = int(system.free)
    data = Path(settings.datasets_root).parent
    try:
        separate = data.is_dir() and os.stat(data).st_dev != os.stat("/").st_dev
    except OSError:
        separate = False
    if separate:
        usage = shutil.disk_usage(data)
        out["disk_data_used_share"] = usage.used / usage.total
        out["disk_data_free_bytes"] = int(usage.free)
    return out


def measured_facts(conn, settings, dag_id: str, window_start, window_end
                   ) -> Facts:
    """The journal's facts and the disks: what the control task judges."""
    facts = facts_of(conn, dag_id, window_start, window_end)
    return dataclasses.replace(facts, **_disk_facts(settings))


def _gigabytes(free: int) -> str:
    return "%.1f Go libres" % (free / 1e9)


def _disk(facts: Facts, max_used_share: float) -> Control:
    """The share of the system disk and of the data volume in use (B32-L3).

    The control that would have announced 17 December. The system disk was
    left at its default size (7.9 GB), filled up over days, and nothing said
    so: the first sign was MLflow failing to stage a model (Errno 28), an hour
    and a half of batches stopped. A threshold below full gives days of notice.
    """
    measured = []
    if facts.disk_system_used_share is not None:
        measured.append(("disque systeme", facts.disk_system_used_share,
                         facts.disk_system_free_bytes))
    if facts.disk_data_used_share is not None:
        measured.append(("volume de donnees", facts.disk_data_used_share,
                         facts.disk_data_free_bytes))
    if not measured:
        return Control("disk", OK, "non mesure ici : les disques se lisent a "
                                   "l'instant present (dag_watch, health)")
    detail = ", ".join("%s %.0f %% occupe (%s)" % (name, 100 * share,
                                                   _gigabytes(free))
                       for name, share, free in measured)
    full = [name for name, share, _ in measured if share > max_used_share]
    if full:
        return Control("disk", ALERT,
                       detail + " : %s au-dela de la limite declaree de "
                       "%.0f %%" % (" et ".join(full), 100 * max_used_share))
    return Control("disk", OK, detail)


def _controls(facts: Facts, freshness_limit_s: float, max_empty_share: float,
              max_rejection_share: float, max_waiting_s: float,
              max_disk_share: float) -> list[Control]:
    """The four controls of diagram 3.3, in its order, then the queue's and
    the disks'."""
    found = [_freshness(facts, freshness_limit_s),
             _empty_run(facts, max_empty_share),
             _rejection_rate(facts, max_rejection_share),
             _volume_invariant(facts),
             _backlog(facts, max_waiting_s),
             _disk(facts, max_disk_share)]
    names = tuple(control.control for control in found)
    if names != CONTROLS:
        raise AssertionError(
            "controls() returned %s; diagram 3.3 names %s" % (names, CONTROLS))
    return found


def controls_for(facts: Facts, settings) -> list[Control]:
    """The controls at the declared limits, read from governance.yml."""
    return _controls(facts,
                     freshness_limit_s=settings.ops_freshness_minutes * 60,
                     max_empty_share=settings.ops_max_empty_share,
                     max_rejection_share=settings.ops_max_rejection_share,
                     max_waiting_s=settings.ops_max_waiting_minutes * 60,
                     max_disk_share=settings.ops_max_disk_share)


# --- the transition -----------------------------------------------------------

@dataclass(frozen=True)
class Transition:
    """A control that CHANGED state. The only thing worth a message."""
    control: str
    state: str
    detail: str

    def as_dict(self) -> dict:
        return {"control": self.control, "state": self.state,
                "detail": self.detail}


def transitions(current: list[Control], stored: dict) -> list[Transition]:
    """What changed since the recorded state.

    A control absent from the recorded state counts as ok, which is what makes
    the first run of a healthy pipeline silent: nothing has transitioned.
    """
    changed = []
    for control in current:
        was = stored.get(control.control, OK)
        if was != control.state:
            changed.append(Transition(control.control, control.state,
                                      control.detail))
    return changed


def stored_rows(conn) -> list[dict]:
    """The recorded state of each control WITH since when and why.

    The same query as stored_state() -- sql/ops/state.sql already returns the
    four columns -- read in full for whoever must say since WHEN a control has
    been red (the dashboard of B3-S6).
    """
    return [{"control": control, "state": state, "since": since,
             "detail": detail}
            for control, state, since, detail in db.query_file(conn, _STATE_SQL)]


def stored_state(conn) -> dict:
    """The recorded state of each control, by name."""
    return {row["control"]: row["state"] for row in stored_rows(conn)}


def _record(conn, transition: Transition, run_id: str | None,
            dag_id: str | None = None) -> None:
    """Record a transition, after its message went out. See sql/ops/.

    dag_id is the DAG of run_id: the run is the pair (B32-L3)."""
    db.execute_file(conn, _RECORD_SQL, control=transition.control,
                    state=transition.state, detail=transition.detail,
                    dag_id=dag_id, run_id=run_id)


def journal(conn, payload: dict, channel: str) -> None:
    """Journal a message that WAS SENT, in fd_ops_notifications (B3-S6/B3-R9).

    From the payload as it left -- checked by payload_of() -- and not from the
    transition: the journal says what the channel received.
    """
    db.execute_file(conn, _JOURNAL_SQL, control=payload["control"],
                    state=payload["became"], detail=payload["detail"],
                    channel=channel, dag_id=payload.get("dag_id"),
                    run_id=payload.get("run_id"),
                    watched_dag=payload.get("watched_dag"),
                    window_minutes=payload.get("window_minutes"),
                    facts=json.dumps(payload.get("facts") or {},
                                     sort_keys=True))


# --- the channel --------------------------------------------------------------

def payload_of(transition: Transition, report: dict,
               forbidden: tuple[str, ...]) -> dict:
    """What the operations channel is handed.

    Built field by field from _OPS_FIELDS and checked against `forbidden`
    (settings.forbidden_fields) and _TRANSACTION_FIELDS here, once, rather than
    left to each channel: a channel that forgot would leak the field with no
    error on our side. The facts are counts, and that they are numbers is
    asserted rather than assumed.
    """
    out = {"control": transition.control,
           "became": transition.state,
           "detail": transition.detail,
           "run_id": report.get("run_id"),
           # The report's dag_id is the DAG it WATCHED; the run is run_dag_id's.
           "dag_id": report.get("run_dag_id"),
           "watched_dag": report.get("dag_id"),
           "window_minutes": report.get("window_minutes"),
           "raised_at": dt.datetime.now(dt.timezone.utc).isoformat(),
           "facts": report.get("facts", {})}

    unexpected = [name for name in out if name not in _OPS_FIELDS]
    if unexpected:
        raise AssertionError(
            "the operations payload holds %s, which OPS_FIELDS does not declare"
            % ", ".join(sorted(unexpected)))
    refused = (*forbidden, *_TRANSACTION_FIELDS)
    leaked = [name for name in (*out["facts"], *out) if name in refused]
    if leaked:
        raise AssertionError(
            "the operations payload holds %s, which belongs to the analyst's "
            "queue and never to this channel" % ", ".join(sorted(set(leaked))))
    for name, value in out["facts"].items():
        if value is not None and not isinstance(value, (int, float)):
            raise AssertionError(
                "facts.%s is %r, and the facts of this payload are counts: a "
                "free-text field here is how a transaction would arrive"
                % (name, value))
    return out


def _send_log(payload: dict, settings) -> None:
    """A structured line in the service journal, at error level.

    Distinct from B3-N5's ALERTE prefix on purpose: one grep separates the two
    audiences even when both channels are the journal.
    """
    log.error("EXPLOITATION %s", json.dumps(payload, sort_keys=True,
                                            ensure_ascii=False))


def _send_file(payload: dict, settings) -> None:
    """One JSON line appended to the declared operations path.

    notify.append_json_line is shared; the path is not. ops.file and
    notifications.file must differ, and config refuses them equal.
    """
    notify.append_json_line(settings.ops_file, payload)


def _ops_message(payload: dict) -> str:
    """The pipeline owner's message: which control, which way, and why.

    Built from the checked payload only (payload_of), so it cannot carry a
    transaction: the guard ran before this function sees anything. The labels
    are the morning report's, so the channel and the report name a control the
    same way.
    """
    from fraud.report import CONTROL_LABELS

    label = CONTROL_LABELS.get(payload["control"], payload["control"])
    if payload["became"] == ALERT:
        head = "\N{LARGE RED CIRCLE} **Exploitation -- %s : alerte**" % label
    else:
        head = ("\N{LARGE GREEN CIRCLE} **Exploitation -- %s : retour à la "
                "normale**" % label)
    return "%s\n%s\n`%s` -- %s" % (head, payload["detail"],
                                     payload.get("watched_dag") or "?",
                                     notify.readable(payload["raised_at"]))


def _send_webhook(payload: dict, settings) -> None:
    """Post to the pipeline owner's Discord channel, THEN journal the line.

    OPS_WEBHOOK_URL, distinct from the analyst's (config refuses them equal).
    The post is notify.post_webhook -- one implementation, two destinations,
    as with append_json_line -- and a failure raises, so notify_ops records
    nothing and the next run sends the transition again.
    """
    notify.post_webhook(settings.ops_webhook_url, _ops_message(payload),
                        settings.webhook_timeout_s)
    notify.append_json_line(settings.ops_file, payload)


_CHANNELS = {"log": _send_log, "file": _send_file, "webhook": _send_webhook}


def channel_of(name: str):
    """The operations channel a name designates, refusing an unknown one."""
    if name not in _CHANNELS:
        raise ValueError(
            "ops.channel is %r; known channels are %s. Another channel (a "
            "pager, a mail) plugs into the same interface -- a function "
            "taking (payload, settings) -- and is declared in fraud/health.py."
            % (name, ", ".join(sorted(_CHANNELS))))
    return _CHANNELS[name]


# --- the two steps the DAG runs -----------------------------------------------

def rolling_window(conn, minutes: int):
    """The last `minutes` before the DATABASE's now, as two instants.

    Read from the server and not from the container: the two clocks can differ,
    and the journal's timestamps are the server's. One round trip, once per run.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT now() - (%s * interval '1 minute'), now()",
                    (minutes,))
        return cur.fetchone()


def check(conn, settings, dag_id: str, run_id: str | None = None,
          run_dag_id: str | None = None) -> dict:
    """Read the facts, judge them, and say what changed. RAISES ON NOTHING.

    dag_id is the DAG WATCHED; run_id and run_dag_id are the run that looks,
    as a pair (B32-L3): dag_watch's own.

    A red control is this function's normal output, not an error: failing the
    run on one would stop the ingestion the control exists to watch.

    Lot: B3-N9.
    Competency: B32-C4.
    Covers: B32-EC4-03.
    """
    start, end = rolling_window(conn, settings.ops_window_minutes)
    facts = measured_facts(conn, settings, dag_id, start, end)
    current = controls_for(facts, settings)
    changed = transitions(current, stored_state(conn))
    return {"dag_id": dag_id, "run_id": run_id, "run_dag_id": run_dag_id,
            "window_minutes": facts.window_minutes,
            "facts": facts.as_dict(),
            "controls": [control.as_dict() for control in current],
            "transitions": [change.as_dict() for change in changed],
            "in_alert": sum(1 for control in current if control.alert)}


def notify_ops(conn, settings, report: dict) -> dict:
    """Send each transition, then record it and journal it. Send, then record.

    The order is B3-N5's and the reason is the same, turned around: recording
    first would mark the control as announced while nobody was told, and no
    later run would announce it -- there would no longer be a transition to
    see. That failure is silent and permanent; a duplicate is neither.

    Lot: B3-N9.
    Competency: B32-C3, B32-C4.
    Covers: B32-EC4-03, B32-EC4-06.
    """
    channel_name = settings.ops_channel
    send = channel_of(channel_name)
    sent, failed = 0, 0

    for change in report.get("transitions", []):
        transition = Transition(change["control"], change["state"],
                                change["detail"])
        payload = payload_of(transition, report, settings.forbidden_fields)
        try:
            send(payload, settings)
        except Exception as problem:            # noqa: BLE001
            # Not recorded: the state stays as it was, so the next run sees the
            # same transition and tries again.
            failed += 1
            log.exception("canal d'exploitation %r en echec sur %s : %s",
                          channel_name, transition.control, problem)
            continue
        # The state and its journal, in one transaction: a state recorded
        # without its journal row would be a message the dashboard never saw.
        _record(conn, transition, report.get("run_id"),
                report.get("run_dag_id"))
        journal(conn, payload, channel_name)
        conn.commit()
        sent += 1

    return {"channel": channel_name, "sent": sent, "failed": failed,
            "transitions": len(report.get("transitions", [])),
            "in_alert": report.get("in_alert", 0)}


# --- the producer's own signals (B32-L1B) -------------------------------------
#
# The source says two things the journal cannot: that transactions were lost
# (a 422, the since fell out of its window) and that it has nothing more to
# give (a 410, the replay is over). Neither is a fact of fd_pipeline_runs, so
# neither is one of the four controls of diagram 3.3: they are read from the
# answer of the call, in the poll, and sent on the same channel under a fifth
# name, STREAM. The poll is also the right place because it is the one task
# that still runs when the source misbehaves -- a 410 fails the poll, and the
# controls downstream never run then.
#
# A loss is an event, sent every time: each 422 loses a different stretch of
# transactions, and each stretch must be on record (B32-EI4-01). The end of
# the replay is a state, sent on transition like the controls: a 410 every
# minute is one message, not 1,440. A successful call after either puts the
# state back to ok -- and says so, as the controls do.


def _stream_signal(fetch) -> tuple[str, str, dict, bool] | None:
    """(state, detail, facts, is_event) for a fetch, or None when it says nothing.

    Pure, so the wording and the numbers are tested without a database.
    """
    if fetch.gap is not None:
        lost_from, lost_to = fetch.gap
        detail = ("transactions perdues entre %s et %s (%.0f min) : le since "
                  "demande etait sorti de la fenetre du producteur (422), la "
                  "lecture a repris au bord de la fenetre"
                  % (_utc(lost_from), _utc(lost_to),
                     (lost_to - lost_from) / 60000))
        return ALERT, detail, {"lost_from_ms": lost_from,
                               "lost_to_ms": lost_to}, True
    if fetch.exhausted:
        return ALERT, ("le producteur a termine son rejeu (410) : plus aucune "
                       "transaction ne sera livree"), {"since_ms":
                                                       fetch.since_ms}, False
    if fetch.ok:
        return OK, ("le producteur livre de nouveau (%d transaction(s) depuis "
                    "%s)" % (len(fetch.readings), _utc(fetch.since_ms))), \
            {"since_ms": fetch.since_ms,
             "transactions": len(fetch.readings)}, False
    return None


def _utc(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S UTC")


def notify_stream(conn, settings, dag_id: str, run_id: str | None,
                  fetch) -> dict:
    """Send what the producer's answer means for the operator. Send, then record.

    The same order and the same failure rule as notify_ops: a send that fails
    is not recorded, and is counted in "failed" for the caller to raise on.

    Lot: B32-L1B.
    Competency: B32-C3, B32-C4.
    Covers: B32-EC4-03, B32-EI4-01.
    """
    channel_name = settings.ops_channel
    signal = _stream_signal(fetch)
    if signal is None:
        return {"channel": channel_name, "sent": 0, "failed": 0}
    state, detail, facts, is_event = signal
    if not is_event and stored_state(conn).get(STREAM, OK) == state:
        return {"channel": channel_name, "sent": 0, "failed": 0}

    transition = Transition(STREAM, state, detail)
    # The producer's signal is seen by dag_ingest's own run, about dag_ingest.
    payload = payload_of(transition, {"run_id": run_id, "dag_id": dag_id,
                                      "run_dag_id": dag_id,
                                      "window_minutes": None, "facts": facts},
                         settings.forbidden_fields)
    try:
        channel_of(channel_name)(payload, settings)
    except Exception as problem:            # noqa: BLE001
        log.exception("canal d'exploitation %r en echec sur %s : %s",
                      channel_name, STREAM, problem)
        return {"channel": channel_name, "sent": 0, "failed": 1}
    _record(conn, transition, run_id, dag_id)
    journal(conn, payload, channel_name)
    conn.commit()
    return {"channel": channel_name, "sent": 1, "failed": 0}


def render(report: dict) -> str:
    """One line per run, never one per control."""
    parts = ["%d/%d controle(s) en alerte"
             % (report.get("in_alert", 0), len(CONTROLS))]
    changed = report.get("transitions", [])
    if changed:
        parts.append("changement(s) : " + ", ".join(
            "%s -> %s" % (change["control"], change["state"])
            for change in changed))
    else:
        parts.append("aucun changement")
    facts = report.get("facts", {})
    if facts.get("seconds_since_success") is not None:
        parts.append("derniere reussite il y a %.1f min"
                     % (facts["seconds_since_success"] / 60))
    return ", ".join(parts)


# --- the watcher's sign of life (B32-L3) --------------------------------------

class HeartbeatError(RuntimeError):
    """A sign of life that did not go out. Its text never holds the URL."""


def heartbeat(settings, session=None) -> bool:
    """Tell an external dead man's switch that the watcher ran to the end.

    Who watches the watcher. dag_watch runs in the scheduler: an instance
    stopped, a scheduler fallen, a dag_watch broken -- and no control runs, so
    no message leaves. Cockpit offers no "instance stopped" alert (checked on
    18 December 2026). The external service expects this ping every five
    minutes and writes to the operator, by another channel than Discord, when
    it stops coming. Called after notify_ops has succeeded, so a broken
    operations channel stops the pings too.

    Returns False when no URL is set. The URL is a secret: an error carries
    the exception's type or the status only, never its text (see notify.py).
    """
    url = settings.ops_heartbeat_url
    if not url:
        return False
    import requests

    getter = session.get if session is not None else requests.get
    try:
        answer = getter(url, timeout=settings.webhook_timeout_s)
    except requests.RequestException as problem:
        raise HeartbeatError("signal de vie injoignable (%s)"
                             % type(problem).__name__) from None
    if answer.status_code >= 300:
        raise HeartbeatError("signal de vie refuse : HTTP %d"
                             % answer.status_code)
    return True
