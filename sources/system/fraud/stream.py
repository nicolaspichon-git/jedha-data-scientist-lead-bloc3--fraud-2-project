"""Collecting the real-time stream, and putting it in the raw zone untouched.

Block: B3.
Lot: B3-N1.
Competency: B32-C2.
Covers: B32-EE1-01, B32-EE3-01, B32-EI2-01, B32-EC1-01.

EVERY VALUE IS TEXT, and that is not a style choice. Measured in B3-N0: 7 of the
924 cards carry 19 digits and exceed 2**53, so a single float anywhere on the
path turns 4992346398065154184 into 4992346398065154048 -- a different
client_key, therefore a different cardholder, therefore history features
computed against an empty past, silently, on one transaction in eleven.

json.loads(..., parse_int=str, parse_float=str) removes the whole class of
defect rather than protecting one field: no integer and no float ever exists
between the wire and the raw zone. It is also exactly the contract B3-S1's
fetch.read_rows holds for the CSV, so both sources reach fd_raw_events in the
same shape.

THE BODY IS DOUBLE-ENCODED: a JSON string containing JSON. Measured on 57
responses, always. A single decode yields a string, and code that indexes it
gets characters instead of fields.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import requests

if TYPE_CHECKING:
    import psycopg

log = logging.getLogger(__name__)

SOURCE = "current-transactions"

# Measured in B3-N0: a 502 costs 25 s, and it is the expensive failure -- a 429
# costs 0.23 s. A timeout below 26 s would cut off calls that were going to
# succeed.
DEFAULT_TIMEOUT_SECONDS = 35

# Fields the API sends that are NOT part of the transaction: they identify the
# source row, which is useful for measuring the draw and useless for scoring.
KEY_FIELDS = ("index", "trans_num")


@dataclass(frozen=True)
class Reading:
    """One successful call: the row as text, and what we know about the call."""
    row: dict[str, str]
    source_index: str
    trans_num: str
    server_ms: int
    our_ms: int
    latency_s: float
    # The since the call asked for (B32-L1B); None under the former API.
    since_ms: int | None = None

    @property
    def clock_gap_s(self) -> float:
        """How far the server's stamp sits from our clock at the call.

        Measured in B3-N0: the median is +5.1 s, which IS the latency -- the server
        stamps when it answers, we when we call. A gap far beyond the latency
        means one of the two clocks moved.
        """
        return (self.server_ms - self.our_ms) / 1000.0

    def as_payload(self) -> dict:
        """What goes into the raw zone: the row plus the call's provenance.

        WHAT IS STORED, and what is lost. The decoded row and the call's
        provenance, not the verbatim body: the body's only extra information is
        key order and whitespace, neither of which means anything, while the
        values are what a replay needs.
        """
        payload = {
            "row": self.row,
            "source_index": self.source_index,
            "trans_num": self.trans_num,
            "server_ms": self.server_ms,
            "our_ms": self.our_ms,
            "latency_ms": round(1000 * self.latency_s),
        }
        # The since the call asked for, so the raw zone alone can tell a row
        # that was not asked for (B32-L1B). Absent under the former API.
        if self.since_ms is not None:
            payload["since_ms"] = self.since_ms
        return payload

    def server_time(self) -> dt.datetime:
        """current_time read as what it is: epoch MILLISECONDS, UTC.

        Read as seconds it is out of range; read as microseconds it lands in
        1970. Both mistakes are loud, which is a small mercy.
        """
        return dt.datetime.fromtimestamp(self.server_ms / 1000.0,
                                         dt.timezone.utc)


def records_from_raw(conn, batch_id) -> list:
    """The batch's rows, re-read from the raw zone as (line_no, row) pairs.

    WHY EVERY STAGE AFTER THE POLL READS FROM HERE. The raw zone is the only
    durable, append-only copy of what the API said, and it is what lets the
    tasks of B3-N7's DAG hand work to one another: Airflow passes JSON between
    tasks, not Python objects, and asking the producer again would move the
    resume point under the tasks' feet. So the poll is the ONLY task that
    touches the network, and everything downstream is replayable from the
    table.

    MATERIALISED into a list, not yielded. raw.read_batch is a SERVER-SIDE
    cursor and transform.load_transactions uses COPY: a COPY and a FETCH cannot
    share one connection without deadlocking -- which B3-L3 paid for once.

    Unwrapped by row_of, so a caller sees the shape the ingestion saw rather
    than the envelope this module wrote.
    """
    from fraud import raw

    reader = raw.read_batch(conn, batch_id)
    try:
        return [(line_no, row_of(payload)) for line_no, payload in reader]
    finally:
        reader.close()


def row_of(payload: dict) -> dict:
    """The transaction row inside a raw-zone payload of this source.

    THE INVERSE OF Reading.as_payload, and it lives here because this module is
    what wrote the envelope. Reading the raw zone from somewhere else and
    guessing at the shape is how B3-N6's verdict write came to derive every
    identifier from a payload whose current_time sits one level down: the
    identifiers all came back as "<trans_num>:", matched nothing, and four
    verdicts were skipped with a message that read like normal operation.

    Tolerant of a payload that IS a row -- B3-S1's CSV batches are stored that way
    -- so a caller reading a mixed raw zone needs no second branch.
    """
    inner = payload.get("row")
    return inner if isinstance(inner, dict) else payload


def to_row(columns, values) -> dict[str, str]:
    """Pair them up, every value as text. No conversion happens here."""
    return {str(name): "" if value is None else str(value)
            for name, value in zip(columns, values)}


# --- the `since` contract (B32-L1B) ----------------------------------------
#
# The producer of fraud-2 (step-2/producer, B32-D1 section 1.1.6) answers
#
#     GET /current-transactions?since=<epoch ms UTC>
#
# with EVERY transaction due in ]since ; now] -- 0, 1 or more, ordered by
# current_time -- in the same double-encoded split shape as before. One call a
# run is therefore enough, and what a failed call did not deliver is asked for
# again by the next run, from the same since (resume_since): a failure delays
# the rows, it no longer loses them. That changes what each status means:
#
#   200  the rows, possibly none.
#   410  the replay is over (PRODUCER_ON_EXHAUSTED=error). Not retried: it will
#        not come back. dag_ingest turns it into an operations alert.
#   422  since is older than the window the producer keeps
#        (PRODUCER_MAX_WINDOW_SECONDS). Decision 1b of 2026-12-09: ask again from the
#        edge of the window, once, and REPORT the rows skipped as a gap
#        ]since ; edge] -- transactions lost, which dag_ingest records as an
#        operations alert (B32-EI4-01). Losing them silently is the one
#        outcome not allowed.
#   429  the rate limiter. Retried once at once, as before: it costs 0.23 s.
#   5xx, no answer, a body that does not decode
#        a failure. Not retried within the run: the next run asks again from
#        the same since, and nothing is lost.

# How far inside the window the second call of a 422 asks: our clock and the
# producer's are not the same clock, and an edge computed to the millisecond on
# ours could still be a few seconds outside theirs. One minute more of loss in
# exchange for a second call that succeeds.
WINDOW_MARGIN_S = 60


@dataclass(frozen=True)
class Fetch:
    """What one `since` call obtained, successful or not. Never raises.

    since_ms is the since ACTUALLY ASKED: after a 422, the edge of the window,
    and `gap` then holds ]asked ; edge], the milliseconds whose transactions
    are lost. calls counts the HTTP requests, retries included.
    """
    since_ms: int
    status: int | None
    readings: tuple[Reading, ...] = ()
    error: str = ""
    latency_s: float = 0.0
    calls: int = 1
    gap: tuple[int, int] | None = None

    @property
    def ok(self) -> bool:
        return self.status == 200 and not self.error

    @property
    def exhausted(self) -> bool:
        """410: the replay is over. Says so once, and is not retried."""
        return self.status == 410

    @property
    def last_ms(self) -> int | None:
        """The largest current_time received, the next since. None if none."""
        return max((r.server_ms for r in self.readings), default=None)


def _inner(body: str) -> dict:
    """The split object inside a body, decoded once or twice, numbers as text."""
    try:
        outer = json.loads(body)
    except ValueError as problem:
        raise ValueError("body is not JSON: %s" % problem) from problem
    if isinstance(outer, str):
        try:
            inner = json.loads(outer, parse_int=str, parse_float=str)
        except ValueError as problem:
            raise ValueError("the inner JSON does not parse: %s"
                             % problem) from problem
    elif isinstance(outer, dict):
        log.warning("the body was not double-encoded: the API's shape changed")
        inner = json.loads(body, parse_int=str, parse_float=str)
    else:
        raise ValueError("the body decodes to %s, expected a string or an "
                         "object" % type(outer).__name__)
    if not isinstance(inner, dict):
        raise ValueError("the payload is not an object")
    return inner


def decode_rows(body: str) -> tuple[list[str], list[list[Any]]]:
    """Decode a `since` response into (columns, rows), 0 to n rows.

    Refuses rather than guesses, row by row: a row whose length differs from
    the columns' is refused WITH THE WHOLE RESPONSE, not dropped -- keeping the
    others would move since past a row that never reached the raw zone. The
    index of the split shape travels outside the columns, one entry per row,
    and is appended as the column "index".
    """
    inner = _inner(body)
    columns = inner.get("columns")
    data = inner.get("data")
    if not isinstance(columns, list) or not isinstance(data, list):
        raise ValueError("the payload has no columns/data pair")
    index = inner.get("index")
    if not isinstance(index, list) or len(index) != len(data):
        raise ValueError("%d row(s) but %s index entries"
                         % (len(data), len(index) if isinstance(index, list)
                            else "no"))
    rows = []
    for n, values in enumerate(data, start=1):
        if not isinstance(values, list) or len(values) != len(columns):
            raise ValueError(
                "row %d: %d columns and %s values -- a misaligned row would "
                "put an amount in the category column, so the response is "
                "refused" % (n, len(columns), len(values)
                             if isinstance(values, list) else "no"))
        rows.append(list(values) + [str(index[n - 1])])
    return list(columns) + ["index"], rows


def read_readings(body: str, our_ms: int, latency_s: float,
                  since_ms: int | None = None) -> list[Reading]:
    """The Readings of a `since` response, or a ValueError naming the defect.

    Every row must carry a trans_num and an integer current_time: one that does
    not refuses the response, for the reason given in decode_rows. The rows
    share the call's our_ms and latency.
    """
    columns, rows = decode_rows(body)
    readings = []
    for n, values in enumerate(rows, start=1):
        row = to_row(columns, values)
        for field in ("current_time", "trans_num"):
            if not row.get(field):
                raise ValueError("row %d carries no %s" % (n, field))
        try:
            server_ms = int(row["current_time"])
        except ValueError as problem:
            raise ValueError("row %d: current_time is not an integer: %r"
                             % (n, row["current_time"])) from problem
        readings.append(Reading(row=row, source_index=row.get("index", ""),
                                trans_num=row["trans_num"],
                                server_ms=server_ms, our_ms=our_ms,
                                latency_s=latency_s, since_ms=since_ms))
    return readings


def _auth_headers(token: str) -> dict:
    """The header of a private producer, or none for a public one."""
    return {"X-Auth-Token": token} if token else {}


def _detail(response) -> str:
    """The producer's reason for a refusal, short. Never a row: it has none."""
    try:
        detail = response.json().get("detail", "")
    except (ValueError, AttributeError):
        detail = ""
    return str(detail)[:200]


def _get_since(endpoint: str, since_ms: int, limit: int, session,
               timeout: float, wall_s: float | None, token: str = "") -> Fetch:
    """One HTTP call for `since_ms`. Never raises.

    THE WALL-CLOCK BOUND requests does not give. Its timeout is per socket
    operation: a server that trickles bytes resets it at each one, and a DNS
    resolution that hangs is not covered at all. On 18 November 2026 a first
    call stayed open for over two minutes and no log line ever came out. So
    the call runs in a DAEMON thread, abandoned after `wall_s`: a daemon thread
    does not hold the task process open when it exits.
    """
    getter = session.get if session is not None else requests.get

    def one() -> Fetch:
        our_ms = int(time.time() * 1000)
        started = time.monotonic()
        try:
            response = getter(endpoint,
                              params={"since": since_ms, "limit": limit},
                              headers=_auth_headers(token),
                              timeout=timeout)
        except requests.RequestException as problem:
            return Fetch(since_ms, None, error="%s: %s" % (
                type(problem).__name__, problem),
                latency_s=time.monotonic() - started)
        latency = time.monotonic() - started
        if response.status_code in (401, 403):
            # The key, NEVER in the message: only whether one was sent.
            return Fetch(since_ms, response.status_code, latency_s=latency,
                         error="HTTP %d : acces refuse par le producteur (%s)"
                         % (response.status_code,
                            "cle PRODUCER_AUTH_TOKEN refusee" if token else
                            "aucune cle : PRODUCER_AUTH_TOKEN est vide"))
        if response.status_code != 200:
            detail = _detail(response)
            return Fetch(since_ms, response.status_code, latency_s=latency,
                         error="HTTP %d%s" % (response.status_code,
                                              " : " + detail if detail else ""))
        try:
            readings = read_readings(response.text, our_ms, latency,
                                     since_ms)
        except ValueError as problem:
            return Fetch(since_ms, 200, error=str(problem), latency_s=latency)
        return Fetch(since_ms, 200, tuple(readings), latency_s=latency)

    if wall_s is None:
        return one()
    box: list[Fetch] = []
    started = time.monotonic()
    worker = threading.Thread(target=lambda: box.append(one()),
                              name="fraud-since", daemon=True)
    worker.start()
    worker.join(wall_s)
    if box:
        return box[0]
    return Fetch(since_ms, None, latency_s=time.monotonic() - started,
                 error="sans reponse apres %.0f s : appel abandonne" % wall_s)


def fetch_since(endpoint: str, since_ms: int, window_s: float, limit: int,
                timeout: float = DEFAULT_TIMEOUT_SECONDS, session=None,
                token: str = "",
                budget_s: float | None = None,
                now_ms=lambda: int(time.time() * 1000)) -> Fetch:
    """Every transaction due since `since_ms`, in one call (two at most).

    The second call happens on a 429 (retried at once) or a 422 (retried from
    the edge of the window, with the gap reported); never on anything else --
    see the table above. `window_s` is the producer's PRODUCER_MAX_WINDOW_SECONDS as
    governance declares it (realtime.resume_window_seconds).

    `limit` is ALWAYS SENT, and required here: the producer then serves at
    most that many rows, the earliest, cut on a change of millisecond, and its
    `served` counter counts exactly what this client asked for and stored. Its
    own default (100) is deliberately small, so a client that forgot would
    show at once (B32-L1B, 2026-12-09). The system sends
    realtime.max_rows_per_run.

    `token`, when set, is sent as X-Auth-Token: the producer deployed on
    Scaleway is PRIVATE (B32-L5.2) and answers 403 without it. A 401 or a 403
    is a failure like any other -- nothing is lost -- with a message that says
    whether a key was sent, and never the key.

    budget_s bounds the whole fetch, both calls together
    (realtime.poll_budget_seconds): dag_ingest's dagrun_timeout must never
    kill a run before it could record what went wrong -- on 18 November 2026
    a silent API got every run killed by a SIGTERM before a single failure
    was recorded.

    Lot: B32-L1B.
    Competency: B32-C2, B32-C4.
    Covers: B32-EE1-01, B32-EE3-01, B32-EC1-01, B32-EC4-03, B32-EI4-01.
    """
    deadline = None if budget_s is None else time.monotonic() + budget_s

    def call(since: int) -> Fetch | None:
        if deadline is None:
            return _get_since(endpoint, since, limit, session, timeout, None,
                              token)
        left = deadline - time.monotonic()
        if left <= 1.0:
            return None
        return _get_since(endpoint, since, limit, session, min(timeout, left),
                          min(timeout, left) + 1.0, token)

    first = call(since_ms)
    if first is None:
        return Fetch(since_ms, None, calls=0,
                     error="non tente : budget de %.0f s epuise" % budget_s)
    if first.status not in (422, 429):
        _log_fetch(first)
        return first

    if first.status == 429:
        log.info("429, nouvelle tentative immediate")
        since, gap = since_ms, None
    else:
        edge = now_ms() - int(1000 * (window_s - WINDOW_MARGIN_S))
        if edge <= since_ms:
            # The producer refuses a since our clock places inside its window:
            # the two clocks, or the two window settings, disagree. Moving
            # since FORWARD is the only safe direction, so stop here.
            failed = Fetch(since_ms, 422, error=first.error + " -- le bord de "
                           "la fenetre (%d) n'est pas apres since : fenetre "
                           "ou horloges en desaccord" % edge,
                           latency_s=first.latency_s)
            _log_fetch(failed)
            return failed
        log.warning("422 : since %d hors fenetre, reprise au bord %d -- "
                    "transactions perdues entre les deux", since_ms, edge)
        since, gap = edge, (since_ms, edge)

    second = call(since)
    if second is None:
        out = Fetch(since, None, calls=1, gap=gap, latency_s=first.latency_s,
                    error=first.error + " ; second appel non tente : budget "
                    "epuise")
    else:
        out = Fetch(since, second.status, second.readings, second.error,
                    first.latency_s + second.latency_s, calls=2, gap=gap)
    _log_fetch(out)
    return out


def first_rows(readings, limit: int) -> list[Reading]:
    """The first `limit` readings, cut where the next one is strictly later.

    WHY A CATCH-UP IS CUT. The first call after the restart owes every
    transaction since T0 -- days of them, thousands of rows -- and one run must
    still type, score and notify them inside dag_ingest's two minutes. Keeping
    the first rows and writing only those is lossless: the next run's since is
    the last current_time written, and the producer serves the rest again.

    A SAFETY NET SINCE THE PRODUCER CUTS ITSELF (`limit`, sent by
    fetch_since): with a producer that honours it, this keeps everything. It
    stays for one that would not, so the run's budget never rests on the
    source's good behaviour.

    NEVER BETWEEN TWO ROWS OF THE SAME MILLISECOND. The producer answers
    ]since ; now], EXCLUSIVE of since: cutting between two rows that share a
    current_time would make the second one fall on the since and never be
    served again. The cut moves back to the last change of current_time; a
    block of equal stamps longer than the limit is kept whole rather than lost.
    """
    readings = list(readings)
    if limit <= 0 or len(readings) <= limit:
        return readings
    cut = limit
    while cut > 0 and readings[cut].server_ms == readings[cut - 1].server_ms:
        cut -= 1
    if cut == 0:
        cut = limit
        while cut < len(readings) and \
                readings[cut].server_ms == readings[cut - 1].server_ms:
            cut += 1
    return readings[:cut]


def _log_fetch(fetch: Fetch) -> None:
    if fetch.ok:
        log.info("%d transaction(s) depuis %d en %d appel(s), %.1f s",
                 len(fetch.readings), fetch.since_ms, fetch.calls,
                 fetch.latency_s)
    elif fetch.exhausted:
        log.error("410 : le rejeu du producteur est termine (%s)", fetch.error)
    else:
        log.warning("appel since=%d en echec : %s (%.1f s)", fetch.since_ms,
                    fetch.error, fetch.latency_s)


def _verdicts_of(numbered, max_amount: float, tolerance_s: float):
    """The rejects of each record, from (line_no, row, our_ms, latency_s).

    THE ONE PLACE THE STREAM'S VALIDATION LIVES, and it has two callers with
    two shapes: validate() works on Readings held in memory, validate_raw() on
    the envelopes the raw zone gives back. Writing the rule twice is how a
    pipeline comes to validate differently depending on which door it came
    through -- and B3-N7's first draft did exactly that, running validate_batch
    without the clock bound and so dropping CLOCK_IMPLAUSIBLE from the DAG
    while the manual runner kept it.

    checks.validate_batch gives the field and schema rules; the clock bound
    lives in checks.check_clock, because a rule and its reason vocabulary
    belong together.
    """
    from fraud import checks

    rows = [(line_no, row) for line_no, row, *_ in numbered]
    clocks = {line_no: (our_ms, latency_s, since_ms)
              for line_no, _, our_ms, latency_s, since_ms in numbered}
    for line_no, row, rejects in checks.validate_batch(
            rows, max_amount, profile=checks.STREAM_PROFILE):
        our_ms, latency_s, since_ms = clocks[line_no]
        yield line_no, row, list(rejects) + checks.check_clock(
            row, line_no, our_ms, latency_s, tolerance_s, since_ms)


def validate_raw(records, max_amount: float, tolerance_s: float
                 ) -> tuple[list[int], list]:
    """Validate a batch read back from the raw zone.

    records are (line_no, ENVELOPE) pairs -- as raw.read_batch gives them, not
    unwrapped -- because the clock bound needs our_ms and latency_ms, which the
    envelope carries and the row does not.

    Returns (accepted_lines, items), where items is EXACTLY what
    quarantine.write consumes. The payload stored with a reason is the envelope,
    the same thing the raw zone holds, so a quarantined line reads without
    joining anything -- as in validate().

    WHY IT EXISTS. The DAG of B3-N7 hands work between tasks through the database,
    so the task that validates has no Reading objects: it re-reads the raw zone.
    Without this function it would have called checks.validate_batch alone and
    lost the clock bound -- the rule B3-N0 earned by measuring one reading 818 s
    out, our own process suspended.

    latency comes back rounded to the millisecond, which the tolerance of 120 s
    does not notice.

    Lot: B3-N7.
    Competency: B32-C5.
    Covers: B32-EC5-06, B32-EC0-01, B32-EI2-06.
    """
    numbered = []
    envelopes = {}
    for line_no, payload in records:
        envelopes[line_no] = payload
        since = payload.get("since_ms")
        numbered.append((line_no, row_of(payload),
                         int(payload.get("our_ms") or 0),
                         float(payload.get("latency_ms") or 0) / 1000.0,
                         None if since is None else int(since)))

    accepted, items = [], []
    for line_no, row, rejects in _verdicts_of(numbered, max_amount,
                                              tolerance_s):
        if rejects:
            items.append((line_no, envelopes[line_no], rejects))
            log.warning("ligne %d rejetee : %s", line_no,
                        ", ".join(r.reason_code for r in rejects))
        else:
            accepted.append(line_no)

    log.info("%d ligne(s) acceptee(s), %d rejetee(s)",
             len(accepted), len(items))
    return accepted, items


def validate(readings: list[Reading], max_amount: float,
             tolerance_s: float) -> tuple[list[Reading], list]:
    """Split the readings into accepted and rejected.

    Returns (accepted, items) where `items` is EXACTLY what quarantine.write
    consumes: (line_no, payload, rejects) triples. Returning a flat list of
    reasons was the first shape, and it would have needed reshaping at the one
    place that uses it -- the interface is better made to fit the writer B3-S1
    already has.

    Runs checks.validate_batch under STREAM_PROFILE, then the clock bound --
    which lives in checks.py and not here, because a rule and its reason
    vocabulary belong together.

    The line numbers are the ranks the raw zone gave, so a reason written to
    fd_quarantine points at the record that caused it.

    Lot: B3-N2.
    Competency: B32-C5.
    Covers: B32-EC5-06, B32-EC0-01, B32-EI2-06.
    """
    accepted: list[Reading] = []
    items: list[tuple[int, dict, list]] = []
    by_rank = {rank: r for rank, r in enumerate(readings, start=1)}

    numbered = [(rank, r.row, r.our_ms, r.latency_s, r.since_ms)
                for rank, r in enumerate(readings, start=1)]
    for rank, row, rejects in _verdicts_of(numbered, max_amount, tolerance_s):
        reading = by_rank[rank]
        if rejects:
            # The payload stored with the reason is the one the raw zone holds,
            # so a quarantined line can be read without joining anything.
            items.append((rank, reading.as_payload(), rejects))
            log.warning("lecture %d rejetee : %s", rank,
                        ", ".join(r.reason_code for r in rejects))
        else:
            accepted.append(reading)

    log.info("%d lecture(s) acceptee(s), %d rejetee(s)",
             len(accepted), len(items))
    return accepted, items


def valid_records(readings: list[Reading]) -> list[tuple[int, dict[str, str]]]:
    """The accepted readings as transform/truth consume them: (line_no, row).

    The rank is the same one the raw zone and the quarantine use, so the three
    tables speak about the same record by the same number.
    """
    return [(rank, reading.row) for rank, reading in enumerate(readings, start=1)]


def write_batch(conn: "psycopg.Connection", batch_id, readings: list[Reading]
                ) -> int:
    """Put the readings in the raw zone, one record per call.

    Delegates to raw.write_batch, which B3-S1 already wrote: it carries the COPY,
    the declared column types, and the pre-check that makes re-writing a batch
    idempotent instead of doubling it. Reimplementing any of that here would
    give B3-S3 a second raw-zone writer to keep in step with the first.

    line_no comes from that function, as the rank of the reading in the batch.
    There is no line number in a stream, and the rank keeps
    UNIQUE (batch_id, line_no) doing its job.

    Lot: B3-N1.
    Competency: B32-C2.
    Covers: B32-EE3-01, B32-EI2-01.
    """
    from fraud import raw

    return raw.write_batch(conn, batch_id, SOURCE,
                           [reading.as_payload() for reading in readings])


# --- the resume point (B32-L1B) --------------------------------------------

RESUME_QUERY = "stream/resume_since.sql"


def epoch_ms(instant: dt.datetime) -> int:
    """An aware instant as the producer's `since`: epoch MILLISECONDS, UTC.

    Refuses a naive datetime rather than reading it in the machine's zone: an
    hour of offset would ask for an hour of transactions twice, or skip it.
    """
    if instant.tzinfo is None:
        raise ValueError("since needs an aware instant, not %s" % instant)
    return round(instant.timestamp() * 1000)


def since_from(last_ms: int | None, start: dt.datetime) -> int:
    """The `since` of the next call, from what the raw zone already holds.

    The producer answers ]since; now] (D1, section 1.1.6): EXCLUSIVE of since,
    so asking from the last current_time received does not send that row back,
    and nothing between it and now is skipped. A response arrives whole, so two
    rows sharing that millisecond were stored together or not at all.

    T0 (realtime.start_since) when nothing was received yet -- and also when
    the latest stored row is OLDER than T0: that row belongs to an earlier
    replay, and resuming from it would ask the producer for a window it
    refuses (422) or replay transactions of another cycle.
    """
    start_ms = epoch_ms(start)
    if last_ms is None or int(last_ms) < start_ms:
        return start_ms
    return int(last_ms)


def resume_since(conn: "psycopg.Connection", start: dt.datetime,
                 tolerance_s: float) -> int:
    """The `since` of the next call, read from the database and nowhere else.

    WHY NO STATE OF ITS OWN. A position kept in a file, a variable or an Airflow
    XCom can disagree with what was actually written; the raw zone cannot,
    since it IS what was written. A run that failed after the poll has stored
    its rows and the next run resumes after them; a run that failed before
    stored nothing and the next run asks again. Replayable by construction.

    One indexed read (fd_raw_events_stream_time_idx), whatever the size of the
    historical load beside it.

    A ROW FROM THE FUTURE IS SKIPPED (B32-L1B, step 4): one whose current_time
    lies beyond its own call by more than the latency and `tolerance_s`
    (realtime.clock_tolerance_seconds) -- the bound checks.check_clock refuses
    it on. Taken as the resume point, it would make the next since skip every
    transaction due before it. Read from the raw zone alone, so the rule holds
    even when the validation of that batch has not run yet.

    Lot: B32-L1B.
    Competency: B32-C2.
    Covers: B32-EE3-01.
    """
    from fraud import db

    rows = db.query_file(conn, RESUME_QUERY,
                         tolerance_ms=round(1000 * tolerance_s))
    last_ms = rows[0][0] if rows else None
    return since_from(last_ms, start)
