"""Validation, in two deliberately separated classes.

Block: B3.
Lot: B3-L2.
Competency: B32-C5.
Covers: B32-EC5-01, B32-EC5-02.

B32-EC5-01 looks at one field at a time; B32-EC5-02 looks at the relation between fields of
one record. fd_quarantine.reason_class keeps that separation visible in the data,
and the breakdown by reason (B32-EC5-03) is reported over it.

What the source actually contains, measured over the 1,296,675 rows of
fraudTrain.csv, the historical source since B32-L2 (and over the 555,719 of
fraudTest.csv, the corpus the producer replays, before that), with
tools/profile_source.py, which re-measures them from the cached file:

  - no empty mandatory field, no unreadable amount, timestamp, date of birth or
    coordinate, no duplicate trans_num, no coordinate out of range;
  - amt from 1.00 to 28,948.90, all positive;
  - is_fraud exactly {'0', '1'}, 7,506 frauds for 0.579 %;
  - cc_num always numeric and ALWAYS Luhn-valid, over seven lengths
    (11, 12, 13, 14, 15, 16, 19);
  - unix_time is trans_date_trans_time seven calendar years earlier, same time
    of day, for 100 % of the rows. In days that is 2,556 or 2,557 depending on
    whether a 29 February falls in between: 71.3 % and 28.7 % of fraudTrain,
    and one single day on 2019-02-28, mapped to 2012-02-29.

Two consequences follow, and both are design decisions rather than oversights.

First, the gap between the two time columns is SYSTEMATIC -- once it is
measured as what it is, a calendar shift, and not in days. Counted in days,
fraudTrain's dominant value covers only 71.3 % of the rows, under
systematic_share: the gap would read "sporadic", and the per-record rule would
quarantine every row. Turned into a per-record rule it would quarantine all
1,296,675 rows and B3-S1 would produce nothing. A systematic gap is a source defect: profile_gap() measures it,
the verdict is recorded, and the column is dropped (hypothesis H5 of B32-D1). Only a
sporadic gap belongs in quarantine.

Second, the seven lengths of cc_num are a trait of the synthetic generator, not
a per-record anomaly -- 11 digits is a length no scheme issues, yet those 2,708
numbers pass Luhn. Rejecting on length would discard valid transactions, so
length is recorded, never rejected.
"""
from __future__ import annotations

import collections
import datetime as dt
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Iterable, Iterator

__all__ = [
    "REASON_LABELS", "CLASS_LABELS", "CSV_PROFILE", "STREAM_PROFILE",
    "SourceProfile", "Reject", "check_clock", "check_record", "profile_gap",
    "validate_batch",
]

# Internal, read by the unit tests, not exported:
#   _FIELD, _RECORD, _MISSING_MANDATORY, _SCHEMA_MISSING_COLUMN,
#   _AMT_UNPARSABLE, _AMT_NEGATIVE, _AMT_IMPLAUSIBLE, _TS_UNPARSABLE,
#   _LABEL_INVALID, _CC_NOT_NUMERIC, _COORD_UNPARSABLE, _COORD_OUT_OF_RANGE,
#   _DUPLICATE_TXN_ID, _CC_LUHN_INVALID, _DOB_AFTER_TXN, _TIME_COLUMNS_DIVERGE,
#   _CLOCK_IMPLAUSIBLE, _BEFORE_SINCE, _luhn_ok, _parse_ts, _check_fields,
#   _time_gap

# --- local constants ---------------------------------------------------------

_FIELD, _RECORD = "field", "record"

# Closed vocabulary: a free-text reason cannot be counted, and B32-EC5-03 has to
# report a breakdown by reason.
_MISSING_MANDATORY = "MISSING_MANDATORY"
_SCHEMA_MISSING_COLUMN = "SCHEMA_MISSING_COLUMN"
_AMT_UNPARSABLE = "AMT_UNPARSABLE"
_AMT_NEGATIVE = "AMT_NEGATIVE"
_AMT_IMPLAUSIBLE = "AMT_IMPLAUSIBLE"
_TS_UNPARSABLE = "TS_UNPARSABLE"
_LABEL_INVALID = "LABEL_INVALID"
_CC_NOT_NUMERIC = "CC_NOT_NUMERIC"
_COORD_UNPARSABLE = "COORD_UNPARSABLE"
_COORD_OUT_OF_RANGE = "COORD_OUT_OF_RANGE"
_DUPLICATE_TXN_ID = "DUPLICATE_TXN_ID"
_CC_LUHN_INVALID = "CC_LUHN_INVALID"
_DOB_AFTER_TXN = "DOB_AFTER_TXN"
_TIME_COLUMNS_DIVERGE = "TIME_COLUMNS_DIVERGE"
_CLOCK_IMPLAUSIBLE = "CLOCK_IMPLAUSIBLE"
_BEFORE_SINCE = "BEFORE_SINCE"

_MANDATORY = ("trans_num", "trans_date_trans_time", "cc_num", "merchant",
              "category", "amt", "is_fraud")
_COORDS = (("lat", 90.0), ("long", 180.0), ("merch_lat", 90.0), ("merch_long", 180.0))
_TS_FORMAT = "%Y-%m-%d %H:%M:%S"
_DOB_FORMAT = "%Y-%m-%d"

# The source carries no time zone: trans_date_trans_time is a naive wall clock.
# Comparing it with unix_time, and later storing it as timestamptz, both require
# one to be chosen. UTC is the only non-arbitrary choice, and it is the reading
# the data supports: the two columns share their time of day exactly and differ
# by a whole number of days (2,557), which only holds if the naive column is
# read as UTC. Recorded as a hypothesis -- if the source turns out to be local
# time, every timestamp shifts by the offset and nothing else changes.
_SOURCE_TZ = dt.timezone.utc

# --- exported constants ------------------------------------------------------

# What each code means, for a human reader (the dashboard of B3-S6, lot B3-R7). Next
# to the codes and not in the page: a code added above without a label here
# fails tests/test_dashboard_rejects.py, so the vocabulary and its meaning
# cannot drift apart.
REASON_LABELS = {
    _MISSING_MANDATORY: "champ obligatoire vide",
    _SCHEMA_MISSING_COLUMN: "colonne absente du schéma",
    _AMT_UNPARSABLE: "montant illisible",
    _AMT_NEGATIVE: "montant négatif",
    _AMT_IMPLAUSIBLE: "montant hors de la borne déclarée",
    _TS_UNPARSABLE: "horodatage illisible",
    _LABEL_INVALID: "étiquette de fraude invalide",
    _CC_NOT_NUMERIC: "numéro de carte non numérique",
    _COORD_UNPARSABLE: "coordonnée illisible",
    _COORD_OUT_OF_RANGE: "coordonnée hors des bornes terrestres",
    _DUPLICATE_TXN_ID: "identifiant de transaction en double",
    _CC_LUHN_INVALID: "numéro de carte invalide (Luhn)",
    _DOB_AFTER_TXN: "naissance postérieure à la transaction",
    _TIME_COLUMNS_DIVERGE: "les deux colonnes de temps divergent",
    _CLOCK_IMPLAUSIBLE: "horloge de la source invraisemblable",
    _BEFORE_SINCE: "transaction antérieure au point de reprise demandé",
}
CLASS_LABELS = {_FIELD: "champ", _RECORD: "enregistrement"}


@dataclass(frozen=True)
class SourceProfile:
    """What differs between the CSV and the stream, named rather than branched.

    The rule this enforces: the validation is parameterised by the source, never
    by the absence of a field. `trans_date_trans_time` missing is a defect in a
    CSV line and the normal state of a stream response -- a check that tested
    for its presence would be right in one case and wrong in the other, and
    nothing would say which.

    Three things differ, and the third was nearly missed:

      mandatory       the stream has no trans_date_trans_time and has
                      current_time instead;
      time_field      and its parser: a wall-clock string here, epoch
                      milliseconds there. Left unparameterised, _DOB_AFTER_TXN
                      would silently never fire on the stream -- a check lost
                      without a trace;
      unique_txn_id   on the CSV a repeated trans_num is a duplicate line. On
                      the former API's stream it was a SECOND DRAW of the same
                      source row, two real events. Under the producer of
                      fraud-2 (B32-L1B, decision 1c) every trans_num carries
                      its replay cycle ("-r0", "-r1"...), so a repeated one is
                      a duplicate again, on both sources.

    Lot: B3-N2.
    Competency: B32-C5.
    Covers: B32-EC5-01, B32-EC5-02.
    """
    name: str
    mandatory: tuple[str, ...]
    time_field: str
    time_is_epoch_ms: bool
    unique_txn_id: bool
    has_two_time_columns: bool
    # Whether a record's own identifier is enough to identify an EVENT.
    #
    # On the CSV, trans_num names one line and one transaction. On the former
    # API's stream it named the SOURCE ROW that was drawn, and the same row came
    # back: two draws shared trans_num while being two events, so the time was
    # added to it. Under the producer of fraud-2 the trans_num received is
    # already unique -- the replay cycle is suffixed, the first one included --
    # so since B32-L1B (decision 1c, 2026-12-09) no profile adds the time. The
    # switch stays, with the refusal below, for a source that would need it.
    event_id_includes_time: bool

    def event_id(self, record: dict[str, str]) -> str:
        """The identifier of the EVENT, which is not always the record's own.

        The trans_num received, on both sources since B32-L1B: on the stream it
        reads "<trans_num>-r<cycle>", which says which source row was replayed
        and in which cycle. With event_id_includes_time, "<trans_num>:<time>":
        readable rather than hashed, the value being neither a secret nor
        required to be short.
        """
        own = record.get("trans_num", "").strip()
        if not self.event_id_includes_time:
            return own

        # Refused rather than truncated, and this is not caution. The first
        # version returned "%s:" when the time was missing, which is a VALID
        # STRING: on 2026-11-16 fraud/verdicts.py passed the raw-zone envelope
        # instead of the row it wraps, every identifier came back as
        # "<trans_num>:", not one of them matched a stored transaction, and four
        # verdicts were silently skipped with a message that read like normal
        # operation. A wrong answer, not an error.
        #
        # Every caller works on a VALIDATED record, where check_fields has
        # already required this column, so a missing one here means the caller
        # handed over something that is not a record.
        stamp = record.get(self.time_field, "").strip()
        if not stamp:
            raise ValueError(
                "cannot build the event identifier of a %s record: %r is "
                "absent or empty. The identifier would be %r -- a string that "
                "matches nothing and raises nothing. Keys received: %s"
                % (self.name, self.time_field, "%s:" % own,
                   ", ".join(sorted(record)[:12])))
        return "%s:%s" % (own, stamp)

    def timestamp(self, record: dict[str, str]):
        """The record's instant, read the way this source writes it."""
        raw = record.get(self.time_field, "")
        return _parse_epoch_ms(raw) if self.time_is_epoch_ms else _parse_ts(raw)


CSV_PROFILE = SourceProfile(
    name="csv", mandatory=_MANDATORY, time_field="trans_date_trans_time",
    time_is_epoch_ms=False, unique_txn_id=True, has_two_time_columns=True,
    event_id_includes_time=False)

STREAM_PROFILE = SourceProfile(
    name="stream",
    mandatory=("trans_num", "current_time", "cc_num", "merchant", "category",
               "amt", "is_fraud"),
    time_field="current_time", time_is_epoch_ms=True,
    # Decision 1c of B32-L1B: the trans_num received identifies the event.
    unique_txn_id=True, has_two_time_columns=False,
    event_id_includes_time=False)


@dataclass(frozen=True)
class Reject:
    line_no: int
    reason_class: str     # Field or RECORD
    reason_code: str
    reason_detail: str | None = None


def _luhn_ok(number: str) -> bool:
    """Luhn checksum. Every cc_num in the source passes it, so a failure here
    is sporadic and genuinely belongs in quarantine."""
    total, double = 0, False
    for ch in reversed(number):
        if not ch.isdigit():
            return False
        d = ord(ch) - 48
        if double:
            d *= 2
            if d > 9:
                d -= 9
        total += d
        double = not double
    return total % 10 == 0


def _parse_ts(value: str) -> dt.datetime | None:
    """Parse a source timestamp into an aware datetime in _SOURCE_TZ.

    Aware rather than naive: subtracting a naive datetime from an aware one
    raises, and an epoch is absolute. Keeping both sides aware settles it.
    """
    try:
        return dt.datetime.strptime(value, _TS_FORMAT).replace(tzinfo=_SOURCE_TZ)
    except (ValueError, TypeError):
        return None


def _parse_epoch(value: str) -> dt.datetime | None:
    """Parse a Unix epoch into an aware UTC datetime.

    fromtimestamp(value, timezone.utc) rather than the naive helper deprecated
    in Python 3.12: that one returns a naive datetime, which cannot be
    subtracted from an aware one anyway.
    """
    try:
        return dt.datetime.fromtimestamp(int(value), dt.timezone.utc)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def _parse_epoch_ms(value: str) -> dt.datetime | None:
    """Read current_time: epoch MILLISECONDS, UTC, or None.

    Measured in B3-N0: 1794792372826 is 2026-11-16T01:26:12.826Z. Read as seconds
    it is out of range; read as microseconds it lands in 1970. Both mistakes are
    loud, which is why this function can afford to be simple.
    """
    raw = (value or "").strip()
    if not raw:
        return None
    try:
        return dt.datetime.fromtimestamp(int(raw) / 1000.0, dt.timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None


def check_clock(record: dict[str, str], line_no: int, our_ms: int,
                latency_s: float, tolerance_s: float,
                since_ms: int | None = None) -> list[Reject]:
    """Bound current_time against our clock at the moment of the call.

    Two contracts, two lower bounds (B32-L1B). Under the `since` contract of
    the fraud-2 producer a response carries every transaction due in
    ]since ; now], so a row far older than our call is normal -- the catch-up
    from T0 delivers days of them. The lower bound is then `since` itself: a
    row at or before it was not asked for, and is most likely one already
    received; it is refused as _BEFORE_SINCE. The upper bound does not change:
    no row may be due after the producer's now, which our call bounds to
    within its latency and the tolerance -- the producer replays a schedule,
    so a row from the future would be a defect of the replay or of a clock.

    A future row is dangerous, not merely wrong: the resume point is the
    largest current_time received, so it would push the next since past rows
    not yet due, which would never be asked for. sql/stream/resume_since.sql
    applies the same upper bound and ignores such a row.

    since_ms None: an envelope that does not say what was asked (written
    before B32-L1B). Only the upper bound applies then.

    current_time IS the txn_ts of a real-time transaction, so an implausible
    value does not merely mislabel a row: it breaks the ordering the per-row
    feature function depends on, and B3-L4 proved that ordering.

    Measured in B3-N0: one call in 57 showed a gap of +818 s. The cause was OUR OWN
    process suspended -- on Linux CLOCK_MONOTONIC does not advance across a
    suspend while CLOCK_REALTIME does -- and not the server. The remedy is the
    same either way, so this function attributes no cause.

    Lot: B3-N2.
    Competency: B32-C5.
    Covers: B32-EC5-01, B32-EC0-01.
    """
    raw = record.get("current_time", "").strip()
    if not raw:
        return []                       # _MISSING_MANDATORY already said so
    try:
        server_ms = int(raw)
    except ValueError:
        return []                       # _TS_UNPARSABLE already said so

    gap = (server_ms - our_ms) / 1000.0
    if since_ms is not None and server_ms <= since_ms:
        return [Reject(line_no, _RECORD, _BEFORE_SINCE,
                       "%.0f s before the since asked (%d)"
                       % ((since_ms - server_ms) / 1000.0, since_ms))]
    if gap > latency_s + tolerance_s:
        return [Reject(line_no, _RECORD, _CLOCK_IMPLAUSIBLE,
                       "%.0f s after our call, which took %.1f s "
                       "(tolerance %.0f s)" % (gap, latency_s, tolerance_s))]
    return []


def _check_fields(record: dict[str, str], line_no: int, max_amount: float,
                  profile: SourceProfile = CSV_PROFILE) -> list[Reject]:
    """Schema, types, nullability, outliers -- one field at a time.

    Every failure is reported, not just the first: a quarantined line is more
    useful with all its reasons, and UNIQUE (batch_id, line_no, reason_code)
    allows several rows for one line.

    Lot: B3-L2.
    Competency: B32-C5.
    Covers: B32-EC5-01.
    """
    out: list[Reject] = []
    def add(code, detail=None):
        out.append(Reject(line_no, _FIELD, code, detail))

    for name in profile.mandatory:
        if name not in record:
            add(_SCHEMA_MISSING_COLUMN, name)
        elif not record[name].strip():
            add(_MISSING_MANDATORY, name)

    raw_amt = record.get("amt", "").strip()
    if raw_amt:
        try:
            amount = Decimal(raw_amt)
            if amount < 0:
                add(_AMT_NEGATIVE, raw_amt)
            elif amount > Decimal(str(max_amount)):
                add(_AMT_IMPLAUSIBLE, raw_amt)
        except (InvalidOperation, ValueError):
            add(_AMT_UNPARSABLE, raw_amt)

    raw_ts = record.get("trans_date_trans_time", "").strip()
    if raw_ts and _parse_ts(raw_ts) is None:
        add(_TS_UNPARSABLE, raw_ts)

    label = record.get("is_fraud", "").strip()
    if label and label not in ("0", "1"):
        add(_LABEL_INVALID, label)

    cc = record.get("cc_num", "").strip()
    if cc and not cc.isdigit():
        add(_CC_NOT_NUMERIC, cc[:8] + "...")      # never log a full number

    for name, limit in _COORDS:
        raw = record.get(name, "").strip()
        if not raw:
            continue
        try:
            if abs(float(raw)) > limit:
                add(_COORD_OUT_OF_RANGE, "%s=%s" % (name, raw))
        except ValueError:
            add(_COORD_UNPARSABLE, "%s=%s" % (name, raw))

    return out


def check_record(record: dict[str, str], line_no: int,
                 reject_time_gap: bool = False,
                 profile: SourceProfile = CSV_PROFILE) -> list[Reject]:
    """Coherence BETWEEN fields of one record.

    reject_time_gap stays False unless profile_gap() has found the divergence to
    be sporadic. On this source it is systematic, so turning it on would
    quarantine every row -- and this signature makes that explicit.

    Lot: B3-L2.
    Competency: B32-C5.
    Covers: B32-EC5-02.
    """
    out: list[Reject] = []
    def add(code, detail=None):
        out.append(Reject(line_no, _RECORD, code, detail))

    cc = record.get("cc_num", "").strip()
    if cc and cc.isdigit() and not _luhn_ok(cc):
        add(_CC_LUHN_INVALID, "length=%d" % len(cc))

    # Through the profile, so _DOB_AFTER_TXN keeps working on the stream. Read
    # from a hard-coded trans_date_trans_time, ts would be None on every stream
    # record and the check would vanish without a word.
    ts = profile.timestamp(record)
    raw_dob = record.get("dob", "").strip()
    if ts and raw_dob:
        try:
            # Compared as dates: a date of birth has no time of day, and
            # inventing one would make the comparison rest on a fiction.
            if dt.datetime.strptime(raw_dob, _DOB_FORMAT).date() >= ts.date():
                add(_DOB_AFTER_TXN, raw_dob)
        except ValueError:
            pass            # an unreadable dob is B32-EC5-01's business, not B32-EC5-02's

    if reject_time_gap and ts and profile.has_two_time_columns:
        epoch = _parse_epoch(record.get("unix_time", "").strip())
        if epoch is not None:
            gap = (ts - epoch).days
            if gap:
                add(_TIME_COLUMNS_DIVERGE, "%d days" % gap)
    return out


def _time_gap(ts: dt.datetime, epoch: dt.datetime) -> str:
    """Name the gap between the two time columns of one record.

    "0" when they agree; "7y" when unix_time is trans_date_trans_time a whole
    number of CALENDAR years earlier, same time of day, to within the one day a
    29 February moves; otherwise the gap in days, "2557d".

    Why years and not days: the source shifts every date by seven calendar
    years, and seven years are 2,556 or 2,557 days depending on the leap days
    in between. Counted in days, one shift reads as two values -- 71.3 % and
    28.7 % of fraudTrain -- and a systematic defect passes for a sporadic one.

    Lot: B32-L2.
    Competency: B32-C5.
    Covers: B32-EC5-02.
    """
    delta = ts - epoch
    if not delta:
        return "0"
    years = round(delta.days / 365.2425)
    if years and not delta.seconds and not delta.microseconds:
        try:
            shifted = ts.replace(year=ts.year - years)
        except ValueError:                      # 29 February, no such day
            shifted = ts.replace(year=ts.year - years, day=28)
        rest = shifted - epoch
        if abs(rest.days) <= 1 and not rest.seconds and not rest.microseconds:
            return "%dy" % years
    return "%dd" % delta.days


def profile_gap(records: Iterable[dict[str, str]], systematic_share: float,
                sample: int = 50_000) -> dict:
    """Measure whether the gap between the two time columns is systematic.

    To be run before any rejection rule on these two fields. Returns the gap
    distribution (named by time_gap), the dominant value and its share, and a
    verdict:

      "systematic" -- a source defect: document it, rule once, drop the column
      "sporadic"   -- a record defect: quarantine it
      "absent"     -- the two columns agree

    The caller hands over a sample spread over the whole batch (raw.
    read_batch_sample): the first rows of a file are its first weeks, and a
    defect that depends on the date cannot be judged from one month.

    Lot: B3-L2.
    Competency: B32-C1, B32-C5.
    Covers: B32-EC5-02.
    """
    gaps: collections.Counter[str] = collections.Counter()
    seen = 0
    for record in records:
        if seen >= sample:
            break
        ts = _parse_ts(record.get("trans_date_trans_time", ""))
        epoch = _parse_epoch(record.get("unix_time", "").strip())
        if ts is None or epoch is None:
            continue
        gaps[_time_gap(ts, epoch)] += 1
        seen += 1

    if not seen:
        return {"verdict": "absent", "measured": 0, "distribution": {}}

    dominant, count = gaps.most_common(1)[0]
    share = count / seen
    if dominant == "0" and share >= systematic_share:
        verdict = "absent"
    elif share >= systematic_share:
        verdict = "systematic"
    else:
        verdict = "sporadic"
    return {"verdict": verdict, "measured": seen, "dominant_gap": dominant,
            "dominant_share": round(share, 6),
            "distribution": dict(gaps.most_common(5))}


def validate_batch(records: Iterable[tuple[int, dict[str, str]]],
                   max_amount: float, reject_time_gap: bool = False,
                   profile: SourceProfile = CSV_PROFILE
                   ) -> Iterator[tuple[int, dict, list[Reject]]]:
    """Run both classes over a batch and catch duplicate transaction ids.

    Uniqueness cannot be judged one record at a time, so it is held here rather
    than in _check_fields().

    Lot: B3-L2.
    Competency: B32-C5.
    Covers: B32-EC5-01, B32-EC5-02.
    """
    seen: set[str] = set()
    for line_no, record in records:
        rejects = _check_fields(record, line_no, max_amount, profile)
        rejects += check_record(record, line_no, reject_time_gap, profile)
        # Only where the source says a transaction id is unique. On the stream
        # the same trans_num is a SECOND DRAW of the same historical row, so two
        # real events -- and rejecting the second would discard a transaction
        # that happened.
        if profile.unique_txn_id:
            txn_id = record.get("trans_num", "").strip()
            if txn_id:
                if txn_id in seen:
                    rejects.append(
                        Reject(line_no, _FIELD, _DUPLICATE_TXN_ID, txn_id))
                else:
                    seen.add(txn_id)
        yield line_no, record, rejects
