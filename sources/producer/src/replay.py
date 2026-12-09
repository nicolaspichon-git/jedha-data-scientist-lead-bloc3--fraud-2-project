"""The replay: which part of the corpus is due at a given real time.

Block: B32.
Lot: B32-L1.
Competency: B32-C1, B32-C2, B32-C3, B32-C5.

THE CORPUS IS REPLAYED, NOT SAMPLED. A range of fraudTest (the BASE, from S0)
is mapped onto real time (from T0) by a fixed offset D = T0 - S0, a whole
number of weeks: a transaction of a Tuesday at 23:15 in 2020 comes out on a
Tuesday at 23:15, and the gaps between transactions are those of 2020.

    source served for ]since ; now]   =   ]since - D ; now - D]
    current_time of a row             =   its source time + D

PURE FUNCTIONS OF THE CLOCK: nothing is remembered between two calls. The
same `since` gives the same rows with the same current_time and trans_num, so
the consumer can re-read and de-duplicate safely, and a restarted service has
lost nothing.

ONCE THE BASE IS SERVED (T0 + base weeks), on_exhausted decides: "error"
raises Exhausted (the service answers 410); "restart" starts the base over,
the offset growing by the base length at each CYCLE, and the rows of cycle c
get the suffix "-r<c>" on their trans_num so that a consumer de-duplicating on
it still receives them. The cycle is computed from the clock: no state.

EVERY CYCLE IS SUFFIXED, THE FIRST ONE INCLUDED ("-r0"; decision 1c of B32-L1B,
2026-12-09). The consumer identifies a stream transaction by the trans_num it
receives and nothing else; with an empty suffix on the first cycle, a
trans_num of the corpus and one of the stream would be the same string, and
whether a row came from the replay could only be told by where it was read.

A LOAD TEST (load_factor k > 1) adds k - 1 streams, taken from the RESERVE
that follows the base: stream j serves the same weekday and hour
(base_weeks + j - 1) weeks further in the corpus. They are clipped at the end
of the reserve. Two load tests at factor k must be at least k - 1 weeks apart,
or a row of the reserve would be served twice.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from src.settings import ON_EXHAUSTED, Settings

# The public interface of this module: what the service and the tests use.
__all__ = ["WEEK", "Exhausted", "Interval", "Plan", "check", "cycle_at",
           "describe", "intervals", "plan_from"]

WEEK = timedelta(days=7)


class Exhausted(Exception):
    """The base range is served and on_exhausted is "error".

    Lot: B32-L1.
    Competency: B32-C2.
    """

    def __init__(self, end: datetime):
        super().__init__("the replay ended at %s" % end.isoformat())
        self.end = end


@dataclass(frozen=True)
class Plan:
    """The replay's parameters: T0, S0, the ranges, the load factor.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    t0: datetime
    s0: datetime
    base_weeks: int
    reserve_weeks: int
    load_factor: int
    on_exhausted: str

    @property
    def offset(self) -> timedelta:
        """D = T0 - S0."""
        return self.t0 - self.s0

    @property
    def base_length(self) -> timedelta:
        return self.base_weeks * WEEK

    @property
    def base_end(self) -> datetime:
        """Real time at which the first cycle has served the whole base."""
        return self.t0 + self.base_length

    @property
    def source_end(self) -> datetime:
        """End of the reserve in the corpus: nothing is served beyond it."""
        return self.s0 + (self.base_weeks + self.reserve_weeks) * WEEK


@dataclass(frozen=True)
class Interval:
    """One part of the corpus to serve: ]lo ; hi] in source time.

    current_time = source time + shift; suffix is appended to trans_num ("-r0"
    on the first cycle); stream is 0 for the base, j for the j-th load stream.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    lo: datetime
    hi: datetime
    shift: timedelta
    suffix: str
    stream: int


def plan_from(cfg: Settings) -> Plan:
    """The plan described by the settings, checked.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    plan = Plan(t0=cfg.replay_start, s0=cfg.source_start,
                base_weeks=cfg.base_weeks, reserve_weeks=cfg.reserve_weeks,
                load_factor=cfg.load_factor, on_exhausted=cfg.on_exhausted)
    check(plan)
    return plan


def check(plan: Plan) -> None:
    """Refuse a plan that would break the replay, with the reason.

    THE OFFSET MUST BE A WHOLE NUMBER OF WEEKS, or weekday and hour would not
    be kept.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    if plan.t0.tzinfo is None or plan.s0.tzinfo is None:
        raise ValueError("T0 and S0 must be timezone-aware.")
    if plan.offset % WEEK:
        raise ValueError(
            "T0 - S0 is %s, not a whole number of weeks: weekday and hour would "
            "not be kept. T0 (%s, a %s) and S0 (%s, a %s) must fall on the same "
            "weekday at the same time."
            % (plan.offset, plan.t0.isoformat(), plan.t0.strftime("%A"),
               plan.s0.isoformat(), plan.s0.strftime("%A")))
    if plan.base_weeks < 1:
        raise ValueError("the base range must be at least one week long.")
    if plan.reserve_weeks < 0:
        raise ValueError("the reserve cannot be negative.")
    if plan.load_factor < 1:
        raise ValueError("the load factor must be at least 1.")
    if plan.on_exhausted not in ON_EXHAUSTED:
        raise ValueError("on_exhausted must be one of %s." % ", ".join(ON_EXHAUSTED))


def cycle_at(plan: Plan, t: datetime) -> int:
    """The cycle in progress at real time `t`: 0 until the base is served once.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    if t <= plan.t0:
        return 0
    return (t - plan.t0) // plan.base_length


def intervals(plan: Plan, since: datetime, now: datetime) -> list[Interval]:
    """The parts of the corpus due in the real interval ]since ; now].

    `since` earlier than T0 is brought back to T0; an empty list when nothing
    is due. With on_exhausted "error", the interval is cut at the end of the
    base, and Exhausted is raised when nothing of the base is left.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    since = max(since, plan.t0)
    if now <= since:
        return []
    if plan.on_exhausted == "error":
        if since >= plan.base_end:
            raise Exhausted(plan.base_end)
        now = min(now, plan.base_end)

    out: list[Interval] = []
    cycle = (since - plan.t0) // plan.base_length
    start = since
    while start < now:
        stop = min(now, plan.t0 + (cycle + 1) * plan.base_length)
        out.extend(_cycle_intervals(plan, cycle, start, stop))
        start = stop
        cycle += 1
    return out


def _cycle_intervals(plan: Plan, cycle: int, start: datetime,
                     stop: datetime) -> list[Interval]:
    """The base and load streams for the real interval ]start ; stop], all in
    the same cycle."""
    shift = plan.offset + cycle * plan.base_length
    suffix = "-r%d" % cycle
    out = [Interval(start - shift, stop - shift, shift, suffix, 0)]
    for stream in range(1, plan.load_factor):
        ahead = (plan.base_weeks + stream - 1) * WEEK
        lo = start - shift + ahead
        hi = min(stop - shift + ahead, plan.source_end)
        if lo < hi:
            out.append(Interval(lo, hi, shift - ahead, suffix, stream))
    return out


def describe(plan: Plan, now: datetime) -> dict:
    """The state of the replay at `now`, for GET /status.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    cycle = cycle_at(plan, now)
    shift = plan.offset + cycle * plan.base_length
    exhausted = plan.on_exhausted == "error" and now >= plan.base_end
    return {
        "now": now.isoformat(),
        "replay_start": plan.t0.isoformat(),
        "source_start": plan.s0.isoformat(),
        "offset_days": plan.offset.days,
        "base": [plan.s0.isoformat(), (plan.s0 + plan.base_length).isoformat()],
        "reserve": [(plan.s0 + plan.base_length).isoformat(), plan.source_end.isoformat()],
        "base_weeks": plan.base_weeks,
        "reserve_weeks": plan.reserve_weeks,
        "load_factor": plan.load_factor,
        "on_exhausted": plan.on_exhausted,
        "started": now >= plan.t0,
        "cycle": cycle,
        "source_now": None if now < plan.t0 or exhausted else (now - shift).isoformat(),
        "base_end": plan.base_end.isoformat(),
        "exhausted": exhausted,
    }
