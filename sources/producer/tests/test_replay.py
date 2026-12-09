"""src/replay.py: which part of the corpus is due between two real instants.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.

The small replay of conftest.py: one week of base, one week of reserve, source
2020-06-22 replayed from 2026-12-21. Pure computation: no corpus, no clock.
"""
from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta, timezone

import pytest

from src import replay
from tests.conftest import OFFSET, S0, T0

WEEK = timedelta(weeks=1)
MINUTE = timedelta(minutes=1)


@pytest.fixture
def plan(base_settings):
    return replay.plan_from(base_settings)


def test_the_offset_is_whole_weeks_and_the_ranges_follow(plan):
    assert plan.offset == OFFSET and plan.offset % WEEK == timedelta(0)
    assert plan.base_end == T0 + WEEK
    assert plan.source_end == S0 + 2 * WEEK


@pytest.mark.parametrize("change, reason", [
    ({"source_start": datetime(2020, 6, 23, tzinfo=timezone.utc)}, "whole number of weeks"),
    ({"replay_start": datetime(2026, 12, 21)}, "timezone-aware"),
    ({"base_weeks": 0}, "at least one week"),
    ({"reserve_weeks": -1}, "negative"),
    ({"load_factor": 0}, "at least 1"),
    ({"on_exhausted": "loop"}, "on_exhausted"),
])
def test_a_plan_that_would_break_the_replay_is_refused(base_settings, change, reason):
    with pytest.raises(ValueError, match=reason):
        replay.plan_from(dataclasses.replace(base_settings, **change))


def test_nothing_is_due_before_the_start_or_on_an_empty_interval(plan):
    assert replay.intervals(plan, T0 - WEEK, T0 - MINUTE) == []
    assert replay.intervals(plan, T0 + MINUTE, T0 + MINUTE) == []


def test_a_since_before_the_start_is_brought_back_to_it(plan):
    assert replay.intervals(plan, T0 - WEEK, T0 + MINUTE) == [
        replay.Interval(S0, S0 + MINUTE, OFFSET, "-r0", 0)]


def test_the_source_interval_is_the_real_one_minus_the_offset(plan):
    [part] = replay.intervals(plan, T0 + 2 * MINUTE, T0 + 5 * MINUTE)
    assert (part.lo, part.hi) == (S0 + 2 * MINUTE, S0 + 5 * MINUTE)


def test_on_error_the_interval_is_cut_at_the_end_of_the_base(plan):
    [part] = replay.intervals(plan, T0 + WEEK - MINUTE, T0 + WEEK + MINUTE)
    assert (part.lo, part.hi) == (S0 + WEEK - MINUTE, S0 + WEEK)


def test_on_error_nothing_is_left_once_the_base_is_served(plan):
    with pytest.raises(replay.Exhausted) as ended:
        replay.intervals(plan, T0 + WEEK, T0 + WEEK + MINUTE)
    assert ended.value.end == T0 + WEEK


def test_on_restart_a_new_cycle_starts_with_a_suffix(base_settings):
    plan = replay.plan_from(dataclasses.replace(base_settings, on_exhausted="restart"))
    first, second = replay.intervals(plan, T0 + WEEK - MINUTE, T0 + WEEK + MINUTE)
    assert first == replay.Interval(S0 + WEEK - MINUTE, S0 + WEEK, OFFSET, "-r0", 0)
    assert second == replay.Interval(S0, S0 + MINUTE, OFFSET + WEEK, "-r1", 0)


def test_the_cycle_is_computed_not_remembered(base_settings):
    plan = replay.plan_from(dataclasses.replace(base_settings, on_exhausted="restart"))
    assert [replay.cycle_at(plan, T0 + k * WEEK + MINUTE) for k in range(4)] == [0, 1, 2, 3]
    [part] = replay.intervals(plan, T0 + 3 * WEEK, T0 + 3 * WEEK + MINUTE)
    assert part.suffix == "-r3" and part.lo == S0


def test_a_load_stream_serves_the_reserve_at_the_same_real_time(base_settings):
    plan = replay.plan_from(dataclasses.replace(base_settings, load_factor=2))
    base, load = replay.intervals(plan, T0, T0 + MINUTE)
    assert base == replay.Interval(S0, S0 + MINUTE, OFFSET, "-r0", 0)
    assert load == replay.Interval(S0 + WEEK, S0 + WEEK + MINUTE, OFFSET - WEEK, "-r0", 1)
    # both land on the same real instants
    assert base.lo + base.shift == load.lo + load.shift


def test_a_load_stream_beyond_the_source_is_left_out(base_settings):
    plan = replay.plan_from(dataclasses.replace(base_settings, load_factor=3))
    streams = [p.stream for p in replay.intervals(plan, T0, T0 + MINUTE)]
    assert streams == [0, 1]       # stream 2 would start at S0 + 2 weeks: no source left


def test_the_status_before_during_and_after(plan):
    before = replay.describe(plan, T0 - MINUTE)
    assert (before["started"], before["source_now"], before["exhausted"]) == (False, None, False)
    during = replay.describe(plan, T0 + timedelta(days=1))
    assert during["source_now"] == (S0 + timedelta(days=1)).isoformat()
    assert (during["cycle"], during["offset_days"]) == (0, OFFSET.days)
    after = replay.describe(plan, T0 + WEEK)
    assert (after["exhausted"], after["source_now"]) == (True, None)


def test_the_first_cycle_is_suffixed_too(base_settings):
    """Decision 1c of B32-L1B (2026-12-09): "-r0" from the first cycle, so a
    trans_num of the stream is never the bare trans_num of the corpus."""
    plan = replay.plan_from(base_settings)
    [part] = replay.intervals(plan, T0, T0 + MINUTE)
    assert part.suffix == "-r0"
