"""The response: the due rows of the corpus, stamped with their current_time.

Block: B32.
Lot: B32-L1.
Competency: B32-C2.

The body is the original's: the pandas "split" encoding of a frame --
columns, index, data -- with current_time added last. It now holds 0 to n
rows instead of one.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from src import corpus
from src.replay import Interval

# The public interface of this module: what the service and the tests use.
__all__ = ["DEFAULT_LIMIT", "build_body", "utc_now"]

# THE MOST ROWS ONE RESPONSE CARRIES, when the call does not say (B32-L1B,
# 2026-12-09). A catch-up after a long pause owes thousands of rows; cut on the
# producer's side, each row is SENT once -- cut on the client's side, the
# remainder was sent again at every call, and `served` counted 26,981 rows for
# 9,408 transactions.
#
# SMALL ON PURPOSE: the client is expected to state its own limit (the system
# sends realtime.max_rows_per_run, 2,000). A client that forgets still loses
# nothing -- it asks again from the last row -- but it crawls through a
# catch-up 100 rows a call, which shows at once, rather than silently relying
# on a default that happens to match. `served` then counts exactly the rows the
# client asked for and received.
DEFAULT_LIMIT = 100

_EPOCH = pd.Timestamp("1970-01-01", tz="UTC")
_MS = pd.Timedelta(milliseconds=1)


def _cut(frame: pd.DataFrame, limit: int) -> pd.DataFrame:
    """The first `limit` rows, never cut between two rows of one millisecond.

    The contract is ]since ; now], EXCLUSIVE of since: a client resuming from
    the last current_time it received would never be served the second of two
    rows split at the same millisecond. The cut moves back to the last change
    of current_time; a block of equal stamps longer than the limit is served
    whole rather than lost.
    """
    if len(frame) <= limit:
        return frame
    times = frame["current_time"].to_numpy()
    cut = limit
    while cut > 0 and times[cut] == times[cut - 1]:
        cut -= 1
    if cut == 0:
        cut = limit
        while cut < len(times) and times[cut] == times[cut - 1]:
            cut += 1
    return frame.iloc[:cut]


def build_body(index: corpus.DayIndex, parts: list[Interval],
               limit: int | None = None) -> tuple[str, int]:
    """The response body for the given parts of the corpus, and its row count.

    current_time = source time + the part's shift, in epoch milliseconds UTC:
    the instant the transaction "arrives" in the replay. Computed as an
    integer here, not left to pandas, whose 'epoch' date format is deprecated.
    The rows are ordered by current_time; trans_num gets the part's suffix
    ("-r<cycle>", the first cycle included). With `limit`, only the earliest
    rows are kept (see _cut): the client asks again from the last one.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    frames = []
    for part in parts:
        rows = corpus.read_range(index, part.lo, part.hi)
        if rows.empty:
            continue
        rows["current_time"] = (rows.pop(corpus.PARSED_TIME) + part.shift - _EPOCH) // _MS
        if part.suffix:
            rows["trans_num"] = rows["trans_num"].astype(str) + part.suffix
        frames.append(rows)
    if frames:
        frame = pd.concat(frames).sort_values("current_time", kind="stable")
        if limit is not None:
            frame = _cut(frame, limit)
    else:
        frame = corpus.empty_frame(index).drop(columns=corpus.PARSED_TIME)
        frame["current_time"] = pd.Series(dtype="int64")
    frame = frame.drop(columns=corpus.PRODUCER_DROPPED_FEATURES)
    return frame.to_json(orient="split"), len(frame)


def utc_now() -> datetime:
    """Now, timezone-aware, in UTC.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    return datetime.now(timezone.utc)
