"""The response: the due rows of the corpus, stamped with their current_time.

Block: B32.
Lot: B32-L1.
Competency: B32-C2.
Covers: B32-EC1-01, B32-EI2-01.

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
__all__ = ["build_body", "utc_now"]

_EPOCH = pd.Timestamp("1970-01-01", tz="UTC")
_MS = pd.Timedelta(milliseconds=1)


def build_body(index: corpus.DayIndex, parts: list[Interval]) -> tuple[str, int]:
    """The response body for the given parts of the corpus, and its row count.

    current_time = source time + the part's shift, in epoch milliseconds UTC:
    the instant the transaction "arrives" in the replay. Computed as an
    integer here, not left to pandas, whose 'epoch' date format is deprecated.
    The rows are ordered by current_time; trans_num gets the part's suffix
    (from the second cycle on).

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EC1-01, B32-EI2-01, B32-EC5-04.
    """
    frames = []
    for part in parts:
        rows = corpus.read_range(index, part.lo, part.hi)
        if rows.empty:
            continue
        rows["current_time"] = (rows.pop("_source_time") + part.shift - _EPOCH) // _MS
        if part.suffix:
            rows["trans_num"] = rows["trans_num"].astype(str) + part.suffix
        frames.append(rows)
    if frames:
        frame = pd.concat(frames).sort_values("current_time", kind="stable")
    else:
        frame = corpus.empty_frame(index).drop(columns="_source_time")
        frame["current_time"] = pd.Series(dtype="int64")
    frame = frame.drop(columns=corpus.PRODUCER_DROPPED_FEATURES)
    return frame.to_json(orient="split"), len(frame)


def utc_now() -> datetime:
    """Now, timezone-aware, in UTC.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EC1-01.
    """
    return datetime.now(timezone.utc)
