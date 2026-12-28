"""The corpus: fetched into the cache, indexed by day, read by range.

Block: B32.
Lot: B32-L1.
Competency: B32-C2, B32-C5.

THE CORPUS IS NOT LOADED IN MEMORY. At start-up, build_index() reads the CSV
once and notes the byte offset where each day begins (about 194 entries for
fraudTest). A call then reads only the lines of the days it needs
(read_range), and the last days read are kept in a small cache.

PRECONDITION: THE CSV IS SORTED BY trans_date_trans_time. Reading a day by its
byte offsets is only right if no line of that day sits elsewhere in the file.
build_index() checks it on every line and raises before returning any index.
fraudTest.csv meets it (checked on 2026-12-07: 555 719 lines, no inversion).

To keep in mind for later: a Parquet file prepared once, one row group per
day, read group by group with pyarrow -- if this index proved too slow, or if
the corpus changed format.
"""

from __future__ import annotations

import functools
import io
import logging
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pandas as pd

from src import fetch

# The public interface of this module: what the service and the tests use.
__all__ = ["PARSED_TIME", "PRODUCER_DROPPED_FEATURES", "DayIndex",
           "build_index", "corpus", "empty_frame", "read_range"]

log = logging.getLogger("producer")

# The CSV's own time column, and the column read_range() adds with its value
# parsed as UTC. The response carries current_time instead (src/transaction.py).
SOURCE_TIME = "trans_date_trans_time"
PARSED_TIME = "_source_time"

# THE CSV'S OWN TIME COLUMNS ARE NOT SERVED, as in the original: a "current"
# transaction carries current_time, not its 2020 date. unix_time is the same
# date in seconds.
PRODUCER_DROPPED_FEATURES = [SOURCE_TIME, "unix_time"]

# READ AS TEXT: cc_num holds up to 19 digits, beyond what a float keeps
# exactly, and some zip codes start with a 0.
_DTYPES = {"cc_num": str, "zip": str}
_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"

# THE DAYS OF THE CORPUS KEPT IN MEMORY, the least recently read dropped first.
# About 2.5 MB each: the service's memory grows day after day after a start,
# until this many days are held, then levels off. A call needs one or two days,
# a catch-up over the five-day window six.
_DAYS_KEPT = 16


@dataclass(frozen=True)
class DayIndex:
    """Where each day starts in the CSV: days[i] spans offsets[i]..offsets[i+1].

    Lot: B32-L1.
    Competency: B32-C2.
    """
    path: Path
    header: bytes
    days: tuple[str, ...]          # "YYYY-MM-DD", ascending
    offsets: tuple[int, ...]       # one more than days: the end of the file


def corpus(key: str, cache: Path, bucket: str = "") -> Path:
    """The path of the corpus in the cache, downloaded into it if needed.

    `key` is PRODUCER_CORPUS_KEY: an S3 object key when `bucket`
    (PRODUCER_CORPUS_BUCKET) is set, otherwise the name of a file already in `cache` (src/fetch.py).

    THE CORPUS SERVED IS THE ONE THE MODEL WAS NOT TRAINED ON (fraudTest, the
    model learning on fraudTrain). Serving the training corpus would hand the
    model its own memory, and every figure measured on the stream would be
    flattering and meaningless.

    A cache the container cannot write to is reported with the remedy: the
    image runs as an unprivileged user (uid 10001).

    Lot: B32-L1.
    Competency: B32-C2.
    """
    if not key:
        raise RuntimeError("no corpus to serve: PRODUCER_CORPUS_KEY is empty.")
    try:
        return fetch.fetch_csv(key, cache, bucket)
    except PermissionError as problem:
        raise RuntimeError(
            "%s is not writable by this container (it runs unprivileged, uid "
            "10001). Either place the file there from the host, or make the "
            "directory writable." % cache) from problem


def build_index(path: Path) -> DayIndex:
    """Read the CSV once and note where each day starts.

    The date is the second field of each line, before any field that may hold
    a quoted comma, so it is found without parsing the whole line.

    Raises ValueError, before returning any index, if a line is earlier than
    the one before it.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    days: list[bytes] = []
    offsets: list[int] = []
    previous = b""
    with path.open("rb") as handle:
        header = handle.readline()
        position = handle.tell()
        for number, line in enumerate(handle, start=2):
            stamp = line.split(b",", 2)[1]
            if stamp < previous:
                raise ValueError(
                    "%s is not sorted by %s: line %d (%s) is earlier than the "
                    "line before it (%s). The replay reads the corpus day by "
                    "day by byte offset, and needs a sorted file."
                    % (path.name, SOURCE_TIME, number, stamp.decode(),
                       previous.decode()))
            day = stamp[:10]
            if not days or day != days[-1]:
                days.append(day)
                offsets.append(position)
            previous = stamp
            position += len(line)
    offsets.append(position)
    log.info("%s indexed: %d days, from %s to %s", path.name, len(days),
             days[0].decode() if days else "-", days[-1].decode() if days else "-")
    return DayIndex(path, header, tuple(d.decode() for d in days), tuple(offsets))


def read_range(index: DayIndex, lo: datetime, hi: datetime) -> pd.DataFrame:
    """The rows whose source time is in ]lo ; hi], with that time parsed (UTC).

    The rows keep the CSV's columns and index; a column PARSED_TIME holds the
    parsed time, for src/transaction.py. Empty when nothing falls in range.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    first = bisect_left(index.days, lo.strftime("%Y-%m-%d"))
    last = bisect_right(index.days, hi.strftime("%Y-%m-%d"))
    if first >= last:
        return empty_frame(index)
    frame = pd.concat([_read_day(index, i) for i in range(first, last)])
    selected = frame[(frame[PARSED_TIME] > lo) & (frame[PARSED_TIME] <= hi)]
    return selected.copy()


def empty_frame(index: DayIndex) -> pd.DataFrame:
    """No rows, but the columns of the CSV and the parsed time.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    frame = _parse(index.header)
    frame[PARSED_TIME] = pd.to_datetime(frame[SOURCE_TIME], utc=True, format=_TIME_FORMAT)
    return frame


@functools.lru_cache(maxsize=_DAYS_KEPT)
def _read_day(index: DayIndex, i: int) -> pd.DataFrame:
    """One day of the CSV, parsed. The last days read are kept: a call per
    minute reads the same day again and again."""
    with index.path.open("rb") as handle:
        handle.seek(index.offsets[i])
        chunk = handle.read(index.offsets[i + 1] - index.offsets[i])
    frame = _parse(index.header + chunk)
    frame[PARSED_TIME] = pd.to_datetime(frame[SOURCE_TIME], utc=True, format=_TIME_FORMAT)
    return frame


def _parse(data: bytes) -> pd.DataFrame:
    """CSV bytes to a frame. index_col=[0] IS THE RESPONSE SHAPE: it sends the
    unnamed first column to the payload's "index" key, as the original did."""
    return pd.read_csv(io.BytesIO(data), header=0, index_col=[0], dtype=_DTYPES)
