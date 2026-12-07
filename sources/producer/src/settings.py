"""The producer's settings, read from the environment once.

Block: B32.
Lot: B32-L1.
Competency: B32-C2, B32-C4.
Covers: B32-EC4-08A, B32-EC1-07, B32-EI1-03.

EVERY SETTING HAS A DEFAULT THAT WORKS WITHOUT A FILE: the paths are resolved
against the producer's own directory (src/paths.py), so the service starts the
same way from a developer's terminal and from the image. The environment
overrides each one. In development, app.py first loads producer/.env.

    PRODUCER_CACHE           where the corpus is cached (default data/cache/)
    PRODUCER_CORPUS_KEY      S3 object key, or file name in the cache
                             (default kaggle-datasets/fraudTest.csv)
    PRODUCER_RATE_LIMIT      slowapi rule (default 10/minute); empty disables it
    PORT                     the port uvicorn listens on (default 4000)

  The replay (src/replay.py):
    PRODUCER_REPLAY_START    T0, start of the replay in real time, ISO 8601
                             (default 2026-12-21T00:00:00Z, a Monday)
    PRODUCER_SOURCE_START    S0, start of the replayed range in the corpus,
                             ISO 8601 (default 2020-06-22T00:00:00Z, a Monday)
    PRODUCER_BASE_WEEKS      weeks of the base range (default 13)
    PRODUCER_RESERVE_WEEKS   weeks of the reserve, after the base, used by the
                             extra streams of a load test (default 14)
    PRODUCER_LOAD_FACTOR     1 = the base stream alone; k = k streams (default 1)
    PRODUCER_MAX_WINDOW      the oldest `since` accepted, in seconds before now
                             (default 86400, one day)
    PRODUCER_ON_EXHAUSTED    "error" (410 once the base range is served, the
                             default) or "restart" (the replay starts over)

Dates without a zone are read as UTC.

Read elsewhere, not here:
    PRODUCER_CORPUS_BUCKET   the S3 bucket, by src/fetch.py
    AWS_PROFILE, AWS_*       the credentials and region, by boto3 itself
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping

from src.paths import PRODUCER_ROOT_PATH

# The public interface of this module: what app.py and the tests use.
__all__ = ["ON_EXHAUSTED", "Settings", "parse_utc", "settings_from_env", "unquote"]

# What the replay may do once its base range is served.
ON_EXHAUSTED = ("error", "restart")

_DEFAULT_CACHE = PRODUCER_ROOT_PATH / "data" / "cache"
_DEFAULT_CORPUS_KEY = "kaggle-datasets/fraudTest.csv"
_DEFAULT_RATE_LIMIT = "10/minute"
_DEFAULT_PORT = 4000
_DEFAULT_REPLAY_START = "2026-12-21T00:00:00Z"
_DEFAULT_SOURCE_START = "2020-06-22T00:00:00Z"
_DEFAULT_BASE_WEEKS = 13
_DEFAULT_RESERVE_WEEKS = 14
_DEFAULT_LOAD_FACTOR = 1
_DEFAULT_MAX_WINDOW = 86_400
_DEFAULT_ON_EXHAUSTED = "error"


@dataclass(frozen=True)
class Settings:
    """What the service needs to start, and nothing else.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EC1-07, B32-EI1-03.
    """
    cache: Path
    corpus_key: str
    rate_limit: str
    port: int
    replay_start: datetime
    source_start: datetime
    base_weeks: int
    reserve_weeks: int
    load_factor: int
    max_window_s: int
    on_exhausted: str


def parse_utc(text: str) -> datetime:
    """An ISO 8601 date, timezone-aware; a date without a zone is read as UTC.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EC1-01.
    """
    value = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def unquote(value: str) -> str:
    """The value without its surrounding blanks and ONE pair of matching quotes.

    docker run --env-file and Compose's env_file pass a line such as
    PRODUCER_ON_EXHAUSTED="restart" with its quotes, where python-dotenv
    removes them: the same .env must give the same settings in both. Quotes
    inside the value are kept; "" and '' give an empty value.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EI2-06.
    """
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        value = value[1:-1].strip()
    return value


def settings_from_env(environ: Mapping[str, str] = os.environ) -> Settings:
    """The settings in force, the environment over the defaults.

    Called by app.py after .env is loaded; `environ` is a parameter so a test
    can pass its own.

    AN EMPTY PRODUCER_RATE_LIMIT DISABLES THE LIMITER, so its absence and its
    emptiness are told apart: absent means the default, empty means none. For
    every other setting, empty means the default. A malformed value raises
    ValueError: the service refuses to start rather than guess.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EC4-08A.
    """
    def text(name: str, default: str) -> str:
        return unquote(environ.get(name) or "") or default

    on_exhausted = text("PRODUCER_ON_EXHAUSTED", _DEFAULT_ON_EXHAUSTED)
    if on_exhausted not in ON_EXHAUSTED:
        raise ValueError("PRODUCER_ON_EXHAUSTED is %r: expected one of %s."
                         % (on_exhausted, ", ".join(ON_EXHAUSTED)))
    return Settings(
        cache=Path(text("PRODUCER_CACHE", str(_DEFAULT_CACHE))),
        corpus_key=text("PRODUCER_CORPUS_KEY", _DEFAULT_CORPUS_KEY),
        rate_limit=unquote(environ.get("PRODUCER_RATE_LIMIT", _DEFAULT_RATE_LIMIT)),
        port=int(text("PORT", str(_DEFAULT_PORT))),
        replay_start=parse_utc(text("PRODUCER_REPLAY_START", _DEFAULT_REPLAY_START)),
        source_start=parse_utc(text("PRODUCER_SOURCE_START", _DEFAULT_SOURCE_START)),
        base_weeks=int(text("PRODUCER_BASE_WEEKS", str(_DEFAULT_BASE_WEEKS))),
        reserve_weeks=int(text("PRODUCER_RESERVE_WEEKS", str(_DEFAULT_RESERVE_WEEKS))),
        load_factor=int(text("PRODUCER_LOAD_FACTOR", str(_DEFAULT_LOAD_FACTOR))),
        max_window_s=int(text("PRODUCER_MAX_WINDOW", str(_DEFAULT_MAX_WINDOW))),
        on_exhausted=on_exhausted,
    )
