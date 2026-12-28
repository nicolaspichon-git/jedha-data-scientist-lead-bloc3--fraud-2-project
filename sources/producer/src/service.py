"""The service: the FastAPI application, built from explicit settings.

Block: B32.
Lot: B32-L1.
Competency: B32-C2, B32-C3.

DERIVED FROM THE COURSE'S PRODUCER
(https://huggingface.co/spaces/sdacelo/real-time-fraud-detection), whose app.py
is kept in archive/vendor/realtime-transactions-producer.zip.

The skeleton is theirs -- the FastAPI route, the slowapi limiter, and above all
the df.to_json(orient="split") that builds the response (src/transaction.py).
That last one matters more than it looks: the shape is not reproduced here, it
is PRODUCED BY THE SAME CALL, so the double encoding and the index travelling
outside the columns are exactly the original's.

THREE DEFECTS OF THE ORIGINAL ARE REPAIRED:

  1. IT RE-READ THE CSV ON EVERY CALL, 150 MB over the network, which made
     each call take seconds. Here the corpus is cached locally and indexed
     once by day; a call reads only the days it needs (src/fetch.py,
     src/corpus.py).

  2. IT DREW A RANDOM LINE AT EVERY CALL, so the stream had no chronology:
     the time and weekday it carried said nothing of the transaction. Here
     the corpus is REPLAYED, by a fixed offset of whole weeks (src/replay.py):
     the weekday, the hour and the gaps between transactions are those of
     2020.

  3. IT STAMPED NAIVE LOCAL TIME, which pandas wrote as if it were UTC: right
     in a UTC container, an hour off on a developer's machine in Paris. Here
     current_time is epoch milliseconds UTC (src/transaction.py).

AND ONE DEFECT LEFT ALONE, deliberately: the original drops a column "fraud"
that does not exist -- a typo for is_fraud -- so the label travels in the
response. It is kept: the pipeline takes the verdicts from it, through its own
harness that dates them later than the transaction.

WHAT IT DOES NOT REPRODUCE: the failures of the hosted Space (cold starts,
timeouts). The rate limit is kept and is real; a failure is not simulated,
because faking one would be inventing data.

The first start on a cold cache downloads 150 MB from S3 and the service looks
like it is hanging; fetch_csv logs every 32 MiB. After that the cache answers.

THE CONTRACT CHANGES WITH THE REPLAY (option B):

    GET /current-transactions?since=<epoch milliseconds UTC>[&limit=<n>]

returns every transaction due in ]since ; now] -- 0, 1 or more -- each with
the current_time at which it arrives in the replay; at most `limit` of them,
the earliest (B32-L1B), never cut inside one millisecond. The default limit is
deliberately small (100): a client is expected to state its own. The same `since` gives the
same rows: the consumer keeps the last current_time it received and asks from
there, which makes its reading resumable and idempotent. Without `since`, the
last 60 seconds. A `since` earlier than the replay start is brought back to
it; one older than PRODUCER_MAX_WINDOW_SECONDS is refused (422). Once the base range is
served, 410 -- or a new cycle, with PRODUCER_ON_EXHAUSTED=restart.

    GET /status

describes the replay at this instant: T0, S0, offset, ranges, load factor,
cycle, the source time that corresponds to now, the count served.

A FACTORY, NOT A MODULE-LEVEL APP. create_app(settings) builds a new service
each time it is called and reads nothing from the environment: app.py calls it
once with the settings of the environment, the tests call it with settings
and a clock of their own.

THE PUBLIC STATE OF THE SERVICE is on app.state, the place FastAPI provides
for it, read by the routes and by the tests alike:

    app.state.plan     the replay's parameters (src/replay.py)
    app.state.index    the day index of the corpus (src/corpus.py)
    app.state.served   the number of transactions served so far
    app.state.limiter  the slowapi limiter (required there by slowapi)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Callable

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from src import corpus, paths, replay, transaction
from src.settings import DEFAULT_RATE_LIMIT, Settings

# The public interface of this module: what app.py and the tests use.
__all__ = ["create_app"]

log = logging.getLogger("producer")

# A call without `since` gets the last minute, as a client of the course's
# contract polling once a minute would expect.
DEFAULT_LOOKBACK = timedelta(seconds=60)

_APP_VERSION = "2.0"
_APP_TITLE = "FRAUD-2 : Real-time payments producer"
# The defaults it states are the constants themselves, never copied.
_APP_DESC = f"""
The real-time payments producer of this project, derived from the course's own API. 
It replays a range of fraudTest, shifted to the present by whole weeks.

* `/status`: **GET**, the state of the replay.
* `/current-transactions`: **GET**, every transaction due since the last minute, 
in `.to_json(orient="split")` form, each stamped with `current_time` in epoch milliseconds UTC.
* `/current-transactions?since=<epoch ms UTC>`: **GET**, every transaction due since the given instant.
* `&limit=<n>`: at most n rows, the earliest (default {transaction.DEFAULT_LIMIT}: state your own); ask again
from the last `current_time` received for the rest.

Rate limited (default is {DEFAULT_RATE_LIMIT.replace('/', ' calls/')}).
"""


def create_app(cfg: Settings, clock: Callable[[], datetime] | None = None) -> FastAPI:
    """A new service, built from `cfg`. Nothing is read from the environment.

    `clock` returns now, timezone-aware; a test passes its own to place the
    service anywhere in the replay. The corpus is fetched and indexed here,
    once per service.

    Lot: B32-L1.
    Competency: B32-C2.
    """
    now_of = clock or transaction.utc_now
    plan = replay.plan_from(cfg)
    max_window = timedelta(seconds=cfg.max_window_s)

    app = FastAPI(title=_APP_TITLE, description=_APP_DESC, version=_APP_VERSION)

    # One limiter per service: two services never share a rate-limit counter.
    limiter = Limiter(key_func=get_remote_address)
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

    # Resolved from the producer's directory, not from the current one.
    app.mount("/static", StaticFiles(directory=paths.PRODUCER_ROOT_PATH / "static"), name="static")
    template = Jinja2Templates(directory=paths.PRODUCER_ROOT_PATH / "template")

    app.state.plan = plan
    app.state.index = corpus.build_index(
        corpus.corpus(cfg.corpus_key, cfg.cache, cfg.corpus_bucket))
    app.state.served = 0
    log.info("replay from %s (source %s), %d + %d weeks, load x%d, on exhausted %s, "
             "rate limit %r", plan.t0.isoformat(), plan.s0.isoformat(),
             plan.base_weeks, plan.reserve_weeks, plan.load_factor,
             plan.on_exhausted, cfg.rate_limit or "none")

    @app.get("/", response_class=HTMLResponse)
    async def read_root(request: Request):
        """The home page of the original, kept."""
        return template.TemplateResponse(request, "index.html")

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon():
        """The icon browsers ask for at the root, whatever the page says: without
        it, every visit logs a 404."""
        return FileResponse(paths.PRODUCER_ROOT_PATH / "static" / "favicon.ico")

    @app.get("/status")
    async def status():
        """The state of the replay at this instant, and the commit that
        answers (PRODUCER_REVISION, set at deployment): `cloud-status` then says
        which code runs, not only which image was asked for."""
        return {**replay.describe(plan, now_of()), "served": app.state.served,
                "revision": cfg.revision}

    def serve(since_ms: int | None, limit: int) -> str:
        """The transactions due since `since_ms`, counted and logged.

        NO ROW IN THE LOG: it carries the cardholder's name, street and date
        of birth, which are personal data. A log is a destination like any
        other.
        """
        now = now_of()
        since = (now - DEFAULT_LOOKBACK if since_ms is None
                 else datetime.fromtimestamp(since_ms / 1000, timezone.utc))
        since = max(since, plan.t0)
        if now - since > max_window:
            raise HTTPException(
                status_code=422,
                detail="since is %s, older than the %d s accepted "
                       "(PRODUCER_MAX_WINDOW_SECONDS): ask from a more recent instant."
                       % (since.isoformat(), cfg.max_window_s))
        try:
            parts = replay.intervals(plan, since, now)
        except replay.Exhausted as ended:
            raise HTTPException(
                status_code=410,
                detail="the replay ended at %s (PRODUCER_ON_EXHAUSTED=error)."
                       % ended.end.isoformat()) from ended
        body, count = transaction.build_body(app.state.index, parts, limit)
        app.state.served += count
        log.info("%d transaction(s) served since %s", count, since.isoformat())
        return body

    async def current_transactions(
            request: Request, since: int | None = None,
            limit: int = Query(transaction.DEFAULT_LIMIT, ge=1)):
        """The transactions due since `since` (epoch ms UTC), the earliest
        `limit` of them (a limit below 1 is refused with a 422 by FastAPI).
        `request` is required by slowapi."""
        return serve(since, limit)

    # AN EMPTY RATE LIMIT LEAVES NO LIMITER AT ALL on the route.
    if cfg.rate_limit:
        current_transactions = limiter.limit(cfg.rate_limit)(current_transactions)
    app.get("/current-transactions")(current_transactions)

    return app
