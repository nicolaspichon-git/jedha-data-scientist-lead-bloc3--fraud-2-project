"""Shared fixtures for the producer's tests.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.
Covers: B32-EI2-06.

A SMALL CORPUS, WRITTEN PER TEST. The real fraudTest.csv weighs 150 MB and is
not versioned; the tests build a few lines with the same header instead, so they
run anywhere, offline, in a fraction of a second.

A SMALL REPLAY. The tests replay ONE week of base and ONE week of reserve:
source 2020-06-22 (a Monday) is replayed from 2026-12-21 (a Monday), so the
offset is a whole number of weeks. Each row of ROWS sits at a place the tests
need: before the base, in the base, in the reserve, after the reserve.

`from src import ...` works because pytest.ini puts producer/ on the import
path (pythonpath = .): no path is computed here.

A NEW SERVICE FOR EACH TEST, built by service.create_app from explicit
settings and a clock of the test's own: no environment, no .env, no current
directory, no real time. No state -- a rate-limit counter, a served count --
leaks from one test into the next.
"""
from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest


HEADER = ",trans_date_trans_time,cc_num,merchant,category,amt,first,last," \
         "gender,street,city,state,zip,lat,long,city_pop,job,dob,trans_num," \
         "unix_time,merch_lat,merch_long,is_fraud"

# Seven rows in the shape of fraudTest.csv, sorted by time.
#   t0  the day before the base: never served
#   t1  the base, 30 s in; its job holds a quoted comma, as the real file does
#   t2  the base, 60 s in; its zip starts with a 0
#   t3  the base, day 2 at 10:00; a fraud
#   t4  the reserve, 30 s in
#   t5  the reserve, 60 s in
#   t6  after the reserve: never served
ROWS = [
    '0,2020-06-21 23:59:00,2291163933867244,fraud_Kirlin and Sons,personal_care,2.86,Jeff,Elliott,M,351 Darlene Green,Columbia,SC,29209,33.9659,-80.9355,333497,Mechanical engineer,1968-03-19,t0,1371859140,33.986391,-81.200714,0',
    '1,2020-06-22 00:00:30,3573030041201292,fraud_Sporer-Keebler,personal_care,29.84,Joanne,Williams,F,3638 Marsh Union,Altonah,UT,84002,40.3207,-110.436,302,"Librarian, public",1990-01-17,t1,1371859230,39.450498,-109.960431,0',
    '2,2020-06-22 00:01:00,3598215285024754,fraud_Swaniawski,health_fitness,41.28,Ashley,Lopez,F,9333 Valentine Point,Hartford,CT,06103,40.6729,-73.5365,34496,Engineer,1970-10-21,t2,1371859260,40.495810,-74.196111,0',
    '3,2020-06-23 10:00:00,3526826139003047,fraud_Johnston-Casper,travel,1003.19,Nathan,Massey,M,5783 Evan Roads,Falmouth,MI,49632,44.2529,-85.0170,1126,Furniture designer,1955-07-06,t3,1371981600,44.959148,-85.884734,1',
    '4,2020-06-29 00:00:30,3591919803438423,fraud_Haley Group,misc_pos,60.05,Brian,Williams,M,32941 Krystal Mill,Bellmore,NY,11710,41.7671,-72.6773,121707,Sales professional,1987-07-25,t4,1372464030,41.402710,-72.255219,0',
    '5,2020-06-29 00:01:00,30407675418785,fraud_Daugherty LLC,kids_pets,19.55,Danielle,Evans,F,76752 David Lodge,Breesport,NY,14816,42.1939,-76.7361,520,Psychotherapist,1991-10-13,t5,1372464060,42.360426,-77.027765,0',
    '6,2020-07-06 00:00:30,4613314721966,fraud_Rutherford-Mertz,grocery_pos,24.84,Mary,Diaz,F,9886 Anita Drive,Fort Washakie,WY,82514,43.0048,-108.8964,1645,Ship broker,1986-02-17,t6,1373068830,43.153704,-109.231358,0',
]

T0 = datetime(2026, 12, 21, tzinfo=timezone.utc)
S0 = datetime(2020, 6, 22, tzinfo=timezone.utc)
OFFSET = T0 - S0


def ms(t: datetime) -> int:
    """An instant in epoch milliseconds, as the contract carries it."""
    return int(t.timestamp() * 1000)


class Clock:
    """A clock a test sets: clock.now is what the service sees as now."""

    def __init__(self, now: datetime):
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta) -> None:
        self.now += timedelta(**delta)


@pytest.fixture
def sample_csv(tmp_path: Path) -> Path:
    """The seven-row corpus with the real header, in a cache directory of its own."""
    cache = tmp_path / "cache"
    cache.mkdir()
    path = cache / "fraudTest.csv"
    path.write_text(HEADER + "\n" + "\n".join(ROWS) + "\n", encoding="utf-8")
    return path


@pytest.fixture
def base_settings(sample_csv: Path):
    """The settings of the small replay, over the seven-row corpus, no rate limit."""
    from src import settings
    return settings.Settings(
        cache=sample_csv.parent, corpus_key="kaggle-datasets/fraudTest.csv",
        rate_limit="", port=4000, replay_start=T0, source_start=S0,
        base_weeks=1, reserve_weeks=1, load_factor=1, max_window_s=86_400,
        on_exhausted="error")


@pytest.fixture
def make_app(base_settings, monkeypatch: pytest.MonkeyPatch):
    """Return a builder: make_app(clock, **changes) is a new service.

    Each keyword replaces one field of Settings (load_factor=2,
    rate_limit="2/minute", ...). Nothing is read from the environment but the
    bucket, which is removed so the corpus always comes from the test cache.
    """
    from src import service                  # fastapi: imported only when used

    monkeypatch.delenv("PRODUCER_CORPUS_BUCKET", raising=False)

    def _make(clock: Clock, **changes):
        return service.create_app(dataclasses.replace(base_settings, **changes), clock=clock)

    return _make
