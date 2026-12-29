"""Shared by every test file: a YAML text is parsed once.

Block: B3.
Lot: B3-L0.
Competency: B32-C2.
Covers: B32-EC2-01.

governance.yml was parsed about 130 times in one run of the suite, a quarter of
its duration. The text is the key, so an edited file or a text built by a test
is parsed again. Each caller receives its own copy: a test that changes a
section changes nothing for the next one.
"""
from __future__ import annotations

import copy
from functools import lru_cache

import yaml

_safe_load = yaml.safe_load


@lru_cache(maxsize=None)
def _parsed(text: str):
    return _safe_load(text)


def _load_once(stream):
    if isinstance(stream, str):
        return copy.deepcopy(_parsed(stream))
    return _safe_load(stream)


yaml.safe_load = _load_once
