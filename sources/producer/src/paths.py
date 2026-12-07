"""The producer's paths, resolved from where the code sits.

Block: B32.
Lot: B32-L1.
Competency: B32-C2.
Covers: B32-EI2-06.

RESOLVED FROM THIS FILE AND NOT FROM THE CURRENT DIRECTORY: the service then
finds its files the same way whether it is started from producer/, from
another directory, by the tests or in the image.
"""
from __future__ import annotations

from pathlib import Path

# The public interface of this module: what app.py and the tests use.
__all__ = ["PRODUCER_ROOT_PATH"]

# producer/ -- this file is producer/src/paths.py.
PRODUCER_ROOT_PATH = Path(__file__).resolve().parent.parent
