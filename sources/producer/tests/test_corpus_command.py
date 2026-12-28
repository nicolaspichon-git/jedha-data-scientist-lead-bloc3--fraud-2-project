"""The corpus command of fd-producer.ps1: a new clone can build the image.

Block: B32.
Lot: B32-L1.
Competency: B32-C2.

`build` needs the corpus, and used to send the operator to `run -Cache`, which
needs the image: neither could go first. `corpus` depends on neither.
"""
from __future__ import annotations

import re
from pathlib import Path

SCRIPT = (Path(__file__).resolve().parents[1] / "fd-producer.ps1").read_text(encoding="utf-8")


def _command(name: str) -> str:
    start = SCRIPT.index(f"\n    '{name}' {{")
    return SCRIPT[start:SCRIPT.index("\n    }\n", start)]


def _function(name: str) -> str:
    start = SCRIPT.index(f"function {name} {{")
    return SCRIPT[start:SCRIPT.index("\n}\n", start)]


def test_the_expected_checksum_is_written_in_the_script():
    assert re.search(r"\$CorpusSha256 = '[0-9a-f]{64}'", SCRIPT)


def test_a_download_is_verified_before_it_enters_the_cache():
    body = _command("corpus")
    download = body.index("curl.exe --fail")
    check = body.index("Get-FileHash $part")
    assert download < check < body.index("Move-Item $part $Corpus")


def test_corpus_needs_neither_the_image_nor_docker():
    body = _command("corpus")
    assert "Assert-" not in body and "& docker" not in body


def test_build_sends_to_the_corpus_command():
    advice = _function("Assert-Corpus")
    assert "fd-producer.ps1 corpus" in advice
    assert "run -Cache" not in advice
