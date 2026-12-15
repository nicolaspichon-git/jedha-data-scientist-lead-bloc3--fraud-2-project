"""step-2/docs/ holds copies of B32-D0, B32-D1 and its annexes: they cannot drift.

Block: B32.
Lot: B32-L8.
Competency: B32-C1.
Covers: B32-EC2-03.

WHY COPIES. The traceability matrix reads the requirements in B32-D0 and the
coverage marks of B32-D0, B32-D1 and its annexes. Read from step-0/ and step-1/,
it tied step-2 to the whole dossier; read from step-2/docs/, step-2 stands
alone, and so does a checkout of it. The price of a copy is that it may drift:
each one must be identical to its original WHEREVER THE ORIGINAL EXISTS, and
the test is skipped where it does not (a copy of step-2 alone).

THE MARKS ARE DECLARED TWICE in a document -- under each title, and in the
front-matter -- and the two must agree.
"""
from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]          # step-2/system/
STEP2 = ROOT.parent                                  # step-2/
DOSSIER = STEP2.parent                               # aia-fraud-2/
DOCS = STEP2 / "docs"

# copy, relative to docs/ -> original, relative to the dossier
COPIES = {
    "fraud-2-project--d0-requirements.md": "step-0/fraud-2-project--d0-requirements.md",
    "fraud-2-project--d1-data-infrastructure.md": "step-1/fraud-2-project--d1-data-infrastructure.md",
    "annexes/fraud-2-project--d1-annexe-a--principes.md":
        "step-1/annexes/fraud-2-project--d1-annexe-a--principes.md",
    "annexes/fraud-2-project--d1-annexe-b--gouvernance.md":
        "step-1/annexes/fraud-2-project--d1-annexe-b--gouvernance.md",
    "annexes/fraud-2-project--d1-annexe-c--transformations.md":
        "step-1/annexes/fraud-2-project--d1-annexe-c--transformations.md",
}

_spec = importlib.util.spec_from_file_location(
    "build_traceability", ROOT / "tools" / "build_traceability.py")
bt = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bt)


def _front(path: Path) -> list[str]:
    lines = path.read_text(encoding="utf-8").split("\n")
    assert lines[0].strip() == "---", "%s has no front-matter" % path.name
    return lines[1:lines.index("---", 1)]


@pytest.mark.parametrize("copy", sorted(COPIES))
def test_each_copy_exists(copy):
    assert (DOCS / copy).is_file(), "docs/%s is missing; copy it from %s" % (copy, COPIES[copy])


@pytest.mark.parametrize("copy", sorted(COPIES))
def test_each_copy_is_identical_to_its_original(copy):
    original = DOSSIER / COPIES[copy]
    if not original.exists():
        pytest.skip("no %s beside step-2: nothing to compare" % COPIES[copy])
    assert (DOCS / copy).read_bytes() == original.read_bytes(), (
        "docs/%s differs from %s; from step-2\\, copy it again:\n"
        "  Copy-Item ..\\%s docs\\%s"
        % (copy, COPIES[copy], COPIES[copy].replace("/", "\\"),
           "annexes\\" if "/" in copy else ""))


def test_docs_holds_nothing_but_the_declared_copies():
    """A file dropped in docs/ by hand would be read by the matrix without any
    original to keep it honest."""
    found = {p.relative_to(DOCS).as_posix() for p in DOCS.rglob("*.md")} - {"README.md"}
    assert found == set(COPIES)


def test_the_matrix_reads_the_requirements_in_docs():
    assert bt.DOCS == DOCS
    assert bt.D0_DOC == DOCS / "fraud-2-project--d0-requirements.md"


@pytest.mark.parametrize("copy", sorted(COPIES))
def test_each_document_declares_its_block_and_lot(copy):
    front = _front(DOCS / copy)
    assert "block: B32" in front
    assert any(re.fullmatch(r"lot: B32-L[0-9]+", line) for line in front), front


def test_front_matter_and_sections_agree():
    _, disagree = bt.documented()
    assert disagree == []


# B32-D0 IS THE INPUT whose coverage the matrix shows: it defines the
# requirements and covers none of them. D1 and its annexes are what covers.
D0 = "fraud-2-project--d0-requirements.md"


def test_every_document_but_d0_marks_at_least_one_requirement():
    marked, _ = bt.documented()
    files = {place.split(":")[0] for places in marked.values() for place in places}
    assert files == {"docs/" + c for c in COPIES if c != D0}


def test_d0_marks_no_requirement():
    text = (DOCS / D0).read_text(encoding="utf-8")
    assert "Covers:" not in text
    assert "covers/" not in text
