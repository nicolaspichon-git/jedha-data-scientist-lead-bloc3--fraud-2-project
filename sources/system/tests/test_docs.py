"""system/docs/ holds copies of B32-D0, B32-D1 and its annexes: they cannot drift.

Block: B32.
Lot: B32-L8.
Competency: B32-C1.
Covers: B32-EC2-03.

WHY COPIES. The traceability matrix reads the requirements in B32-D0 and the
coverage marks of B32-D0, B32-D1 and its annexes. Read from step-0/ and step-1/,
it tied the code to the whole dossier; read from system/docs/, system/ stands
alone, and so does a checkout of its repository (since 15 December 2026, when
docs/ moved in from step-2/). The price of a copy is that it may drift:
each one must be identical to its original wherever the original exists, and
the test is skipped where it does not (a checkout of system/ alone).

The marks are declared twice in a document -- under each title, and in the
front-matter -- and the two must agree.
"""
from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]          # step-2/system/
DOSSIER = ROOT.parent.parent                         # aia-fraud-2/
DOCS = ROOT / "docs"
DIAGRAMS = DOCS / "diagrams"

# copy, relative to docs/ -> original, relative to the dossier
COPIES = {
    "fraud-2-project--d0-requirements.md": 
        "step-0/fraud-2-project--d0-requirements.md",
    "fraud-2-project--d1-data-infrastructure.md": 
        "step-1/fraud-2-project--d1-data-infrastructure.md",
    "annexes/fraud-2-project--d1-annexe-a--principes.md":
        "step-1/annexes/fraud-2-project--d1-annexe-a--principes.md",
    "annexes/fraud-2-project--d1-annexe-b--gouvernance.md":
        "step-1/annexes/fraud-2-project--d1-annexe-b--gouvernance.md",
    "annexes/fraud-2-project--d1-annexe-c--transformations.md":
        "step-1/annexes/fraud-2-project--d1-annexe-c--transformations.md",
    "annexes/fraud-2-project--d1-annexe-d--idempotences.md":
        "step-1/annexes/fraud-2-project--d1-annexe-d--idempotences.md",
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
        pytest.skip("no %s in the dossier: nothing to compare" % COPIES[copy])
    assert (DOCS / copy).read_bytes() == original.read_bytes(), (
        "docs/%s differs from %s; from system\\, copy it again:\n"
        "  Copy-Item ..\\..\\%s docs\\%s"
        % (copy, COPIES[copy], COPIES[copy].replace("/", "\\"),
           "annexes\\" if "/" in copy else ""))


def test_docs_holds_nothing_but_the_declared_copies():
    """A file dropped in docs/ by hand would be read by the matrix without any
    original to compare it with."""
    found = {p.relative_to(DOCS).as_posix() for p in DOCS.rglob("*.md")
             if DIAGRAMS not in p.parents} - {"README.md"}
    assert found == set(COPIES)


def test_the_matrix_reads_the_requirements_in_docs():
    assert bt._DOCS == DOCS
    assert bt._D0_DOC == DOCS / "fraud-2-project--d0-requirements.md"


@pytest.mark.parametrize("copy", sorted(COPIES))
def test_each_document_declares_its_block_and_lot(copy):
    front = _front(DOCS / copy)
    assert "block: B32" in front
    assert any(re.fullmatch(r"lot: B32-L[0-9]+", line) for line in front), front


def test_front_matter_and_sections_agree():
    _, disagree = bt._documented()
    assert disagree == []


# B32-D0 is the input whose coverage the matrix shows: it defines the
# requirements and covers none of them. D1 and its annexes are what covers.
D0 = "fraud-2-project--d0-requirements.md"


def test_every_document_but_d0_marks_at_least_one_requirement():
    marked, _ = bt._documented()
    files = {place.split(":")[0] for places in marked.values() for place in places}
    assert files == {"docs/" + c for c in COPIES if c != D0}


def test_d0_marks_no_requirement():
    text = (DOCS / D0).read_text(encoding="utf-8")
    assert "Covers:" not in text
    assert "covers/" not in text


# --- the diagrams the documents embed (since 15 December 2026) ---------------
#
# B32-D0 and B32-D1 embed their diagrams the Obsidian way, ![[diagrams/<file>]],
# relative to themselves: D0's come from step-0/diagrams/, D1's from
# step-1/diagrams/. Both documents sit at the root of docs/, so their figures
# share docs/diagrams/ and keep their path: the documents read whole in a
# checkout of system/ alone. Each Mermaid source travels with its rendered SVG:
# a reader outside Obsidian -- GitHub, a juror -- sees the figure, not the code
# that draws it.

EMBED = re.compile(r"!\[\[diagrams/([^\]|]+)(?:\|[^\]]*)?\]\]")


def _expected_diagrams() -> dict[str, Path]:
    """Copy (relative to docs/) -> original, for every embedded figure."""
    out = {}
    for copy, original in COPIES.items():
        here = (DOCS / copy).parent / "diagrams"
        there = (DOSSIER / original).parent / "diagrams"
        for name in EMBED.findall((DOCS / copy).read_text(encoding="utf-8")):
            names = [name] + ([name[:-3] + ".svg"] if name.endswith(".md") else [])
            for n in names:
                out[(here / n).relative_to(DOCS).as_posix()] = there / n
    return out


def test_the_documents_embed_diagrams():
    """Guards the pattern itself: a regex that matched nothing would make the
    tests below pass on an empty directory."""
    assert len(_expected_diagrams()) >= 20, sorted(_expected_diagrams())


@pytest.mark.parametrize("copy", sorted(_expected_diagrams()))
def test_each_embedded_diagram_is_copied(copy):
    original = _expected_diagrams()[copy]
    assert (DOCS / copy).is_file(), (
        "docs/%s is missing; from system\\, copy it:\n  Copy-Item %s docs\\%s"
        % (copy, original, copy.rsplit("/", 1)[0].replace("/", "\\")))


def test_the_diagram_folders_hold_only_what_the_documents_embed():
    """A diagram nobody embeds is a figure nobody keeps up to date."""
    found = {p.relative_to(DOCS).as_posix()
             for folder in DOCS.rglob("diagrams") if folder.is_dir()
             for p in folder.iterdir()
             if p.is_file() and not p.name.endswith(".bak")}
    expected = set(_expected_diagrams())
    assert found == expected, sorted(found ^ expected)


@pytest.mark.parametrize("copy", sorted(_expected_diagrams()))
def test_each_diagram_is_identical_to_its_original(copy):
    original = _expected_diagrams()[copy]
    if not original.exists():
        pytest.skip("no %s in the dossier: nothing to compare" % original.name)
    assert (DOCS / copy).read_bytes() == original.read_bytes(), (
        "docs/%s differs from %s; copy it again" % (copy, original))


def test_the_diagrams_are_not_read_for_marks():
    """Figures, not documents: the matrix skips them."""
    assert bt._DIAGRAMS == DIAGRAMS
    marked, _ = bt._documented()
    assert not any("/diagrams/" in place or place.startswith("docs/diagrams/")
                   for places in marked.values() for place in places)
