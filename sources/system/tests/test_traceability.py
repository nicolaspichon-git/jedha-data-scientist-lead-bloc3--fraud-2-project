"""The traceability matrix abbreviates the kind of a requirement.

Block: B3.
Lot: B3-L8.
Competency: B32-C1.
Covers: B32-EC2-03.

The matrix is read column by column against B32-D0, and the Type column (Nature until 2026-11-23) held the
requirements document's own prose -- "architecturale", "documentaire,
architecturale", and once "critere d'acceptation, architectural", which is a
kind and something else at the same time. One letter per kind reads at a glance;
the point of the test is that the SAME pair always reads the same way, whatever
order the source text spells it in, and that the letters are explained in the
document rather than left to be guessed.
"""
from __future__ import annotations

import importlib.util
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MATRIX = ROOT / "TRACEABILITY.md"

_spec = importlib.util.spec_from_file_location(
    "build_traceability", ROOT / "tools" / "build_traceability.py")
bt = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bt)


def test_each_kind_has_its_letter():
    """B32-D0 writes the type as letters; the matrix keeps the natures."""
    for letter in ("L", "D", "A", "F", "DM"):
        assert bt.abbreviated(letter) == letter


def test_the_order_is_the_tables_own_and_not_the_sources():
    """Two requirements of the same two kinds must not read differently because
    B32-D0 happened to spell them the other way round ("D/A", "A/D")."""
    assert bt.abbreviated("D/A") == "D, A"
    assert bt.abbreviated("A/D") == "D, A"


def test_what_is_not_a_kind_is_dropped():
    """"CA", critere d'acceptation, is a status, not a nature: the column keeps
    the nature alone."""
    assert bt.abbreviated("CA/A") == "A"


def test_an_unstated_kind_stays_empty_rather_than_guessed():
    assert bt.abbreviated("") == ""
    assert bt.abbreviated("autre chose") == ""


def test_a_split_requirement_is_counted_for_each_part_and_said():
    """B32-EC4-08 was split in B32-D0 into B32-EC4-08A and B32-EC4-08B. A mark on the old
    id is neither a break nor silently assigned: both parts carry it, flagged."""
    req = {"B32-EC4-08A": ("secrets", "A"), "B32-EC4-08B": ("roles", "F")}
    code = {"B32-EC4-08": ["fraud/config.py:3"], "B32-EC4-08A": ["fraud/db.py:3"]}
    assert bt.split_marks(code, req) == ["B32-EC4-08"]
    assert "B32-EC4-08" not in code
    assert code["B32-EC4-08A"] == ["fraud/db.py:3",
                                "fraud/config.py:3 (B32-EC4-08, à préciser)"]
    assert code["B32-EC4-08B"] == ["fraud/config.py:3 (B32-EC4-08, à préciser)"]


def test_the_requirements_are_read_from_b3_d0_alone():
    """No working copy of the cahier des charges any more."""
    source = (ROOT / "tools" / "build_traceability.py").read_text(encoding="utf-8")
    assert "cahier-des-charges" not in source.split('D0_DOC =')[1]
    assert not hasattr(bt, "REQUIREMENTS")


def test_the_generated_matrix_carries_nothing_but_letters():
    rows = [line for line in MATRIX.read_text(encoding="utf-8").splitlines()
            if line.startswith("| **")]
    assert rows, "the matrix holds no requirement row"
    allowed = re.compile(r"^(?:(?:L|D|A|F|DM)(?:, (?:L|D|A|F|DM))*|—)$")
    for row in rows:
        cell = row.split("|")[2].strip()
        assert allowed.match(cell), "Type column holds %r" % cell


def test_the_letters_are_explained_in_the_document():
    """A single letter in a column is unreadable without its legend, and the
    legend is generated with the table so the two cannot drift apart."""
    text = MATRIX.read_text(encoding="utf-8")
    assert bt.LEGEND in text
    for word in ("livrable", "documentaire", "architectural", "fonctionnel"):
        assert word in bt.LEGEND


# Built apart, never written whole on a line holding "Covers:": this file is
# itself scanned for marks, and the two examples below must not count as code
# carrying these requirements.
_EC101 = "B32-EC1" + "-01"
_EC102 = "B32-EC1" + "-02"


def test_a_section_mark_is_read_with_its_section(tmp_path, monkeypatch):
    """A document says what a section covers by a comment under its title; the
    matrix cites the file, the line and the section number."""
    doc = tmp_path / "d1.md"
    doc.write_text("---\ntags:\n  - covers/%s\n---\n"
                   "### 1.1.6. Contrat\n<!-- Covers: %s. -->\ntexte\n" % (_EC101, _EC101),
                   encoding="utf-8")
    monkeypatch.setattr(bt, "DOCS", tmp_path)
    marked, disagree = bt.documented()
    assert marked == {_EC101: ["docs/d1.md:6 §1.1.6."]}
    assert disagree == []


def test_a_front_matter_that_disagrees_with_its_sections_is_reported(tmp_path, monkeypatch):
    doc = tmp_path / "d1.md"
    doc.write_text("---\ntags:\n  - covers/%s\n---\n"
                   "## 1.2. Titre\n<!-- Covers: %s. -->\n" % (_EC102, _EC101),
                   encoding="utf-8")
    monkeypatch.setattr(bt, "DOCS", tmp_path)
    _, disagree = bt.documented()
    assert disagree == ["docs/d1.md: front-matter %s, sections %s" % (_EC102, _EC101)]
