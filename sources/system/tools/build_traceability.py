#!/usr/bin/env python3
"""Build the traceability matrix: requirement -> B32-D0 row -> code location.

    python tools/build_traceability.py            # writes TRACEABILITY.md
    python tools/build_traceability.py --check    # writes nothing, non-zero on a break

Block: B3.
Lot: B3-L8.
Competency: B32-C1.
Covers: B32-EC2-03, B32-EC0-03.

Why a script rather than a hand-kept table: a hand-written matrix drifts. B32-D0's
did -- eleven citations had slipped by one rank after a renumbering. The --check
mode looks BOTH WAYS:

  - does every requirement cited in B32-D0 section 0.4 exist in B32-D0 section
    0.3? (this is the check that would have caught that drift the same day)
  - does every "Covers:" mark in the code name an existing requirement?
  - does every coverage mark in the documents (docs/) name one, and does each
    document's front-matter list exactly the requirements its sections mark?

The documents are read in system/docs/, a copy of B32-D0, B32-D1 and its
annexes kept identical to the originals by tests/test_docs.py: step-2 needs
neither step-0/ nor step-1/. A section of a document says what it covers by a
comment under its title, invisible once rendered:

    ### 1.1.6. Contrat du producteur temps reel
    <!-- Covers: <requirement>, <requirement>. -->

and the document repeats the union of its sections in its front-matter tags
(covers/<requirement> ...), where Obsidian can list and search them. (No real
identifier in this example: this file is scanned for marks too.)

Documentary and architectural requirements legitimately carry no code: their
absence is counted, not penalised.

Code and comments are in English; the generated document stays in French, since
it is read alongside B32-D0 and B32-D1.
"""
from __future__ import annotations

import argparse
import io
import re
import sys
from pathlib import Path

__all__ = ["main"]

# Internal, read by the unit tests, not exported:
#   _ROOT, _DOCS, _DIAGRAMS, _D0_DOC, _SCANNED, _LEGEND, _abbreviated,
#   _split_marks, _documented

# --- local constants ---------------------------------------------------------

_ROOT = Path(__file__).resolve().parent.parent          # step-2/system/

# B32-D0 is the one source since 2026-11-23: its section 0.3 defines every
# requirement -- identifier, statement, type -- and its section 0.4 cites them.
# Until then a working copy of the requirements was read,
# because B32-D0 had renumbered B32-EC4-08 to B32-EC0-03 by one rank while the code
# and section 0.4 kept the old numbers. B32-D0 was realigned on the code; the old
# B32-EC4-08 became B32-EC4-08A (secrets) and B32-EC4-08B (roles).
_DOCS = _ROOT / "docs"                                    # system/docs/

# The diagrams B32-D1 embeds, copied beside it so the documents read whole.
# Figures, not documents: they cover nothing and are not read for marks.
_DIAGRAMS = _DOCS / "diagrams"
_D0_DOC = _DOCS / "fraud-2-project--d0-requirements.md"
_SCANNED = ("fraud", "sql", "tests", "tools", "airflow", "dashboard")

# An optional capital letter: B32-EC4-08A and B32-EC4-08B are two requirements.
_REQ = re.compile(r"(?<![\w-])(B32-(?:EE[0-9]-[0-9]{2}|EI[0-9]-[0-9]{2}|EC[0-9]-[0-9]{2}[A-Z]?))(?![\w])")
_MARK = re.compile(r"Covers:\s*(.+)")

# In a document: a comment under a title, and front-matter tags.
_DOC_MARK = re.compile(r"^<!--\s*Covers:\s*(.+?)\s*-->\s*$")
_HEADING = re.compile(r"^#{1,6}\s+(.+?)\s*$")
_FM_TAG = re.compile(r"^\s*-\s*covers/(\S+)\s*$")

# B32-D0 writes a type as letters joined by "/" -- "D/A", "A/D", "CA/A", "DM".
# The matrix carries them in a FIXED order, never the order of the source text:
# the same pair must always read the same way. "CA" (critere d'acceptation) is
# a status rather than a nature and is dropped, as it always was.
_KINDS = (("L", "livrable"), ("D", "documentaire"), ("A", "architectural"),
          ("F", "fonctionnel"), ("DM", "démonstration"))
_LEGEND = ("L = livrable, D = documentaire, A = architectural, F = fonctionnel, "
           "DM = démonstration")


def _letters_of(kind: str) -> list[str]:
    """The kinds a B32-D0 type carries, in the fixed order of KINDS."""
    tokens = {t.strip().upper() for t in re.split(r"[/,]", kind or "")}
    return [short for short, _ in _KINDS if short in tokens]


def _abbreviated(kind: str) -> str:
    """The kinds a requirement carries, as letters. Rendering only."""
    return ", ".join(_letters_of(kind))


def _read(path: Path) -> str:
    return io.open(path, encoding="utf-8").read()


def _defined() -> dict[str, tuple[str, str]]:
    """Requirements as B32-D0 section 0.3 defines them: id -> (statement, type).

    The tables of 0.3 do not have the same columns -- the last one has no
    "Objectif" -- so the Type column is found by its HEADER, table by table.
    """
    out = {}
    type_at = None
    body = _read(_D0_DOC).split("## 0.4.")[0]
    for line in body.split("\n"):
        cells = [c.strip() for c in line.split("|")]
        if line.startswith("|") and "Type" in cells and "Exigence" in cells:
            type_at = cells.index("Type")
            continue
        m = re.match(r"^\|\s*\*{0,2}(B32-(?:EE[0-9]-[0-9]{2}|EI[0-9]-[0-9]{2}|EC[0-9]-[0-9]{2}[A-Z]?))\*{0,2}\s*\|",
                     line)
        if not m or type_at is None:
            continue
        text = re.sub(r"\s+", " ", cells[2]) if len(cells) > 2 else ""
        kind = cells[type_at] if len(cells) > type_at else ""
        out[m.group(1)] = (text, kind)
    return out


def _split_marks(code: dict[str, list[str]], req: dict) -> list[str]:
    """A mark on a requirement B32-D0 has SPLIT: B32-EC4-08, now B32-EC4-08A and
    B32-EC4-08B. Counted for each part and listed, never guessed: which part a
    file covers is decided file by file, by hand. Returns the split ids."""
    split = []
    for r in list(code):
        if r in req:
            continue
        parts = sorted(k for k in req if k[:-1] == r and k[-1].isalpha())
        if not parts:
            continue
        places = code.pop(r)
        for part in parts:
            code.setdefault(part, []).extend(
                "%s (%s, à préciser)" % (p, r) for p in places)
        split.append(r)
    return split


def _cited_in_d0() -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """Requirement -> B32-D0 rows citing it. Live rows kept apart from struck ones."""
    body = _read(_D0_DOC)
    body = body.split("### 0.4.1.")[1].split("### 0.4.4.")[0]
    live: dict[str, list[str]] = {}
    struck: dict[str, list[str]] = {}
    for line in body.split("\n"):
        m = re.match(r"^\|\s*\*{0,2}~{0,2}(B32-(?:F|K|H)[0-9]{2}(?:-[0-9])?)", line)
        if not m:
            continue
        cells = line.split("|")
        target = struck if "~~" in line else live
        for r in _REQ.findall(cells[-2] if len(cells) > 2 else ""):
            target.setdefault(r, []).append(m.group(1))
    return live, struck


def _tagged() -> dict[str, list[str]]:
    """Requirement -> code locations, from the "Covers:" marks."""
    out: dict[str, list[str]] = {}
    for sub in _SCANNED:
        for path in sorted((_ROOT / sub).rglob("*")):
            if path.suffix not in (".py", ".sql"):
                continue
            lines = _read(path).split("\n")
            for i, line in enumerate(lines):
                m = _MARK.search(line)
                if not m:
                    continue
                scope = ""
                for prev in reversed(lines[:i]):
                    d = re.match(r"\s*(?:def|class)\s+(\w+)", prev)
                    if d:
                        scope = " " + d.group(1) + "()"
                        break
                where = "%s:%d%s" % (path.relative_to(_ROOT), i + 1, scope)
                for r in _REQ.findall(m.group(1)):
                    out.setdefault(r, []).append(where)
    return out


def _documented() -> tuple[dict[str, list[str]], list[str]]:
    """Requirement -> document sections marking it, and the documents whose
    front-matter disagrees with their sections.

    A location reads docs/<file>:<line> followed by the title of the section,
    cut to its number when it has one ("1.1.6.").
    """
    out: dict[str, list[str]] = {}
    disagree: list[str] = []
    for path in sorted(_DOCS.rglob("*.md")):
        if path.name == "README.md" or _DIAGRAMS in path.parents:
            continue
        lines = _read(path).split("\n")
        front: set[str] = set()
        if lines and lines[0].strip() == "---":
            end = next((i for i in range(1, len(lines)) if lines[i].strip() == "---"), 0)
            for line in lines[1:end]:
                m = _FM_TAG.match(line)
                if m:
                    front.update(_REQ.findall(m.group(1)))
        marked: set[str] = set()
        title = ""
        for i, line in enumerate(lines):
            h = _HEADING.match(line)
            if h:
                title = h.group(1)
                continue
            m = _DOC_MARK.match(line)
            if not m:
                continue
            number = re.match(r"([0-9A-Z]+(?:\.[0-9A-Z]+)*\.)", title)
            scope = number.group(1) if number else title[:40]
            where = "docs/%s:%d §%s" % (path.relative_to(_DOCS).as_posix(), i + 1, scope)
            for r in _REQ.findall(m.group(1)):
                out.setdefault(r, []).append(where)
                marked.add(r)
        if front != marked:
            disagree.append("docs/%s: front-matter %s, sections %s"
                            % (path.relative_to(_DOCS).as_posix(),
                               ", ".join(sorted(front - marked)) or "—",
                               ", ".join(sorted(marked - front)) or "—"))
    return out, disagree


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()

    req = _defined()
    live, struck = _cited_in_d0()
    code = _tagged()
    split = _split_marks(code, req)
    docs, disagree = _documented()
    _split_marks(docs, req)

    broken: list[str] = []
    for r, rows in live.items():
        if r not in req:
            broken.append("B32-D0 cites %s (row %s), which the requirements do not define"
                          % (r, ", ".join(rows)))
    for r, places in code.items():
        if r not in req:
            broken.append("code marks %s (at %s), which the requirements do not define"
                          % (r, ", ".join(places)))
    for r, places in docs.items():
        if r not in req:
            broken.append("a document marks %s (at %s), which the requirements do not define"
                          % (r, ", ".join(places)))
    for d in disagree:
        broken.append("front-matter and sections disagree in %s (only in front-matter, "
                      "only in sections)" % d)

    carried = sorted(set(code) & set(req))
    in_docs = sorted(set(docs) & set(req))
    no_code = [r for r in sorted(req) if r not in code]
    needs_code = [r for r in no_code
                  if {"F", "L"} & set(_letters_of(req[r][1]))]

    if args.check:
        for b in broken:
            print("  BROKEN  %s" % b)
        print("\n  %d requirements defined; %d carried by code; %d by a document; "
              "%d without code, of which %d functional or deliverable"
              % (len(req), len(carried), len(in_docs), len(no_code), len(needs_code)))
        for r in split:
            print("  to settle: marks on %s, split in B32-D0 -- counted for each "
                  "part until decided file by file" % r)
        if broken:
            print("\n  failed: %d traceability break(s)" % len(broken))
            return 1
        print("  ok: no dangling reference either way")
        return 0

    out = ["# Matrice de traçabilité", "",
           "> Fichier **généré** par `tools/build_traceability.py`. Ne pas éditer à la main.",
           "> Les emplacements viennent des marques `Covers:` du code et des sections de "
           "B32-D1 et ses annexes (copies dans `docs/`).",
           "",
           "> Type : " + _LEGEND + ".",
           "",
           "| Exigence | Type | Énoncé | Documents | Code |",
           "| --- | --- | --- | --- | --- |"]
    for r in sorted(req):
        text, kind = req[r]
        places = "<br/>".join("`%s`" % p for p in code.get(r, [])) or "—"
        sections = "<br/>".join("`%s`" % p for p in docs.get(r, [])) or "—"
        out.append("| **%s** | %s | %s | %s | %s |"
                   % (r, _abbreviated(kind) or "—", text[:118], sections, places))
    out += ["", "## Décompte", "",
            "- exigences définies : **%d**" % len(req),
            "- portées par du code : **%d**" % len(carried),
            "- portées par un document : **%d**" % len(in_docs),
            "- sans code, de nature fonctionnelle ou livrable : **%d**" % len(needs_code),
            "- ruptures de traçabilité : **%d**" % len(broken), ""]
    if split:
        out += ["> Marques à préciser : %s, exigence scindée dans B32-D0. Ses "
                "emplacements sont comptés pour chacune de ses parties, avec la "
                "mention « à préciser », jusqu'à décision fichier par fichier."
                % ", ".join(split), ""]
    (_ROOT / "TRACEABILITY.md").write_text("\n".join(out), encoding="utf-8")
    print("TRACEABILITY.md written: %d requirements, %d carried by code, %d break(s)"
          % (len(req), len(carried), len(broken)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
