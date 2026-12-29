"""A percent sign in a parameterised query is doubled, or it is a parameter.

Block: B3.
Lot: B3-N4, B3-N9.
Competency: B32-C5.
Covers: B32-EC2-02.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _placeholder_free(text: str) -> str:
    """The SQL with its placeholders and its doubled %% removed."""
    return re.sub(r"%\(\w+\)s|%s|%%", "", text)


def test_no_parameterised_query_holds_a_bare_percent_sign():
    """The trap this closes, which B3-N9 missed by luck.

    psycopg binds parameters CLIENT-SIDE with percent formatting, so in a query
    that carries placeholders every other % must be doubled -- including one in
    a comment. This project writes long comments inside its SQL, and a
    threshold written "5 %" rather than "five per cent" in a file that takes a
    parameter would raise IndexError or ValueError at execution: not at review,
    not in a test that reads the file, but in the task that runs it.

    Only files that actually carry a placeholder are concerned: the others are
    handed to psql or executed without parameters, where % means nothing.
    """
    offenders = []
    for path in sorted((ROOT / "sql").rglob("*.sql")):
        text = path.read_text(encoding="utf-8")
        if "%(" not in text and "%s" not in text:
            continue                      # no parameter: % is just a character
        if "%" in _placeholder_free(text):
            for number, line in enumerate(text.splitlines(), 1):
                if "%" in _placeholder_free(line):
                    offenders.append("%s:%d  %s"
                                     % (path.relative_to(ROOT), number,
                                        line.strip()[:70]))
    assert not offenders, (
        "signe %% nu dans une requete parametree :\n  " + "\n  ".join(offenders))


def test_the_percent_check_catches_what_it_was_written_for(tmp_path):
    """A check that cannot fail proves nothing."""
    assert "%" in _placeholder_free("-- au-dela de 5 % des lignes\n"
                                    "SELECT 1 WHERE x = %(y)s")
    assert "%" not in _placeholder_free("-- au-dela de 5 %% des lignes\n"
                                        "SELECT 1 WHERE x = %(y)s")
