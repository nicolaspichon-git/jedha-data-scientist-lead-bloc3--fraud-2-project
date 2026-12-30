"""What a module offers is its __all__; every other name starts with "_".

Block: B3.
Lot: B3-L0.
Competency: B32-C2.
Covers: B32-EC2-01, B32-EC2-05, B32-EC2-07.

In fraud/, __all__ holds what another module, a DAG, a tool or a page uses, the
types the exported functions take or return and the exceptions they raise. A
tool offers its entry point, a DAG file its DAG. The internal names the unit
tests reach are listed in the comment under __all__.

The pages of the dashboard and app.py are scripts that Streamlit runs: they
define nothing to import.
"""
from __future__ import annotations

import ast
from functools import lru_cache
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MARK = "# Internal, read by the unit tests, not exported:"
FRAUD = sorted(path.stem for path in (ROOT / "fraud").glob("*.py")
               if path.stem != "__init__")
FILES = ([ROOT / "fraud" / ("%s.py" % module) for module in FRAUD]
         + sorted((ROOT / "tools").glob("*.py"))
         + sorted((ROOT / "airflow" / "dags").glob("*.py"))
         + [ROOT / "dashboard" / "common.py", ROOT / "dashboard" / "probe.py"])

# Values of one vocabulary, exported together although the code names only some
# of them; and the notices held by the dictionaries of the dashboard's views.
ALSO_OFFERED = {("report", "CONFORME"), ("runs", "RUNNING"),
                ("runs", "DIGEST_MISMATCH"), ("dashboard", "Notice")}


def _path(module: str) -> Path:
    return ROOT / "fraud" / ("%s.py" % module)


def _body(path: Path) -> list:
    return ast.parse(path.read_text(encoding="utf-8")).body


def _declared(path: Path) -> tuple[set[str], set[str]]:
    """(__all__, the names of the comment under it)."""
    node = next((n for n in _body(path) if isinstance(n, ast.Assign)
                 and ast.unparse(n.targets[0]) == "__all__"), None)
    assert node is not None, "%s declares no __all__" % path.name
    listed: set[str] = set()
    lines = path.read_text(encoding="utf-8").splitlines()
    if MARK in lines:
        for line in lines[lines.index(MARK) + 1:]:
            if not line.startswith("#   "):
                break
            listed |= {name.strip() for name in line[1:].split(",")} - {""}
    return set(ast.literal_eval(node.value)), listed


def _names(path: Path) -> set[str]:
    """The functions, classes and constants the file defines."""
    names = set()
    for node in _body(path):
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names |= {name.id for target in targets
                      for name in ast.walk(target) if isinstance(name, ast.Name)}
    return names - {"log", "__all__"}


@lru_cache
def _read_from(*folders: str) -> set[tuple[str, str]]:
    """(module, name) read, or replaced by a monkeypatch, in these folders."""
    used = set()
    for path in (p for folder in folders for p in (ROOT / folder).rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        alias = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "fraud":
                alias |= {a.asname or a.name: a.name for a in node.names}
            elif (isinstance(node, ast.ImportFrom)
                  and (node.module or "").startswith("fraud.")):
                used |= {(node.module[6:], a.name) for a in node.names}
        for node in ast.walk(tree):
            if (isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
                    and node.value.id in alias):
                used.add((alias[node.value.id], node.attr))
            elif (isinstance(node, ast.Call) and len(node.args) > 1
                  and isinstance(node.args[0], ast.Name)
                  and node.args[0].id in alias
                  and isinstance(node.args[1], ast.Constant)):
                used.add((alias[node.args[0].id], node.args[1].value))
    return used


def _types_offered(path: Path, exported: set[str]) -> set[str]:
    """The file's classes in the signature of an exported function, or of a
    public method of an exported class, and those they hold."""
    body = _body(path)
    classes = {node.name: node for node in body if isinstance(node, ast.ClassDef)}

    def named(annotation) -> set[str]:
        """The classes of an annotation, written as a string or not."""
        names = set()
        for node in ast.walk(annotation):
            if isinstance(node, ast.Name):
                names.add(node.id)
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                names |= {name for name in classes if name in node.value}
        return names & set(classes)

    def signature(function) -> set[str]:
        a = function.args
        annotations = [arg.annotation for arg in
                       (*a.posonlyargs, *a.args, *a.kwonlyargs, a.vararg, a.kwarg)
                       if arg is not None] + [function.returns]
        return set().union(*(named(one) for one in annotations if one is not None))

    found: set[str] = set()
    todo = set().union(*(signature(node) for node in body
                         if isinstance(node, ast.FunctionDef)
                         and node.name in exported))
    todo |= exported & set(classes)
    while todo:
        name = todo.pop()
        found.add(name)
        for node in classes[name].body:
            if isinstance(node, ast.AnnAssign):
                todo |= named(node.annotation) - found
            elif (isinstance(node, ast.FunctionDef)
                  and (node.name == "__init__" or not node.name.startswith("_"))):
                todo |= signature(node) - found
    return found


def _exceptions(path: Path) -> set[str]:
    return {node.name for node in _body(path) if isinstance(node, ast.ClassDef)
            and any(ast.unparse(base).endswith(("Error", "Exception"))
                    for base in node.bases)}


def _of(module: str, used: set[tuple[str, str]]) -> set[str]:
    return {name for where, name in used if where == module} & _names(_path(module))


@pytest.mark.parametrize("path", FILES, ids=lambda path: path.stem)
def test_only_the_names_not_exported_start_with_an_underscore(path):
    exported, listed = _declared(path)
    names = _names(path)
    assert {name for name in names if name.startswith("_")} == names - exported
    assert listed <= names - exported


@pytest.mark.parametrize("path", FILES, ids=lambda path: path.stem)
def test_the_types_of_the_exported_signatures_are_exported(path):
    exported, _ = _declared(path)
    assert _types_offered(path, exported) <= exported


@pytest.mark.parametrize("module", FRAUD)
def test_the_exceptions_are_exported(module):
    """In fraud/ only: a tool catches its own and answers with an exit code."""
    exported, _ = _declared(_path(module))
    assert _exceptions(_path(module)) <= exported


@pytest.mark.parametrize("module", FRAUD)
def test_nothing_else_is_exported(module):
    exported, _ = _declared(_path(module))
    used = _of(module, ALSO_OFFERED | _read_from("fraud", "airflow", "dashboard",
                                                 "tools"))
    signatures = _types_offered(_path(module), used)
    assert exported == used | signatures | _exceptions(_path(module))


@pytest.mark.parametrize("module", FRAUD)
def test_the_internal_names_the_tests_read_are_listed(module):
    exported, listed = _declared(_path(module))
    assert listed == _of(module, _read_from("tests")) - exported
