"""app.py exposes what the image starts: gunicorn <module>:<name>.

Block: B32.
Lot: B32-L1.
Competency: B32-C5.

Read, not imported: importing app.py loads .env and builds the service on the
real corpus. No other test loads it, so renaming its `app` left every test
green and an image that could not start (26 December 2026).
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _started() -> tuple[str, str]:
    """The module and the name the Dockerfile's command gives to gunicorn."""
    commands = [line for line in (ROOT / "Dockerfile").read_text(encoding="utf-8").splitlines()
                if line.startswith("CMD")]
    assert len(commands) == 1, commands
    return re.search(r"gunicorn (\w+):(\w+)", commands[0]).groups()


def _assigned(module: str) -> set[str]:
    """The names a module of producer/ assigns at its top level."""
    tree = ast.parse((ROOT / (module + ".py")).read_text(encoding="utf-8"))
    return {target.id for node in tree.body if isinstance(node, ast.Assign)
            for target in node.targets if isinstance(target, ast.Name)}


def test_the_entry_point_exposes_the_name_the_image_starts():
    module, name = _started()
    assert name in _assigned(module), (
        "the Dockerfile starts gunicorn %s:%s, and %s.py defines no %s"
        % (module, name, module, name))
