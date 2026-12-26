"""Exercise the documented entry point with only a copied package checkout."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit

PACKAGE = Path(__file__).resolve().parents[1]

BOOTSTRAP = """
import importlib.abc
from pathlib import Path
import runpy
import socket
import sys

class BaseOnly(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {
            'mivern_embed', 'pandas', 'pyarrow', 'torch', 'transformers',
            'sentence_transformers', 'datasets', 'modal', 'huggingface_hub', 'httpx2',
        }:
            raise AssertionError('Optional or application import: ' + fullname)

def no_network(*args, **kwargs):
    raise AssertionError('README quickstart must stay offline')

sys.meta_path.insert(0, BaseOnly())
socket.socket.connect = no_network
socket.socket.connect_ex = no_network
socket.create_connection = no_network
package, mode, target, *arguments = sys.argv[1:]
sys.path.insert(0, str(Path(package) / 'src'))
import mivern_forge
assert Path(mivern_forge.__file__).resolve().is_relative_to(Path(package).resolve())
sys.argv = [target, *arguments]
if mode == 'file':
    runpy.run_path(target, run_name='__main__')
else:
    runpy.run_module(target, run_name='__main__')
"""


def test_documentation_local_links_stay_with_the_package() -> None:
    documents = [PACKAGE / "README.md", PACKAGE / "CONTRIBUTING.md"]
    for directory in ("docs", "contributing", "examples"):
        documents.extend((PACKAGE / directory).rglob("*.md"))
    for document in documents:
        content = document.read_text()
        assert len(re.findall(r"^```", content, re.MULTILINE)) % 2 == 0, document
        for target in re.findall(r"\[[^\]\n]+\]\(([^)\n]+)\)", content):
            parsed = urlsplit(target.strip("<>"))
            if parsed.scheme or not parsed.path:
                continue
            destination = (document.parent / unquote(parsed.path)).resolve()
            assert destination.is_relative_to(PACKAGE), (document, target)
            assert destination.exists(), (document, target)


def _run(package: Path, working: Path, mode: str, target: str, *arguments: str) -> str:
    environment = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "UV_PROJECT"):
        environment.pop(key, None)
    completed = subprocess.run(
        [sys.executable, "-I", "-B", "-c", BOOTSTRAP, str(package), mode, target, *arguments],
        cwd=working,
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return completed.stdout


def test_readme_python_and_yaml_run_from_a_copied_package(tmp_path: Path) -> None:
    copied = tmp_path / "forge"
    shutil.copytree(
        PACKAGE,
        copied,
        ignore=shutil.ignore_patterns(
            ".git",
            ".venv",
            "__pycache__",
            ".pytest_cache",
            ".mypy_cache",
            ".ruff_cache",
            ".forge",
            "core-runs",
            "yaml-runs",
            "learning-runs",
            "yaml-learning-runs",
            "dist",
            "build",
        ),
    )
    working = tmp_path / "application"
    working.mkdir()
    readme = (copied / "README.md").read_text()
    for language, name in (("python", "core.py"), ("yaml", "core.yaml")):
        blocks = re.findall(rf"^```{language}\n(.*?)^```", readme, re.MULTILINE | re.DOTALL)
        assert len(blocks) == 1
        (working / name).write_text(blocks[0])
    first = _run(copied, working, "file", "core.py")
    assert first.splitlines()[0] == "10"
    assert _run(copied, working, "file", "core.py") == first
    _run(copied, working, "module", "mivern_forge", "plan", "core.yaml", "--workspace", "planned")
    assert not (working / "planned").exists()
    arguments = ("run", "core.yaml", "--workspace", "yaml-runs", "--run-id", "first")
    executed = _run(copied, working, "module", "mivern_forge", *arguments)
    assert _run(copied, working, "module", "mivern_forge", *arguments) == executed
