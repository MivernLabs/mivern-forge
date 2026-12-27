"""Keep code blocks in the user docs identical to the example files they quote.

A link to an example file on the line above a fenced block identifies the quoted
file. A link label ending in `` (excerpt)`` marks a partial copy.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path

import pytest

import mivern_forge

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
EXAMPLES = ROOT / "examples"
QUOTED_EXAMPLES = (EXAMPLES / "getting-started", EXAMPLES / "how-to")
EXCERPT_SUFFIX = " (excerpt)"
FENCE = re.compile(r"^(?P<indent> {0,3})(?P<marker>`{3,}|~{3,})(?P<info>.*)$")
EXAMPLE_LINK = re.compile(
    r"^ {0,3}\[(?P<label>[^\[\]]+)\]"
    r"\(https://github\.com/MivernLabs/mivern-forge/blob/main/(?P<path>examples/[^\s()#]+)\)\s*$"
)


@dataclass(frozen=True)
class QuotedBlock:
    page: str
    source: str
    excerpt: bool
    body: str


def _scan_page(name: str, text: str) -> tuple[list[QuotedBlock], list[str]]:
    """Return the quoted blocks and the malformed fences of one page."""
    blocks: list[QuotedBlock] = []
    errors: list[str] = []
    lines = text.splitlines(keepends=True)
    index = 0
    while index < len(lines):
        opening = FENCE.match(lines[index].rstrip("\n"))
        preceding = lines[index - 1] if index else ""
        index += 1
        if opening is None:
            continue
        marker, info = opening["marker"], opening["info"]
        indent = len(opening["indent"])
        closing = re.compile(rf"^ {{0,3}}{marker[0]}{{{len(marker)},}}[ \t]*\n?$")
        body: list[str] = []
        while index < len(lines) and not closing.fullmatch(lines[index]):
            body.append(re.sub(rf"^ {{0,{indent}}}", "", lines[index], count=1))
            index += 1
        if index == len(lines):
            errors.append(f"{name}: unclosed code fence {marker}{info}")
            break
        index += 1
        if "title=" in info:
            errors.append(f"{name}: link to the quoted file above {marker}{info}")
            continue
        if link := EXAMPLE_LINK.fullmatch(preceding):
            excerpt = link["label"].endswith(EXCERPT_SUFFIX)
            blocks.append(QuotedBlock(name, link["path"], excerpt, "".join(body)))
    return blocks, errors


def _scan_docs() -> tuple[list[QuotedBlock], list[str]]:
    blocks: list[QuotedBlock] = []
    errors: list[str] = []
    pages = [
        *DOCS.rglob("*.md"),
        *(ROOT / "contributing").rglob("*.md"),
    ]
    for page in sorted(pages):
        name = page.relative_to(ROOT).as_posix()
        page_blocks, page_errors = _scan_page(name, page.read_text(encoding="utf-8"))
        blocks.extend(page_blocks)
        errors.extend(page_errors)
    return blocks, errors


BLOCKS, ERRORS = _scan_docs()


def test_doc_fences_are_well_formed() -> None:
    assert ERRORS == []


@pytest.mark.parametrize("directory", QUOTED_EXAMPLES, ids=lambda path: path.name)
def test_every_user_doc_example_is_quoted(directory: Path) -> None:
    quoted = {block.source for block in BLOCKS}
    examples = {
        path.relative_to(ROOT).as_posix()
        for path in directory.rglob("*")
        if path.suffix in {".py", ".yaml"}
        and not any(
            part in {"__pycache__", ".forge"} or part.endswith("-runs")
            for part in path.relative_to(directory).parts
        )
    }
    assert examples, f"No examples found in {directory.relative_to(ROOT)}"
    assert examples <= quoted, f"Docs never quote: {sorted(examples - quoted)}"


@pytest.mark.parametrize("block", BLOCKS, ids=[f"{block.page}:{block.source}" for block in BLOCKS])
def test_quoted_block_matches_its_example(block: QuotedBlock) -> None:
    path = (ROOT / block.source).resolve()
    assert path.is_relative_to(EXAMPLES.resolve()), f"{block.page} quotes outside examples/"
    assert path.is_file(), f"{block.page} quotes a missing file: {block.source}"
    source = path.read_text(encoding="utf-8")
    if block.excerpt:
        assert block.body.strip(), f"{block.page} has an empty excerpt of {block.source}"
        assert block.body in source, f"{block.page} excerpt is not in {block.source}"
    else:
        assert block.body == source, f"{block.page} is out of date with {block.source}"


@pytest.mark.parametrize(
    ("text", "source", "excerpt", "body"),
    [
        (
            "[`a.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/a.py)\n"
            "```python\nx = 1\n```\n",
            "examples/a.py",
            False,
            "x = 1\n",
        ),
        (
            "  [a.py](https://github.com/MivernLabs/mivern-forge/blob/main/examples/a.py)\n"
            "  ~~~python\n  x\n  ~~~~  \n",
            "examples/a.py",
            False,
            "x\n",
        ),
        (
            "[`a.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/a.py)\n"
            "```python\nx\n```\n",
            "examples/a.py",
            True,
            "x\n",
        ),
        (
            "[a.md](https://github.com/MivernLabs/mivern-forge/blob/main/examples/a.md)\n"
            "````md\n```\ninner\n```\n````\n",
            "examples/a.md",
            False,
            "```\ninner\n```\n",
        ),
    ],
)
def test_scanner_reads_fence_variants(text: str, source: str, excerpt: bool, body: str) -> None:
    assert _scan_page("page.md", text) == ([QuotedBlock("page.md", source, excerpt, body)], [])


@pytest.mark.parametrize(
    "text",
    [
        "[a.py](https://github.com/MivernLabs/mivern-forge/blob/main/examples/a.py)\n"
        "```python\nx = 1\n",
        '```python title="examples/a.py\nx\n```\n',
        '```python title="./examples/a.py"\nx\n```\n',
    ],
)
def test_scanner_reports_broken_quotes(text: str) -> None:
    blocks, errors = _scan_page("page.md", text)
    assert blocks == []
    assert len(errors) == 1


def test_python_reference_imports() -> None:
    reference = DOCS / "reference" / "python"
    index = (reference / "index.md").read_text(encoding="utf-8")
    root_section = re.split(
        r"^#{1,6} ", index.split("## Package-root exports", 1)[1], maxsplit=1, flags=re.M
    )[0]
    root_bullets = re.findall(r"^- (.+)$", root_section, re.MULTILINE)
    root_names = set(re.findall(r"`(\w+)`", " ".join(root_bullets)))
    assert root_names == set(mivern_forge.__all__)
    assert f"Browse all {len(root_names)} public" in index
    assert f"Import these {len(root_names)} names" in index

    pages = "\n".join(path.read_text(encoding="utf-8") for path in sorted(reference.glob("*.md")))
    imports = [
        ("mivern_forge", sorted(root_names)),
        *(
            (match[2], re.findall(r"`(\w+)`", match[1]))
            for match in re.finditer(
                r"\bImport ((?:`\w+`(?:, (?:and )?| and )?)+) from `(mivern_forge(?:\.\w+)*)`",
                pages,
            )
        ),
        *(
            (match[1], re.findall(r"\w+", match[2]))
            for match in re.finditer(
                r"^from (mivern_forge(?:\.\w+)*) import (\([^)]*\)|[^\n]+)",
                pages,
                re.MULTILINE,
            )
        ),
    ]
    missing = [
        f"{module}.{name}"
        for module, names in imports
        for name in names
        if not hasattr(import_module(module), name)
    ]
    assert not missing, f"Python reference lists missing imports: {missing}"
