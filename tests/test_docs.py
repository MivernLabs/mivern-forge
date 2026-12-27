"""Check the Markdown and CLI reference that Forge ships to the docs site."""

from __future__ import annotations

import json
import re
import shlex
from collections.abc import Iterator
from functools import cache
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
import yaml
from markdown_it import MarkdownIt
from markdown_it.token import Token

from mivern_forge.cli_table import COMMANDS, GENERAL, ROOT_FLAGS, Command

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
CLI = DOCS / "reference" / "cli"
SITE = "https://docs.mivern.ai/forge"
REPO = "https://github.com/MivernLabs/mivern-forge"
GENERAL_OPTIONS_URL = f"{SITE}/reference/cli#general-options"
AGENT_FILES = {"AGENTS.md", "CLAUDE.md"}
CONTRIBUTING = ROOT / "contributing"
VALIDATION = CONTRIBUTING / "validation"
MARKDOWN = MarkdownIt("commonmark", {"html": True}).enable("table")
PUBLIC_PAGES = sorted(page for page in DOCS.rglob("*.md") if page.name not in AGENT_FILES)
FRONTMATTER = re.compile(r"\A---\n(.*?)\n---\n", re.DOTALL)
FENCE = re.compile(r"^ {0,3}(?:`{3,}|~{3,})")
LANGUAGE = re.compile(r"[a-zA-Z0-9_+-]+")
# The site compiles pages as MDX, where a bare brace or angle bracket starts code.
MDX_MARKUP = re.compile(r"[{}]|<\S")
# Markdown leaves a link that it cannot parse as text.
BROKEN_LINK = re.compile(r"\]\(|\]\[|https?://")
LINE_RANGE = re.compile(r"L(\d+)(?:-L(\d+))?")
FLAG = re.compile(r"(?<![\w-])--?[a-zA-Z][\w-]*")
CHOICES = re.compile(r"^Choices for `([^\n`]+)` are (.+)\.$", re.MULTILINE)
DEFAULT = re.compile(r"^The default for `([^\n`]+)` is `([^\n`]+)`\.$", re.MULTILINE)


def _page_id(page: Path) -> str:
    return page.relative_to(ROOT).as_posix()


@cache
def _body(page: Path) -> str:
    text = page.read_text(encoding="utf-8")
    match = FRONTMATTER.match(text)
    return text[match.end() :] if match else text


@cache
def _tokens(page: Path) -> list[Token]:
    return MARKDOWN.parse(_body(page))


def _inline_tokens(page: Path) -> Iterator[Token]:
    for token in _tokens(page):
        yield from token.children or ()


def _heading_ids(page: Path) -> set[str]:
    anchors: set[str] = set()
    tokens = _tokens(page)
    for index, token in enumerate(tokens):
        if token.type != "heading_open":
            continue
        heading = "".join(
            child.content
            for child in tokens[index + 1].children or ()
            if child.type in {"text", "code_inline", "image"}
        )
        base = re.sub(r"[^\w -]", "", heading.lower()).replace(" ", "-")
        anchor = base
        suffix = 1
        while anchor in anchors:
            anchor = f"{base}-{suffix}"
            suffix += 1
        anchors.add(anchor)
    return anchors


def _verify_anchor(page: Path, anchor: str, source: Path, url: str) -> None:
    if match := LINE_RANGE.fullmatch(anchor):
        start = int(match[1])
        end = int(match[2] or start)
        assert 1 <= start <= end <= len(page.read_bytes().splitlines()), (source, url)
        return
    assert page.suffix == ".md", (source, url)
    assert anchor in _heading_ids(page), (source, url)


def _site_route(page: Path) -> str:
    path = page.relative_to(DOCS).with_suffix("")
    if path.name == "index":
        path = path.parent
    return "/forge" if path == Path(".") else f"/forge/{path.as_posix()}"


PUBLIC_ROUTES = {_site_route(page): page for page in PUBLIC_PAGES}


@pytest.mark.parametrize("page", PUBLIC_PAGES, ids=_page_id)
def test_public_markdown(page: Path) -> None:
    text = page.read_text(encoding="utf-8")
    match = FRONTMATTER.match(text)
    assert match, f"{page} needs YAML frontmatter"
    metadata = yaml.safe_load(match[1])
    assert isinstance(metadata, dict), page
    for key in ("title", "description"):
        value = metadata.get(key)
        assert isinstance(value, str) and value.strip(), (page, key)

    assert len(metadata["description"]) <= 160, page

    lines = _body(page).splitlines()
    for token in _tokens(page):
        assert token.tag != "h1", f"{page} repeats its title as an H1"
        assert token.type != "html_block", f"{page} contains raw HTML"
        if token.type == "code_block":
            assert not FENCE.search(token.content.splitlines()[0]), f"{page} has an indented fence"
        if token.type == "fence":
            assert token.map is not None
            first, end = token.map
            assert FENCE.match(lines[first]), (page, f"indented fence on line {first + 1}")
            assert LANGUAGE.fullmatch(token.info.strip()), (page, token.info)
            closing = re.compile(rf"^ {{0,3}}{token.markup[0]}{{{len(token.markup)},}}[ \t]*$")
            assert end > first + 1 and closing.fullmatch(lines[end - 1]), (page, lines[first])
    for token in _inline_tokens(page):
        assert token.type != "html_inline", (page, token.content)
        assert token.markup != "autolink", (page, "Give the link a label")
        if token.type == "text":
            assert not MDX_MARKUP.search(token.content), (page, token.content)
            assert not BROKEN_LINK.search(token.content), (page, token.content)
            assert not re.search(r"(?m)^\s*:::", token.content), (page, token.content)


def test_sidebar_lists_every_public_page_once() -> None:
    assert not list(DOCS.rglob("*.mdx")), "Public docs use plain Markdown"
    assert PUBLIC_ROUTES.get("/forge") == DOCS / "index.md"
    assert len(PUBLIC_ROUTES) == len(PUBLIC_PAGES)
    folders = {
        DOCS,
        *(parent for page in PUBLIC_PAGES for parent in page.parents if DOCS in parent.parents),
    }
    assert set(DOCS.rglob("meta.json")) == {folder / "meta.json" for folder in folders}
    for folder in sorted(folders):
        metadata = json.loads((folder / "meta.json").read_text(encoding="utf-8"))
        assert isinstance(metadata, dict), folder
        title, pages = metadata.get("title"), metadata.get("pages")
        assert isinstance(title, str) and title.strip(), folder
        assert isinstance(pages, list) and all(isinstance(page, str) for page in pages), folder
        children = {path.stem for path in PUBLIC_PAGES if path.parent == folder}
        children.update(path.name for path in folders if path.parent == folder)
        assert set(pages) == children and len(pages) == len(children), folder


def _is_left_out(target: Path) -> bool:
    """Say whether the source distribution, which has no contributing folder, lacks this file."""
    return target.is_relative_to(CONTRIBUTING) and not CONTRIBUTING.is_dir()


def _verify_repo_link(page: Path, url: str, path: str, fragment: str) -> None:
    prefix = "/MivernLabs/mivern-forge/"
    kind, _, branch_path = path.removeprefix(prefix).partition("/")
    if kind not in {"blob", "tree"}:
        return
    branch, _, relative = branch_path.partition("/")
    if kind == "blob" and VALIDATION in page.parents and re.fullmatch(r"[0-9a-f]{40}", branch):
        # Historical receipts can cite files that only exist at their pinned revision.
        assert relative, (page, url)
        return
    assert branch == "main" and relative, (page, url)
    target = (ROOT / unquote(relative)).resolve()
    assert target.is_relative_to(ROOT), (page, url)
    if _is_left_out(target):
        return
    assert target.is_file() if kind == "blob" else target.is_dir(), (page, url)
    if fragment:
        _verify_anchor(target, fragment, page, url)


@pytest.mark.parametrize(
    "page",
    [
        ROOT / "README.md",
        ROOT / "CONTRIBUTING.md",
        ROOT / "CHANGELOG.md",
        ROOT / "SECURITY.md",
        *PUBLIC_PAGES,
        *sorted(CONTRIBUTING.rglob("*.md")),
        *sorted((ROOT / "examples").rglob("*.md")),
    ],
    ids=_page_id,
)
def test_documentation_links(page: Path) -> None:
    for token in _inline_tokens(page):
        href = token.attrGet("href" if token.type == "link_open" else "src")
        if not href:
            continue
        assert isinstance(href, str), (page, href)
        url = urlsplit(href)
        fragment = unquote(url.fragment)
        if url.hostname == "docs.mivern.ai":
            assert href.startswith(SITE), (page, href)
            target = PUBLIC_ROUTES.get(url.path)
            assert target is not None, (page, href)
            if fragment:
                _verify_anchor(target, fragment, page, href)
        elif url.hostname == "github.com" and url.path.startswith("/MivernLabs/mivern-forge/"):
            assert href.startswith(REPO), (page, href)
            _verify_repo_link(page, href, url.path, fragment)
        elif not url.scheme and not url.netloc:
            assert page not in PUBLIC_PAGES, (page, href)
            target = (page.parent / unquote(url.path)).resolve() if url.path else page
            if _is_left_out(target):
                continue
            assert target.is_relative_to(ROOT) and target.exists(), (page, href)
            if fragment:
                _verify_anchor(target, fragment, page, href)


def test_plan_reference_explains_carry_preview_identity() -> None:
    text = " ".join((CLI / "plan.md").read_text(encoding="utf-8").split())
    assert "The JSON `plan_key` and `run_id` describe the run without the carry." in text


def test_limits_reference_describes_files_adapter_planning() -> None:
    text = (CLI.parent / "limits.md").read_text(encoding="utf-8")
    (row,) = [line for line in text.splitlines() if line.startswith("| `FilesAdapter`")]
    assert "512" in row and "4,096" in row
    assert "planning" in row and "before checking for reuse" in row


def test_cli_index_lists_commands_and_general_flags() -> None:
    index = CLI / "index.md"
    assert {page.stem for page in CLI.glob("*.md")} == {"index", *COMMANDS}
    links = {
        href.removeprefix(f"{SITE}/reference/cli/")
        for token in _inline_tokens(index)
        if isinstance(href := token.attrGet("href"), str)
        and href.startswith(f"{SITE}/reference/cli/")
    }
    assert links == COMMANDS.keys()
    general_options = _body(index).split("## General options\n", 1)[1].split("\n## ", 1)[0]
    assert set(FLAG.findall(general_options)) == {
        flag for item in ROOT_FLAGS for flag in item.flags
    }


@pytest.mark.parametrize(("name", "command"), COMMANDS.items(), ids=list(COMMANDS))
def test_cli_command_arguments(name: str, command: Command) -> None:
    page = CLI / f"{name}.md"
    assert any(token.attrGet("href") == GENERAL_OPTIONS_URL for token in _inline_tokens(page))
    usage = next(token.content for token in _tokens(page) if token.type == "fence").strip()
    assert usage.startswith(f"forge {name} "), page
    prefix = " ".join([f"forge {name}", *(item.label for item in command.operands)])
    assert usage == prefix or usage.startswith(prefix + " "), (page, usage)
    assert re.findall(r"<([\w-]+)>", usage) == [
        arg.metavar or arg.name for arg in command.operands
    ], page

    arguments = (*command.operands, *command.options, *command.modal)
    assert set(FLAG.findall(usage)) == {
        flag for item in arguments for flag in item.flags if flag.startswith("-")
    }
    body = _body(page)
    options = body.split("## Arguments and options\n", 1)[1].split("\n## ", 1)[0]
    labels = re.findall(r"^\| `([^`]+)` \|", options, re.MULTILINE)
    assert sorted(labels) == sorted(item.label for item in arguments), page
    defaults = DEFAULT.findall(body)
    choices = [
        (key, tuple(re.findall(r"`([^`]+)`", value))) for key, value in CHOICES.findall(body)
    ]
    assert sorted(defaults) == sorted(
        (arg.name, str(arg.default)) for arg in arguments if arg.default is not None
    ), page
    assert sorted(choices) == sorted((arg.name, arg.choices) for arg in arguments if arg.choices), (
        page
    )


@pytest.mark.parametrize("page", [ROOT / "README.md", *PUBLIC_PAGES], ids=_page_id)
def test_shown_commands_use_real_flags(page: Path) -> None:
    for token in _tokens(page):
        if token.type != "fence" or token.info.strip() != "bash":
            continue
        for line in token.content.replace("\\\n", " ").splitlines():
            if not line.startswith("forge "):
                continue
            words = shlex.split(line.split(" | ", 1)[0], comments=True)
            command = COMMANDS.get(words[1])
            known = ROOT_FLAGS if command is None else (*command.flags, *GENERAL)
            assert command is not None or words[1].startswith("-"), (page, line)
            flags = {word.split("=", 1)[0] for word in words if word.startswith("-")}
            assert flags <= {flag for item in known for flag in item.flags}, (page, line)


def test_compare_guide_links_use_its_title() -> None:
    guide = DOCS / "guides" / "compare-runs.md"
    frontmatter = FRONTMATTER.match(guide.read_text(encoding="utf-8"))
    assert frontmatter is not None
    title = yaml.safe_load(frontmatter[1])["title"]
    for path in (
        ROOT / "README.md",
        DOCS / "index.md",
        DOCS / "getting-started" / "first-ml-pipeline.md",
        DOCS / "guides" / "post-train-and-publish.md",
    ):
        assert f"[{title}]({SITE}/guides/compare-runs)" in path.read_text(encoding="utf-8")
    comparison = COMMANDS["compare"]
    step = next(option for option in comparison.options if option.name == "--step")
    assert "rank" in step.description
