"""The `forge prune` command."""

from __future__ import annotations

import argparse
import json
import shlex
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from mivern_forge.compute.profile import ModalProfile, load_profile
from mivern_forge.pruning import KeptFiles, PruneItem, PrunePreview
from mivern_forge.pruning_delete import (
    PreviewChanged,
    PruneInterrupted,
    PruneReport,
    preview_prune,
    prune,
)
from mivern_forge.terminal import BOLD, CYAN, GREEN, RED, YELLOW, Cell, Terminal, clean_text
from mivern_forge.workspace import Workspace

# How many runs with files at a provider the text names. JSON has all of them.
_SHOWN_RUNS = 5
_WHAT = {"work": "working copies", "checkpoints": "checkpoints"}


def add_prune_command(add_parser: Callable[..., argparse.ArgumentParser]) -> None:
    help_text = "List the working copies and checkpoints that nothing needs, or delete that list"
    command = add_parser("prune", help=help_text, description=help_text)
    command.add_argument("runs", nargs="*", metavar="RUN", help="Saved run ID (default: every run)")
    command.add_argument(
        "--workspace", default=".forge", help="Workspace directory (default: .forge)"
    )
    command.add_argument(
        "--confirm", metavar="CODE", help="Delete exactly what the preview with this code showed"
    )
    command.add_argument("--json", action="store_true", help="Print JSON")
    command.add_argument(
        "--profile", metavar="FILE", help="YAML profile of the Volume with checkpoints of the runs"
    )
    command.add_argument(
        "--allow-modal",
        action="store_true",
        help="Authorize reading files on Modal, and deleting them with --confirm",
    )


def run_prune(arguments: argparse.Namespace, output: Terminal) -> int:
    """Print the preview, or delete it. Return 1 if a file of the list stayed."""
    if (arguments.profile is not None) != arguments.allow_modal:
        raise ValueError("Use --profile FILE and --allow-modal together")
    profile: ModalProfile | None = None
    if arguments.profile is not None:
        profile = load_profile(arguments.profile)
    # Opening the workspace can repair its state, which takes the lock that a prune then holds.
    state = Workspace(arguments.workspace)._state
    if arguments.confirm is None:
        preview = preview_prune(state, arguments.runs, profile)
        if arguments.json:
            code = preview.code if preview.items else None
            totals = {"code": code, "size_bytes": preview.size_bytes}
            _print_json(output, preview.model_dump(mode="json") | totals)
        else:
            _show_preview(output, preview, arguments)
        return 0
    status = 0
    try:
        report = prune(state, arguments.runs, profile, confirm=arguments.confirm)
    except PreviewChanged as error:
        raise ValueError(f"{error}. See the new list with: {_command(arguments)}") from error
    except PruneInterrupted as error:
        report, status = error.report, 130
    if arguments.json:
        _print_json(output, report.model_dump(mode="json") | {"size_bytes": report.size_bytes})
    else:
        _show_report(output, report, arguments)
    return status or int(bool(report.failed))


@dataclass(frozen=True)
class _Row:
    run_id: str
    step: str
    what: str
    size_bytes: int | None
    folders: int
    reason: str = ""


def _rows(entries: Sequence[tuple[PruneItem | KeptFiles, str]]) -> list[_Row]:
    """Add up the entries of each step that have the same reason, in their first order."""
    groups: dict[tuple[str, str, str, str], list[PruneItem | KeptFiles]] = {}
    for entry, reason in entries:
        key = (entry.run_id, entry.step, _WHAT[entry.kind], reason)
        groups.setdefault(key, []).append(entry)
    rows = []
    for (run_id, step, what, reason), group in groups.items():
        sizes = [entry.size_bytes for entry in group if entry.size_bytes is not None]
        size = sum(sizes) if len(sizes) == len(group) else None
        rows.append(_Row(run_id, step, what, size, len(group), reason))
    return rows


def _show_preview(terminal: Terminal, preview: PrunePreview, arguments: argparse.Namespace) -> None:
    removed = _rows([(item, "") for item in preview.items])
    kept = _rows([(item, item.reason) for item in preview.kept])
    if terminal.interactive:
        if removed:
            _heading(terminal, "Forge can delete")
            _table(terminal, removed)
            terminal.write()
        if kept:
            _heading(terminal, "Forge keeps")
            _table(terminal, kept)
            terminal.write()
    else:
        terminal.write("ACTION\tRUN ID\tSTEP\tFILES\tBYTES\tREASON")
        for action, rows in (("delete", removed), ("keep", kept)):
            for row in rows:
                terminal.write(_line(action, row))
    if preview.remote_runs:
        names = ", ".join(preview.remote_runs[:_SHOWN_RUNS])
        more = len(preview.remote_runs) - _SHOWN_RUNS
        terminal.paragraph(
            f"Forge did not look at Modal. These runs can have checkpoints there: {names}"
            f"{f' and {more} more' if more > 0 else ''}. To include them, run:"
        )
        _show_command(terminal, _command(arguments, profile="FILE"))
    if not removed:
        terminal.paragraph("There is nothing to delete.")
        return
    terminal.paragraph(f"Total: {_size(preview.size_bytes)} in {_folders(len(preview.items))}.")
    terminal.paragraph("Nothing has been deleted. To delete exactly this list, run:")
    _show_command(terminal, f"{_command(arguments)} --confirm {preview.code}")


def _show_report(terminal: Terminal, report: PruneReport, arguments: argparse.Namespace) -> None:
    deleted = f"Deleted {_folders(len(report.deleted))}, {_size(report.size_bytes)}."
    if terminal.interactive:
        done = terminal.mark(deleted, YELLOW if report.failed else GREEN)
        terminal.write(terminal.paint(done.text, done.style))
    else:
        terminal.write(deleted)
    if not report.failed:
        return
    failed = _rows([(failure.item, failure.reason) for failure in report.failed])
    if terminal.interactive:
        terminal.write()
        _heading(terminal, "Not deleted, or not completely", RED)
        _table(terminal, failed)
        terminal.write()
    else:
        for row in failed:
            terminal.write(_line("failed", row))
    terminal.paragraph("See what is left with:")
    _show_command(terminal, _command(arguments))


def _heading(terminal: Terminal, text: str, style: str = BOLD) -> None:
    terminal.write(terminal.paint(text, style))


def _table(terminal: Terminal, rows: Sequence[_Row]) -> None:
    def show_reason(index: int) -> None:
        if rows[index].reason:
            terminal.paragraph(f"{rows[index].reason}.", indent="    ")

    terminal.table(
        ("RUN ID", "STEP", "FILES", "SIZE"),
        [
            (
                Cell(row.run_id),
                Cell(row.step),
                Cell(f"{row.what} ({row.folders})"),
                Cell("not known" if row.size_bytes is None else _size(row.size_bytes)),
            )
            for row in rows
        ],
        indent="  ",
        after_row=show_reason,
    )


def _line(action: str, row: _Row) -> str:
    size = "-" if row.size_bytes is None else str(row.size_bytes)
    cells = (action, row.run_id, row.step, row.what, size, row.reason or "-")
    return "\t".join(clean_text(cell) for cell in cells)


def _show_command(terminal: Terminal, command: str) -> None:
    if terminal.interactive:
        hint = terminal.mark(clean_text(command), CYAN)
        terminal.write(terminal.paint(hint.text, hint.style))
    else:
        terminal.write(f"  {command}")


def _command(arguments: argparse.Namespace, *, profile: str | None = None) -> str:
    """Return the command that shows the preview with the same selection."""
    profile = profile or arguments.profile
    options = [] if arguments.workspace == ".forge" else ["--workspace", arguments.workspace]
    options += [] if profile is None else ["--profile", profile, "--allow-modal"]
    return shlex.join(["forge", "prune", *arguments.runs, *options])


def _folders(count: int) -> str:
    return "1 folder" if count == 1 else f"{count} folders"


def _size(size_bytes: int) -> str:
    """Write a size in the units of 1000 that disks and Modal's prices use."""
    size = float(size_bytes)
    for unit in ("bytes", "kB", "MB", "GB"):
        if size < 1000:
            return f"{size_bytes} bytes" if unit == "bytes" else f"{size:.1f} {unit}"
        size /= 1000
    return f"{size:.1f} TB"


def _print_json(terminal: Terminal, value: object) -> None:
    terminal.write(json.dumps(value, sort_keys=True, allow_nan=False))
