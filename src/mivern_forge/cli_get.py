"""Print or export a verified workspace result."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from mivern_forge.pipeline.artifacts import ArtifactRef, ordered_bytes
from mivern_forge.pipeline.authoring import ArtifactValue, PartsValue
from mivern_forge.pipeline.storage import _copy_pinned
from mivern_forge.pipeline.values import PORTS
from mivern_forge.saved_results import _open_result, _select_result
from mivern_forge.terminal import Terminal
from mivern_forge.text import TerminalText, clean_text, encodable_text
from mivern_forge.workspace import Workspace

# JSON already escapes C0 controls. Keep the rest of the terminal controls escaped too.
_JSON_TERMINAL_CONTROLS = {char: f"\\u{char:04x}" for char in range(0x7F, 0xA0)}


def _require_new(destination: Path) -> None:
    if destination.exists() or destination.is_symlink():
        raise ValueError(f"{str(destination)!r} already exists. Choose a new path with --to")


def _export(value: ArtifactValue, destination: Path, *, single_file: bool) -> None:
    with TemporaryDirectory(prefix=".forge-get-", dir=destination.parent) as temporary:
        staged = Path(temporary) / "result"
        if isinstance(value, PartsValue):
            staged.write_bytes(ordered_bytes(value.value) + b"\n")
        else:
            store, ref = value.store, value.ref
            manifest = store.read_manifest(ref)
            root = store._payload_root(store._directory(ref.path))
            if single_file and len(manifest.payloads) != 1:
                raise ValueError(
                    "Expected exactly one file in the saved result. See forge show --all"
                )
            for item in manifest.payloads:
                source = store._payload(root, item.path)
                target = staged if single_file else staged / item.path
                target.parent.mkdir(parents=True, exist_ok=True)
                if _copy_pinned(source, target, item.size_bytes) != (item.sha256, item.size_bytes):
                    raise ValueError(f"Saved result file {item.path!r} changed during the copy")
        _require_new(destination)
        staged.rename(destination)


def _json_output(ref: ArtifactRef) -> bool:
    return (ref.kind, ref.contract) == (PORTS["json"].kind, PORTS["json"].contract)


def run_get(arguments: argparse.Namespace, terminal: Terminal) -> None:
    destination = None if arguments.to is None else Path(arguments.to)
    if destination is not None:
        if "\0" in str(destination):
            raise ValueError("The --to path contains a null character. Choose a new path")
        _require_new(destination)
        if not destination.parent.is_dir():
            raise ValueError(f"The parent of {str(destination)!r} must exist. Create it first")

    workspace = Workspace(arguments.workspace)
    selected = _select_result(
        workspace.run(arguments.run),
        arguments.step,
        output=arguments.output,
        part=arguments.part,
    )
    is_json = _json_output(selected.ref)
    if selected.parts is not None:
        if not all(_json_output(part.ref) for part in selected.parts):
            raise ValueError(
                "This result has parts with files. Choose one with --part N and copy it with --to PATH"
            )
        is_json = True
    if destination is None and not is_json:
        kind = {
            PORTS["dataframe"].contract: "DataFrame",
            PORTS["table"].contract: "table",
        }.get(selected.ref.contract, selected.ref.kind)
        raise ValueError(
            f"The result of {selected.label} has artifact kind {kind!r}. Use --to PATH to copy it"
        )

    value = _open_result(
        workspace._state,
        selected,
        profile=arguments.profile,
        allow_modal=arguments.allow_modal,
        allow_vast=arguments.allow_vast,
    )
    if destination is not None:
        is_file = selected.ref.contract == PORTS["file"].contract
        path = destination.parent.resolve(strict=True) / destination.name
        _export(value, path, single_file=is_json or is_file)
        if arguments.json:
            terminal.write(
                json.dumps({"path": str(destination), "artifact_id": value.ref.artifact_id})
            )
        else:
            terminal.write(clean_text(str(destination)))
        return

    data = value.value
    if not terminal.interactive or arguments.json:
        terminal.write(json.dumps(data))
    elif isinstance(data, str):
        shown = TerminalText().strip_controls(data)
        terminal.write(shown if terminal.utf8 else encodable_text(shown, terminal.stream.encoding))
    else:
        shown = json.dumps(data, ensure_ascii=not terminal.utf8, indent=2)
        terminal.write(shown.translate(_JSON_TERMINAL_CONTROLS))
