"""Start the command line without loading execution dependencies."""

from __future__ import annotations

import os
import sys
from collections.abc import Iterable
from contextlib import redirect_stderr, redirect_stdout
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from typing import NoReturn, TextIO


class _ConsoleOutput:
    """Let command and step code keep writing after the console reader has left."""

    def __init__(self, stream: TextIO) -> None:
        self._stream = stream

    def __getattr__(self, name: str) -> object:
        if name == "_stream":  # A copy asks for attributes before it has any.
            raise AttributeError(name)
        return getattr(self._stream, name)

    def __reduce__(self) -> tuple[object, ...]:
        # Libraries send step code to worker processes, which have a console of their own.
        return getattr, (sys, "stdout" if self._stream is sys.__stdout__ else "stderr")

    def write(self, text: str) -> int:
        try:
            return self._stream.write(text)
        except BrokenPipeError:
            self._discard()
            return len(text)

    def writelines(self, lines: Iterable[str]) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        try:
            self._stream.flush()
        except BrokenPipeError:
            self._discard()

    def _discard(self) -> None:
        from mivern_forge.cli_help import discard_closed_pipe

        discard_closed_pipe(self._stream)


def main(
    argv: Sequence[str] | None = None, *, force_exit: Callable[[int], NoReturn] | None = None
) -> int:
    # Python has no stream object for a descriptor the caller closed (2>&-).
    if sys.stdout is None:
        sys.stdout = open(os.devnull, "w", encoding="utf-8")
    if sys.stderr is None:
        sys.stderr = open(os.devnull, "w", encoding="utf-8")
    words = list(sys.argv[1:] if argv is None else argv)
    try:
        if words[:1] == ["__complete"]:
            if words[1:2] == ["--"]:
                from mivern_forge.completion import respond

                respond(words[2:])
            return 0
        from mivern_forge.cli_help import output_may_close, parse

        arguments = parse(words)
        if arguments.command is None:
            return 2
        if arguments.command == "completion":
            from mivern_forge.completion import SCRIPTS

            with output_may_close():
                print(SCRIPTS[arguments.shell], end="")
            return 0

        from mivern_forge.cli import _INSPECTION_COMMANDS, _dispatch, _unexpected_error
        from mivern_forge.cli_help import discard_closed_pipe
        from mivern_forge.terminal import Terminal

        color = getattr(arguments, "color", None)
        # Inspection commands stop reading and writing as soon as their pipe closes.
        inspecting = arguments.command in _INSPECTION_COMMANDS
        stdout = sys.stdout if inspecting else cast("TextIO", _ConsoleOutput(sys.stdout))
        stderr = cast("TextIO", _ConsoleOutput(sys.stderr))
        with redirect_stdout(stdout), redirect_stderr(stderr):
            output = Terminal(stdout, color)
            errors = Terminal(stderr, color)
            try:
                status = _dispatch(arguments, output, errors, force_exit)
            except Exception as error:  # noqa: BLE001 - the CLI owns the failure report
                status = _unexpected_error(error, errors)
            try:
                if not inspecting:
                    stdout.flush()
            except OSError as error:  # For example a full disk behind a redirect.
                errors.write(f"forge: Could not write the output. {error}")
                discard_closed_pipe(stdout)
                status = status or 1
            stderr.flush()
            return status
    except KeyboardInterrupt:
        if words[:1] == ["__complete"]:
            return 0
        print("forge: Interrupted", file=sys.stderr)
        return 130


def console() -> int:
    return main(force_exit=os._exit)
