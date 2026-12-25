"""Start the command line without loading execution dependencies."""

from __future__ import annotations

import os
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from typing import NoReturn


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

        from mivern_forge.cli import _dispatch, _unexpected_error
        from mivern_forge.terminal import Terminal

        color = getattr(arguments, "color", None)
        output = Terminal(sys.stdout, color)
        errors = Terminal(sys.stderr, color)
        try:
            return _dispatch(arguments, output, errors, force_exit)
        except Exception as error:  # noqa: BLE001 - the CLI owns the failure report
            return _unexpected_error(error, errors)
    except KeyboardInterrupt:
        if words[:1] == ["__complete"]:
            return 0
        print("forge: Interrupted", file=sys.stderr)
        return 130


def console() -> int:
    return main(force_exit=os._exit)
