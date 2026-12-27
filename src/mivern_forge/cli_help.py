"""Parse command-line arguments and display Forge's help pages."""

from __future__ import annotations

import argparse
import os
import sys
import textwrap
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any, NoReturn, TextIO

from mivern_forge.cli_set import parse_set_args
from mivern_forge.cli_table import APPROVALS, COMMANDS, GENERAL, ROOT_FLAGS, Argument, Command
from mivern_forge.suggestions import suggest
from mivern_forge.terminal import BOLD, Terminal
from mivern_forge.text import clean_text


@contextmanager
def output_may_close() -> Iterator[None]:
    """Write to stdout, and accept a reader such as head that stops early."""
    try:
        yield
        sys.stdout.flush()
    except BrokenPipeError:
        discard_closed_pipe(sys.stdout)


def discard_closed_pipe(stream: TextIO) -> None:
    """Send later output of a console stream nowhere. Python flushes it again at exit."""
    descriptor = stream.fileno()
    closed = os.fstat(descriptor)
    # With 2>&1 both streams end in the same pipe, and a child process can write to either.
    same = [other for other in (1, 2) if _is_same_file(other, closed)]
    with open(os.devnull, "wb") as null:
        for target in {descriptor, *same}:
            os.dup2(null.fileno(), target)


def _is_same_file(descriptor: int, status: os.stat_result) -> bool:
    try:
        return os.path.samestat(os.fstat(descriptor), status)
    except OSError:
        return False


def _usage(name: str | None) -> str:
    if name is None:
        return "forge <command> [options]"
    command = COMMANDS[name]
    required = [
        "(" + " | ".join(option.label for option in group) + ")"
        for group in command.exclusive
        if group[0].required
    ]
    grouped = {option for group in command.exclusive for option in group}
    required.extend(
        option.label for option in command.options if option.required and option not in grouped
    )
    operands = [argument.label for argument in command.operands]
    return " ".join(["forge", name, *operands, *required, "[options]"])


def _heading(terminal: Terminal, text: str) -> None:
    terminal.write(terminal.paint(text, BOLD))


def _rows(terminal: Terminal, rows: Sequence[tuple[str, str]], *, alignment: int) -> None:
    columns = min(80, terminal.columns)
    for label, description in rows:
        if columns < 60 or len(label) > alignment:
            terminal.write(f"  {label}")
            indent = "    "
        else:
            indent = f"  {label:<{alignment}}  "
        for line in textwrap.wrap(
            description,
            max(columns, 20),
            initial_indent=indent,
            subsequent_indent=" " * len(indent),
            break_on_hyphens=False,
        ):
            terminal.write(line)


def _arguments(terminal: Terminal, title: str, items: Sequence[Argument]) -> None:
    if not items:
        return
    terminal.write()
    _heading(terminal, title)
    rows = []
    for item in items:
        description = item.description
        if item.choices:
            description += ". Choices: " + ", ".join(item.choices)
        if item.default is not None:
            description += f". Default: {item.default}"
        rows.append((item.label, description))
    _rows(terminal, rows, alignment=17)


def _wrapped(terminal: Terminal, text: str, *, indent: str = "") -> None:
    for line in textwrap.wrap(
        text, min(80, max(20, terminal.columns)), initial_indent=indent, subsequent_indent=indent
    ):
        terminal.write(line)


def print_help(name: str | None, terminal: Terminal) -> None:
    _wrapped(terminal, f"Usage  {_usage(name)}")
    terminal.write()
    examples: tuple[str, ...]
    if name is None:
        terminal.write("Plan, run and inspect Forge pipelines.")
        for group in dict.fromkeys(command.group for command in COMMANDS.values()):
            terminal.write()
            _heading(terminal, group)
            _rows(
                terminal,
                [
                    (key, command.description)
                    for key, command in COMMANDS.items()
                    if command.group == group
                ],
                alignment=10,
            )
        _arguments(terminal, "Options", ROOT_FLAGS)
        examples = ("forge run pipeline.yaml", "forge show my-run")
    else:
        command = COMMANDS[name]
        _wrapped(terminal, f"{command.description}.")
        _arguments(terminal, "Arguments", command.operands)
        _arguments(terminal, "Options", command.options)
        _arguments(
            terminal,
            _provider_heading(name, command),
            command.modal,
        )
        _arguments(terminal, "General options", GENERAL)
        terminal.write()
        _heading(terminal, "Exit codes")
        cancellation = "   3 cancelled" if command.can_cancel else ""
        _wrapped(
            terminal,
            f"0 succeeded   1 failed   2 wrong command{cancellation}   130 Ctrl-C",
            indent="  ",
        )
        examples = command.examples
    terminal.write()
    _heading(terminal, "Examples")
    for example in examples:
        terminal.write(f"  {example}")


def _provider_heading(name: str, command: Command) -> str:
    what = "Steps" if name in {"plan", "run", "retry"} else "Files"
    places = "Modal and Vast.ai" if "--allow-vast" in command.provider_approvals else "Modal"
    return f"{what} on {places}"


def given_approvals(arguments: argparse.Namespace) -> tuple[str, ...]:
    """Return the options of a command that allow a provider and that the user wrote."""
    return tuple(
        flag
        for flag in COMMANDS[arguments.command].provider_approvals
        if getattr(arguments, flag.removeprefix("--").replace("-", "_"))
    )


class _HelpAction(argparse.Action):
    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: str | Sequence[Any] | None,
        option_string: str | None = None,
    ) -> NoReturn:
        assert isinstance(parser, _ForgeParser)
        with output_may_close():
            print_help(parser.command_name, Terminal(sys.stdout, parser.help_color))
        parser.exit()


class _VersionAction(argparse.Action):
    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: str | Sequence[Any] | None,
        option_string: str | None = None,
    ) -> NoReturn:
        from importlib.metadata import version

        with output_may_close():
            print(f"forge {version('mivern-forge')}")
        parser.exit()


class _ForgeParser(argparse.ArgumentParser):
    def __init__(
        self,
        *,
        words: Sequence[str],
        command_name: str | None = None,
        help_color: bool | None = None,
        **kwargs: Any,
    ) -> None:
        if sys.version_info >= (3, 14):
            kwargs["color"] = False
        super().__init__(allow_abbrev=False, add_help=False, **kwargs)
        self.command_name = command_name
        self.help_color = help_color
        self.guess: str | None = None
        self.words = words

    def _check_value(self, action: argparse.Action, value: object) -> None:
        try:
            super()._check_value(action, value)
        except argparse.ArgumentError:
            options = action.choices
            if isinstance(value, str) and options is not None:
                self.guess = suggest(value, (item for item in options if isinstance(item, str)))
            raise

    def error(self, message: str) -> NoReturn:
        print(f"forge: {clean_text(message)}", file=sys.stderr)
        flags = ROOT_FLAGS if self.command_name is None else COMMANDS[self.command_name].flags
        guess = self.guess
        if guess is None and message.startswith("the following arguments are required"):
            # A misspelled option can be the reason why a required one is missing.
            guess = _option_suggestion(self.words, flags)
        if guess:
            print(f"  Did you mean {clean_text(guess)}?", file=sys.stderr)
        print(f"Usage  {_usage(self.command_name)}", file=sys.stderr)
        self.exit(2)


def _option_suggestion(words: Sequence[str], options: Sequence[Argument]) -> str | None:
    long_names = {item.name.removeprefix("--") for item in options}
    guesses = long_names - {name.removeprefix("--") for name in APPROVALS}
    for word in words:
        if word == "--":
            break
        if not word.startswith("--"):
            continue
        name = word.partition("=")[0].removeprefix("--")
        if name not in long_names:
            guess = suggest(name, guesses)
            if guess is not None:
                return f"--{guess}"
    return None


def _add(
    parser: argparse.ArgumentParser | argparse._MutuallyExclusiveGroup,
    item: Argument,
    *,
    in_group: bool = False,
) -> None:
    spec: dict[str, Any] = {}
    if item.action == "help":
        spec.update(action=_HelpAction, nargs=0, default=argparse.SUPPRESS)
    elif item.action == "version":
        spec.update(action=_VersionAction, nargs=0, default=argparse.SUPPRESS)
    else:
        spec["action"] = item.action
    if item.metavar:
        spec["metavar"] = item.metavar
    if item.dest:
        spec["dest"] = item.dest
    if item in GENERAL and item.action in {"store_true", "store_false"}:
        spec["default"] = argparse.SUPPRESS
    elif item.default is not None:
        spec["default"] = item.default
    if item.choices:
        spec["choices"] = item.choices
    if item.type:
        spec["type"] = item.type
    if item.repeated:
        spec.update(nargs="*", default=[])
    if item.required and not in_group:
        spec["required"] = True
    parser.add_argument(*item.flags, **spec)


def parse(words: Sequence[str]) -> argparse.Namespace:
    help_color = None
    for word in words:
        if word == "--":
            break
        if word in {"--color", "--no-color"}:
            help_color = word == "--color"
    parser = _ForgeParser(prog="forge", words=words, help_color=help_color)
    for item in ROOT_FLAGS:
        _add(parser, item)
    subparsers = parser.add_subparsers(dest="command")
    commands = {}
    for name, command in COMMANDS.items():
        child = subparsers.add_parser(name, words=words, command_name=name, help_color=help_color)
        commands[name] = child
        grouped = set()
        for pair in command.exclusive:
            group = child.add_mutually_exclusive_group(required=pair[0].required)
            for item in pair:
                _add(group, item, in_group=True)
                grouped.add(item)
        for item in (*command.operands, *command.flags):
            if item not in grouped:
                _add(child, item)
    arguments, extras = parser.parse_known_args(words)
    selected = arguments.command
    if selected == "compare" and extras:
        # argparse leaves trailing run IDs in extras when options separate the operands.
        end_options = extras.index("--") if "--" in extras else len(extras)
        if all(not word.startswith("-") for word in extras[:end_options]):
            arguments.runs.extend(extras[:end_options] + extras[end_options + 1 :])
            extras.clear()
    if extras:
        flags = ROOT_FLAGS if selected is None else COMMANDS[selected].flags
        message = f"unrecognized arguments: {' '.join(extras)}"
        failed = commands.get(selected, parser)
        failed.guess = _option_suggestion(extras, flags)
        failed.error(message)
    if selected == "compare" and len(arguments.runs) == 1:
        if arguments.metric is not None or arguments.scope is not None:
            commands[selected].error("--metric and --scope need one run ID or at least three")
    if selected == "logs":
        if arguments.part is not None and arguments.step is None:
            commands[selected].error("--part requires --step STEP")
        if arguments.output and arguments.step is None:
            commands[selected].error("--output requires --step STEP")
        if arguments.json and (arguments.output or arguments.follow):
            commands[selected].error("--json cannot be used with --output or --follow")
        if arguments.output and (arguments.after is not None or arguments.limit is not None):
            commands[selected].error("--output cannot be used with --after or --limit")
        approvals = given_approvals(arguments)
        if approvals and arguments.profile is None:
            commands[selected].error(f"{approvals[0]} requires --profile FILE")
        if arguments.profile is not None and not approvals:
            choices = " or ".join(COMMANDS["logs"].provider_approvals)
            commands[selected].error(f"--profile requires {choices}")
        if approvals and not arguments.output:
            commands[selected].error(f"--profile and {approvals[0]} need --output")
        if arguments.follow and arguments.limit is not None:
            commands[selected].error("--follow cannot be used with --limit")
    if selected in {"plan", "run"}:
        try:
            arguments.set = parse_set_args(arguments.set or ())
        except ValueError as error:
            commands[selected].error(str(error))
    if selected in {"plan", "run"} and arguments.carry is not None:
        carries: dict[str, str] = {}
        for choice in arguments.carry:
            step, _, run = choice.partition("=")
            if not step or not run or "=" in run:
                commands[selected].error("Use --carry STEP=RUN")
            if step in carries:
                commands[selected].error(f"Name step {step} only once with --carry")
            carries[step] = run
        arguments.carry = carries
        if selected == "plan" and arguments.workspace is None:
            commands[selected].error("--carry requires --workspace DIR")
        if selected == "run" and arguments.resume:
            commands[selected].error("--resume uses the saved carry. Omit --carry")
    if selected == "run" and arguments.carry is None:
        if arguments.confirm is not None or arguments.reason is not None:
            commands[selected].error("--confirm and --reason require --carry STEP=RUN")
    if selected is None:
        print_help(None, Terminal(sys.stderr, help_color))
    return arguments
