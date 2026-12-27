"""Complete CLI words using the command table and read-only workspace queries."""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Iterable, Sequence
from contextlib import closing
from pathlib import Path
from typing import NamedTuple

from mivern_forge.cli_table import COMMANDS, ROOT_FLAGS, WORKSPACE, WORKSPACE_DIR, Argument
from mivern_forge.text import clean_text
from mivern_forge.workspace_paths import CONTROL_DB, RELEASES, RUN_ID


class Candidate(NamedTuple):
    value: str
    description: str
    # The shell completes a path itself. Then the value is only the option before it.
    kind: str = "value"


def _saved(rows: Iterable[tuple[object, str]]) -> list[Candidate]:
    """Drop names that Forge cannot create, because a shell could run a command in them."""
    return [
        Candidate(name, description)
        for name, description in rows
        if isinstance(name, str) and re.fullmatch(RUN_ID, name)
    ]


def _catalog(
    workspace: str,
    *,
    run: str | None = None,
    parts_of: str | None = None,
    retry: bool = False,
    finished_parts: bool = False,
) -> list[Candidate]:
    import sqlite3

    try:
        path = Path(workspace, CONTROL_DB).absolute()
        if not path.is_file():
            return []
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=0.05)) as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in {1, 2}:
                return []
            if run is not None and parts_of is not None:
                # A list can have 10,000 values. Bound the number of suggestions.
                prefix = f"{parts_of}:"
                results = (
                    "result_id IS NOT NULL"
                    if finished_parts
                    else "attempt_id IS NOT NULL AND result_id IS NULL"
                )
                return _saved(
                    (name.removeprefix(prefix), str(status))
                    for name, status in db.execute(
                        "SELECT name, status FROM tasks WHERE run_id = ? "
                        "AND substr(name, 1, length(?)) = ? "
                        f"AND {results} "
                        "ORDER BY length(name), name LIMIT 100",
                        (run, prefix, prefix),
                    )
                )
            if run is not None:
                # A run can have 10,000 parts, whose names have a colon.
                query = "SELECT name, status FROM tasks WHERE run_id = ? AND instr(name, ':') = 0"
                if retry:
                    query += (
                        " AND outputs_json IS NULL" if version == 1 else " AND result_id IS NULL"
                    )
                    if version == 2:  # Forge refuses to retry a step that the user carried.
                        query += (
                            " AND NOT EXISTS (SELECT 1 FROM runs, "
                            "json_each(runs.plan_json, '$.steps') AS step "
                            "WHERE runs.run_id = tasks.run_id AND step.key = tasks.name "
                            "AND json_extract(step.value, '$.carried') IS NOT NULL)"
                        )
                return _saved(
                    (name, str(status))
                    for name, status in db.execute(query + " ORDER BY name", (run,))
                )
            has_details = db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='run_details'"
            ).fetchone()
            if has_details:
                rows = db.execute(
                    "SELECT runs.run_id, pipeline, status FROM runs "
                    "LEFT JOIN run_details USING (run_id) ORDER BY runs.rowid DESC LIMIT 100"
                )
                return _saved(
                    (run_id, f"{pipeline} · {status}" if pipeline else str(status))
                    for run_id, pipeline, status in rows
                )
            return _saved(
                (run_id, str(status))
                for run_id, status in db.execute(
                    "SELECT run_id, status FROM runs ORDER BY rowid DESC LIMIT 100"
                )
            )
    except (OSError, sqlite3.Error, ValueError):
        return []


def run_ids(workspace: str) -> list[str]:
    return [run.value for run in _catalog(workspace)]


def _releases(workspace: str) -> list[Candidate]:
    try:
        return [
            Candidate(entry.name, "Saved release")
            for entry in sorted(Path(workspace, RELEASES).iterdir())
            if re.fullmatch(r"[0-9a-f]{64}", entry.name) and entry.is_dir()
        ]
    except (OSError, ValueError):
        return []


def _matching(choices: Iterable[tuple[str, str]], prefix: str, attach: str = "") -> list[Candidate]:
    return [
        Candidate(attach + value, clean_text(description))
        for value, description in choices
        if value.startswith(prefix)
    ]


def candidates(words: Sequence[str]) -> list[Candidate]:
    *before, prefix = words or [""]
    command_name = None
    command = None
    flags = {flag: item for item in ROOT_FLAGS for flag in item.flags}
    pending: Argument | None = None
    operands: list[str] = []
    positional_only = False
    given = {WORKSPACE.name: WORKSPACE_DIR}
    for word in before:
        if pending is not None:
            given[pending.name] = word
            pending = None
            continue
        if not positional_only and word == "--":
            positional_only = True
            continue
        if not positional_only and word.startswith("-") and word != "-":
            flag, equals, value = word.partition("=")
            option = flags.get(flag)
            if option is None:
                return []
            if option.takes_value:
                if not equals:
                    pending = option
                else:
                    given[option.name] = value
            continue
        if command is None:
            command_name = word
            command = COMMANDS.get(word)
            if command is None:
                return []
            flags = {flag: item for item in command.flags for flag in item.flags}
        else:
            operands.append(word)

    attached = ""
    if pending is None:
        if not positional_only and prefix.startswith("-"):
            flag, equals, value = prefix.partition("=")
            if equals:
                pending = flags.get(flag)
                if pending is None or not pending.takes_value:
                    return []
                prefix, attached = value, flag + equals
            else:
                return _matching(
                    [(flag, option.description) for flag, option in flags.items()], prefix
                )
        elif command is None:
            return _matching([(name, spec.description) for name, spec in COMMANDS.items()], prefix)
        elif len(operands) < len(command.operands):
            pending = command.operands[len(operands)]
        elif command.operands and command.operands[-1].repeated:
            pending = command.operands[-1]

    if pending is None:
        return []
    if pending.value in {"file", "directory"}:
        return [Candidate(attached, "", pending.value)]
    workspace = os.path.expanduser(given[WORKSPACE.name])
    saved: Iterable[Candidate] = ()
    if pending.value == "run":
        saved = _catalog(workspace)
    elif pending.value == "carry":
        step, equals, run = prefix.partition("=")
        if equals and re.fullmatch(RUN_ID, step):
            saved = _catalog(workspace)
            prefix, attached = run, attached + step + equals
    elif pending.value == "step" and operands:
        saved = _catalog(workspace, run=operands[0], retry=command_name == "retry")
    elif pending.value == "part" and operands:
        # Only forge logs takes the step as an option.
        named = operands[1] if len(operands) > 1 else given.get("--step")
        if named is not None:
            saved = _catalog(
                workspace, run=operands[0], parts_of=named, finished_parts=command_name == "get"
            )
    elif pending.value == "release":
        saved = _releases(workspace)
    choices = [(item.value, item.description) for item in saved]
    choices += [(choice, pending.description) for choice in pending.choices]
    return _matching(choices, prefix, attached)


def _bash_words(line: str) -> list[str]:
    from shlex import shlex

    lexer = shlex(line, posix=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    words: list[str] = []
    try:
        words.extend(lexer)
    except ValueError:
        # The last word may have an open quote or a trailing backslash while typing.
        return [*words[1:], lexer.token]
    if line.endswith((" ", "\t", "\n")) and lexer.token == "":
        words.append("")
    return words[1:]


def respond(words: Sequence[str]) -> None:
    """Write the kind, value and description of each candidate, each with a NUL at its end."""
    if os.environ.get("_FORGE_COMPLETE_SHELL") == "bash":
        # Bash splits its own list of words at = and :, so it sends the line.
        words = _bash_words(words[0]) if words else []
    encoding = sys.getfilesystemencoding()
    for value, description, kind in candidates(words):
        for field in (kind, value, description):
            sys.stdout.buffer.write(field.encode(encoding, "replace") + b"\0")
    sys.stdout.buffer.flush()


# Values hold only letters, digits and . _ - = so they need no quoting. Each shell completes and
# quotes file names itself.
SCRIPTS = {
    "bash": r"""_forge_complete() {
    local kind value description
    COMPREPLY=()
    while IFS= read -r -d '' kind &&
          IFS= read -r -d '' value &&
          IFS= read -r -d '' description; do
        case $kind in
            value)
                # Bash completes only the part after the last unquoted =.
                [[ $2 == *=* || $value != *=* ]] || value=${value##*=}
                COMPREPLY+=("$value") ;;
            file) compopt -o default 2>/dev/null ;;
            directory) compopt -o dirnames 2>/dev/null ;;
        esac
    done < <(_FORGE_COMPLETE_SHELL=bash command forge __complete -- \
                "${COMP_LINE:0:COMP_POINT}" 2>/dev/null)
}
if type compopt >/dev/null 2>&1; then
    complete -F _forge_complete forge
else
    # Bash 3 cannot ask for file names from inside the function.
    complete -o default -F _forge_complete forge
fi
""",
    "zsh": r"""#compdef forge
_forge_complete() {
    local kind value description word
    local -a input found descriptions
    for word in "${(@)words[2,CURRENT-1]}"; do
        input+=("${(Q)word}")
    done
    input+=("${(Q)PREFIX}")
    while IFS= read -r -d '' kind &&
          IFS= read -r -d '' value &&
          IFS= read -r -d '' description; do
        case $kind in
            value)
                found+=("$value")
                descriptions+=("$value  $description") ;;
            file|directory)
                [[ -z $value ]] || compset -P "$value"
                if [[ $kind == directory ]]; then _files -/; else _files; fi
                return ;;
        esac
    done < <(_FORGE_COMPLETE_SHELL=zsh command forge __complete -- "${input[@]}" 2>/dev/null)
    (( $#found )) && compadd -V forge -d descriptions -- "${found[@]}"
}
compdef _forge_complete forge
""",
    "fish": r"""function __forge_complete
    set -l words (commandline -opc)
    set -l typed (commandline -ct)
    set -l prefix (string unescape -- "$typed"; or string trim -l -c "\"'" -- "$typed")
    set -l fields (_FORGE_COMPLETE_SHELL=fish command forge __complete -- $words[2..] "$prefix" 2>/dev/null | string split0)
    while set -q fields[3]
        switch $fields[1]
            case value
                printf '%s\t%s\n' $fields[2] "$fields[3]"
            case file directory
                set -l path (string replace -- "$fields[2]" '' "$typed")
                set -l found (complete -C"a-command-without-completions $path")
                if test $fields[1] = directory
                    set found (string match -- '*/' $found)
                end
                for item in $found
                    printf '%s%s\n' "$fields[2]" "$item"
                end
        end
        set -e fields[1..3]
    end
end
complete -c forge -f -a '(__forge_complete)'
""",
}
