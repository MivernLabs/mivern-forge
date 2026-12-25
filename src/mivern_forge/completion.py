"""Complete CLI words using the command table and read-only workspace queries."""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path

from mivern_forge.cli_table import COMMANDS, ROOT_FLAGS, WORKSPACE, WORKSPACE_DIR, Argument
from mivern_forge.terminal import clean_text
from mivern_forge.workspace_paths import CONTROL_DB, RELEASES

Candidate = tuple[str, str]


def _catalog(workspace: str, *, run: str | None = None, retry: bool = False) -> list[Candidate]:
    import sqlite3

    try:
        path = Path(workspace, CONTROL_DB).absolute()
        if not path.is_file():
            return []
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=0.05)) as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in {1, 2}:
                return []
            if run is not None:
                query = "SELECT name, status FROM tasks WHERE run_id = ?"
                if retry:
                    query += (
                        " AND outputs_json IS NULL" if version == 1 else " AND result_id IS NULL"
                    )
                return [
                    (name, str(status))
                    for name, status in db.execute(query + " ORDER BY name", (run,))
                    if isinstance(name, str)
                ]
            has_details = db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='run_details'"
            ).fetchone()
            if has_details:
                rows = db.execute(
                    "SELECT runs.run_id, pipeline, status FROM runs "
                    "LEFT JOIN run_details USING (run_id) ORDER BY runs.rowid DESC LIMIT 100"
                )
                return [
                    (run_id, f"{pipeline} · {status}" if pipeline else str(status))
                    for run_id, pipeline, status in rows
                    if isinstance(run_id, str)
                ]
            return [
                (run_id, str(status))
                for run_id, status in db.execute(
                    "SELECT run_id, status FROM runs ORDER BY rowid DESC LIMIT 100"
                )
                if isinstance(run_id, str)
            ]
    except (OSError, sqlite3.Error, ValueError):
        return []


def run_ids(workspace: str) -> list[str]:
    return [name for name, _ in _catalog(workspace)]


def _releases(workspace: str) -> list[Candidate]:
    try:
        return [
            (entry.name, "Saved release")
            for entry in sorted(Path(workspace, RELEASES).iterdir())
            if re.fullmatch(r"[0-9a-f]{64}", entry.name) and entry.is_dir()
        ]
    except (OSError, ValueError):
        return []


def _matching(candidates: Sequence[Candidate], prefix: str, attach: str = "") -> list[Candidate]:
    return [
        (attach + value, clean_text(description))
        for value, description in candidates
        if value.startswith(prefix) and value and "\0" not in value
    ]


def candidates(words: Sequence[str]) -> list[Candidate]:
    *before, prefix = words or [""]
    command_name = None
    command = None
    flags = {flag: item for item in ROOT_FLAGS for flag in item.flags}
    pending: Argument | None = None
    operands: list[str] = []
    positional_only = False
    workspace = WORKSPACE_DIR
    for word in before:
        if pending is not None:
            if pending.name == WORKSPACE.name:
                workspace = word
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
                elif option.name == WORKSPACE.name:
                    workspace = value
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
        # A completion script handles the path using the shell's own file completion.
        return [(attached, pending.value + "\0" + prefix)]
    if pending.value == "run":
        matches = _catalog(workspace)
    elif pending.value == "step" and operands:
        matches = _catalog(workspace, run=operands[0], retry=command_name == "retry")
    elif pending.value == "release":
        matches = _releases(workspace)
    else:
        matches = [(choice, pending.description) for choice in pending.choices]
    if not attached and (not positional_only or pending.name.startswith("-")):
        # Use -- for positional IDs starting with a hyphen and --option=VALUE for option values.
        matches = [(value, detail) for value, detail in matches if not value.startswith("-")]
    return _matching(matches, prefix, attached)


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
    shell = os.environ.get("_FORGE_COMPLETE_SHELL")
    trim = ""
    if shell == "bash":
        if len(words) != 2:
            return
        line, fragment = words
        words = _bash_words(line)
        prefix = words[-1] if words else ""
        # Readline replaces only the text after its last unquoted word-break character.
        suffix = _bash_words("forge " + fragment)[-1] if fragment else ""
        if prefix.endswith(suffix) and len(prefix) > len(suffix):
            before_suffix = prefix[: len(prefix) - len(suffix)]
            if before_suffix.endswith((":", "=")):
                trim = before_suffix
    for value, description in candidates(words):
        kind, separator, path = description.partition("\0")
        if shell in {"bash", "zsh", "fish"}:
            if separator:
                if trim and path.startswith(trim):
                    path = path[len(trim) :]
                fields = (kind, value.removeprefix(trim), path)
            else:
                fields = ("value", value.removeprefix(trim), description)
            sys.stdout.write("\0".join(fields) + "\0")
        elif not separator:
            # A line-oriented form for direct calls. The shells use NUL-separated fields.
            escapes = {"\\": r"\\", "\t": r"\t", "\n": r"\n", "\r": r"\r"}
            escaped = "".join(
                escapes.get(
                    char,
                    rf"\x{ord(char):02x}" if ord(char) < 32 or 127 <= ord(char) < 160 else char,
                )
                for char in value
            )
            print(f"{escaped}\t{description}")


SCRIPTS = {
    "bash": r"""_forge_complete() {
    local kind value detail path
    COMPREPLY=()
    while IFS= read -r -d '' kind &&
          IFS= read -r -d '' value &&
          IFS= read -r -d '' detail; do
        case $kind in
            value) COMPREPLY+=("$value") ;;
            file|directory)
                while IFS= read -r -d '' path; do
                    COMPREPLY+=("$value$path")
                done < <(
                    shopt -s nullglob
                    for path in "$detail"*; do
                        [[ $kind == file || -d $path ]] && printf '%s\0' "$path"
                    done
                ) ;;
        esac
    done < <(_FORGE_COMPLETE_SHELL=bash command forge __complete -- \
                "${COMP_LINE:0:COMP_POINT}" "$2" 2>/dev/null)
}
complete -o filenames -F _forge_complete forge
""",
    "zsh": r"""#compdef forge
_forge_complete() {
    local kind value detail word
    local -a input found descriptions
    for word in "${(@)words[2,CURRENT]}"; do
        input+=("${(Q)word}")
    done
    while IFS= read -r -d '' kind &&
          IFS= read -r -d '' value &&
          IFS= read -r -d '' detail; do
        case $kind in
            value)
                found+=("$value")
                descriptions+=("${(V)value}  $detail") ;;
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
    set -l line (commandline -pc | string collect -a)
    set -l prefix (commandline -ct | string collect -a)
    set -l previous_length (math (string length -- "$line") - (string length -- "$prefix"))
    # Tokenize without expanding substitutions, and preserve newlines in earlier values.
    set -l words
    if test "$previous_length" -gt 0
        string sub -l $previous_length -- "$line" | string collect -a | string join0 |
            read --null --tokenize --array words
    end
    set -l decoded (string unescape -- "$prefix" | string collect -a)
    if not set -q decoded[1]
        set decoded "$prefix"
    end
    set -l fields (_FORGE_COMPLETE_SHELL=fish command forge __complete -- $words[2..] "$decoded" 2>/dev/null | string split0)
    if test (count $fields) = 3; and test "$fields[1]" = value
        if string match -q -- "*"(printf '\t')"*" "$fields[2]"
            # Fish reserves a literal tab as the delimiter before a description.
            set -l escaped (string escape -- "$fields[2]")
            if commandline -t -r -- "$escaped " 2>/dev/null
                commandline -f repaint
            end
            return
        end
    end
    for offset in (seq 1 3 (count $fields))
        set -l value_index (math $offset + 1)
        set -l detail_index (math $offset + 2)
        switch $fields[$offset]
            case value
                if not string match -q -- "*"(printf '\t')"*" "$fields[$value_index]"
                    printf '%s\t%s\0' "$fields[$value_index]" "$fields[$detail_index]"
                end
            case file directory
                set -l paths
                if test "$fields[$offset]" = file
                    set paths (__fish_complete_path "$fields[$detail_index]")
                else
                    set paths (__fish_complete_directories "$fields[$detail_index]")
                end
                for path in $paths
                    printf '%s%s\0' "$fields[$value_index]" "$path"
                end
        end
    end
end
complete -c forge -f -a '(__forge_complete | string split0)'
""",
}
