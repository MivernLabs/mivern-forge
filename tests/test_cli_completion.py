from __future__ import annotations

import io
import os
import pty
import select
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from mivern_forge.cli_entry import main
from mivern_forge.cli_help import print_help
from mivern_forge.cli_table import COMMANDS
from mivern_forge.completion import SCRIPTS, candidates
from mivern_forge.pipeline.state_schema import prepare_state
from mivern_forge.suggestions import suggest
from mivern_forge.terminal import Terminal

RUN = "-odd:sp ace'\"$(touch injected);\t\n\x1b[31m"
STEP = "step: '$(touch injected);\t\nnext"


@pytest.fixture
def catalog(tmp_path: Path) -> Path:
    workspace = tmp_path / "workspace ' :"
    workspace.mkdir()
    db = workspace / "control.sqlite"
    prepare_state(db)
    with sqlite3.connect(db) as conn:
        conn.execute("INSERT INTO runs VALUES (?, 'key', '{}', 'failed', 0, '', NULL, 1)", (RUN,))
        conn.execute("INSERT INTO run_details VALUES (?, 'pipe', '{}', '{}')", (RUN,))
        conn.execute(
            "INSERT INTO tasks (run_id, name, status) VALUES (?, ?, 'failed')", (RUN, STEP)
        )
        conn.execute(
            "INSERT INTO tasks (run_id, name, status, result_id) VALUES (?, 'done', 'succeeded', 1)",
            (RUN,),
        )
    return workspace


def test_callback_uses_command_table(catalog: Path) -> None:
    assert candidates(["sh"]) == [("show", COMMANDS["show"].description)]
    assert candidates(["run", "--allow"]) == [
        ("--allow-modal", "Allow steps on Modal. They cost money")
    ]
    assert candidates(["show", "--allow"]) == []
    assert candidates(["runs", "--status=succ"])[0][0] == "--status=succeeded"
    assert candidates(["completion", "f"])[0][0] == "fish"
    assert candidates(["publish", "--confirm", ""]) == []
    assert candidates(["publish", "--confirm=abc"]) == []
    assert candidates(["prune", "--confirm", ""]) == []
    assert candidates(["prune", f"--workspace={catalog}", "--", "other", "-odd"])[0][0] == RUN
    assert candidates(["show", f"--workspace={catalog}", "--", "-odd"])[0][0] == RUN
    assert candidates(["logs", "--workspace", str(catalog), "--step=ste", "--", RUN, ""]) == []
    assert candidates(["retry", "--workspace", str(catalog), "--", RUN, ""]) == [(STEP, "failed")]
    assert {
        name for name, _ in candidates(["explain", "--workspace", str(catalog), "--", RUN, ""])
    } == {"done", STEP}
    assert candidates(["logs", "--workspace", str(catalog), f"--step={STEP}", "--", RUN, ""]) == []
    release_id = "a" * 64
    (catalog / "releases" / release_id).mkdir(parents=True)
    (catalog / "releases" / "another-folder").mkdir()
    assert candidates(["publish", "--workspace", str(catalog), ""]) == [
        (release_id, "Saved release")
    ]


def test_callback_opens_existing_catalog_read_only(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connect = sqlite3.connect

    def checked(database: str, *, uri: bool, timeout: float) -> sqlite3.Connection:
        connection = connect(database, uri=uri, timeout=timeout)
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            connection.execute("CREATE TABLE completion_probe (name TEXT)")
        return connection

    monkeypatch.setattr(sqlite3, "connect", checked)
    database = catalog / "control.sqlite"
    before = database.read_bytes()
    assert candidates(["show", "--workspace", str(catalog), "--", ""])
    assert database.read_bytes() == before
    assert list(catalog.iterdir()) == [database]


def test_callback_keeps_missing_damaged_and_v1_workspaces_untouched(tmp_path: Path) -> None:
    missing = tmp_path / "missing"
    assert candidates(["show", "--workspace", str(missing), ""]) == []
    assert not missing.exists()
    damaged = tmp_path / "control.sqlite"
    damaged.write_bytes(b"not a database")
    assert candidates(["show", "--workspace", str(tmp_path), ""]) == []
    assert damaged.read_bytes() == b"not a database"

    old = tmp_path / "old"
    old.mkdir()
    db = old / "control.sqlite"
    with sqlite3.connect(db) as conn:
        conn.executescript(
            "PRAGMA user_version=1;"
            "CREATE TABLE runs (run_id TEXT, status TEXT);"
            "CREATE TABLE tasks (run_id TEXT, name TEXT, status TEXT, outputs_json TEXT);"
            "INSERT INTO runs VALUES ('saved', 'failed');"
            "INSERT INTO tasks VALUES ('saved', 'waiting', 'failed', NULL);"
            "INSERT INTO tasks VALUES ('saved', 'done', 'succeeded', '{}');"
        )
    before = db.read_bytes()
    assert candidates(["show", "--workspace", str(old), ""]) == [("saved", "failed")]
    assert candidates(["retry", "saved", "--workspace", str(old), ""]) == [("waiting", "failed")]
    assert db.read_bytes() == before
    assert list(old.iterdir()) == [db]


def test_callback_limits_runs_to_latest_100(catalog: Path) -> None:
    with sqlite3.connect(catalog / "control.sqlite") as conn:
        conn.executemany(
            "INSERT INTO runs VALUES (?, 'key', '{}', 'pending', 0, '', NULL, 1)",
            ((f"new-{i}",) for i in range(105)),
        )
    values = candidates(["show", "--workspace", str(catalog), ""])
    assert [name for name, _ in values] == [f"new-{i}" for i in range(104, 4, -1)]


def test_lightweight_import_and_callback(catalog: Path) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import runpy, sys\n"
            "import mivern_forge\n"
            "def check():\n"
            "    denied = ('yaml', 'pydantic', 'mivern_forge.adapters', 'modal', 'huggingface_hub')\n"
            "    assert not [name for name in sys.modules if any(\n"
            "        name == item or name.startswith(item + '.') for item in denied)]\n"
            "check()\n"
            "sys.argv = ['forge', '__complete', '--', 'show', '--workspace', sys.argv[1], '--', '']\n"
            "try:\n"
            "    runpy.run_module('mivern_forge', run_name='__main__')\n"
            "except SystemExit as error:\n"
            "    assert error.code == 0\n"
            "check()\n",
            str(catalog),
        ],
        capture_output=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stderr == b""
    assert result.stdout.endswith("pipe · failed\n".encode())


def test_public_names_keep_identity_and_surface_late_import_errors() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import importlib, pickle, mivern_forge\n"
            "assert set(mivern_forge.__all__) <= set(dir(mivern_forge))\n"
            "assert 'pydantic' not in __import__('sys').modules\n"
            "original = importlib.import_module\n"
            "def broken(name):\n"
            "    raise AttributeError('inside the imported module')\n"
            "importlib.import_module = broken\n"
            "try:\n"
            "    from mivern_forge import Pipeline\n"
            "except ImportError as error:\n"
            "    assert str(error.__cause__) == 'inside the imported module'\n"
            "else:\n"
            "    raise AssertionError('missing import error')\n"
            "importlib.import_module = original\n"
            "for name in mivern_forge.__all__:\n"
            "    value = getattr(mivern_forge, name)\n"
            "    scope = {}\n"
            "    exec('from mivern_forge import ' + name, scope)\n"
            "    assert value is scope[name] and value is pickle.loads(pickle.dumps(value)), name\n",
        ],
        capture_output=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(("columns", "stacked"), [(50, True), (80, False), (120, False)])
def test_help_layout(columns: int, stacked: bool) -> None:
    stream = io.StringIO()
    terminal = Terminal(stream, color=False)
    terminal.columns = columns
    print_help(None, terminal)
    assert ("  completion\n    Print" in stream.getvalue()) is stacked
    assert all(len(line) <= min(columns, 80) for line in stream.getvalue().splitlines())


@pytest.mark.parametrize(
    ("words", "guess"),
    [
        (["rn"], "run"),
        (["run", "never.yaml", "--allow"], "--allow-modal"),
        (["runs", "--status", "succeded"], "succeeded"),
        (["publish", "id", "--too", "acme/help"], "--to"),
    ],
)
def test_parser_suggests_without_running(
    words: list[str], guess: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit:
        main(words)
    assert exit.value.code == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert err.startswith("forge: ")
    assert f"\n  Did you mean {guess}?\n" in err


def test_run_step_and_yaml_suggestions(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: demo\n"
        "execution: {}\nsteps:\n  source: {operation: {python: missing.py:source}}\n",
        encoding="utf-8",
    )
    assert main(["plan", str(path)]) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err.startswith("forge: pipeline.yaml has an unknown key: execution\n")
    assert "  Did you mean executor?\n  Valid keys: apiVersion, kind, name, " in err

    path.write_text(path.read_text().replace("execution: {}", "executor: {concurency: 2}"))
    assert main(["plan", str(path)]) == 1
    assert (
        "  Did you mean concurrency?\n  Valid keys: type, concurrency\n" in capsys.readouterr().err
    )

    (tmp_path / "missing.py").write_text("def source() -> int:\n    return 1\n", encoding="utf-8")
    path.write_text(path.read_text().replace("concurency", "concurrency"))
    workspace = ["--workspace", str(tmp_path / "workspace")]
    assert main(["run", str(path), "--run-id", "first", *workspace]) == 0
    capsys.readouterr()

    assert main(["show", "frist", *workspace]) == 1
    assert capsys.readouterr().err.endswith("  Did you mean first?\n")
    assert main(["logs", "first", "--step", "soruce", *workspace]) == 1
    assert capsys.readouterr().err.endswith("  Did you mean source?\n")


def test_suggestion_distance() -> None:
    assert suggest("ab", ["cd"]) is None
    assert suggest("ab", ["ac"]) == "ac"
    assert suggest("ab", ["ba"]) == "ba"
    assert suggest("abcdef", ["abdcef"]) == "abdcef"
    assert suggest("star", ["started"]) == "started"
    assert suggest("started", ["start"]) == "start"
    assert suggest("abcd", ["axyd"]) == "axyd"
    assert suggest("abcd", ["axyy"]) is None
    assert suggest("", ["anything"]) is None


def _read_until(fd: int, marker: bytes, *, seconds: float = 8) -> bytes:
    output = bytearray()
    limit = time.monotonic() + seconds
    while marker not in output:
        timeout = max(0, limit - time.monotonic())
        assert select.select([fd], [], [], timeout)[0], bytes(output)
        chunk = os.read(fd, 65536)
        assert chunk, bytes(output)
        # Fish's newer releases ask the terminal for its primary device attributes.
        if b"\x1b[0c" in chunk:
            os.write(fd, b"\x1b[?1;2c")
        output.extend(chunk)
    return bytes(output)


@pytest.fixture
def shell_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    wrapper = tmp_path / "forge"
    program = Path(sys.executable).with_name("forge")
    wrapper.write_text(
        "#!/bin/sh\n"
        f'if [ "$1" = __complete ]; then exec {shlex.quote(str(program))} "$@"; fi\n'
        "printf '%s\\0' \"$@\" > received\nprintf 'CAPTURED\\n'\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("ZDOTDIR", str(tmp_path))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    monkeypatch.setenv("BASH_SILENCE_DEPRECATION_WARNING", "1")
    monkeypatch.setenv("TERM", "xterm")
    monkeypatch.setenv("PS1", "FORGE_READY> ")
    monkeypatch.setenv("PROMPT", "FORGE_READY> ")
    yield tmp_path


@pytest.mark.parametrize("shell", ["bash", "zsh", "fish"])
def test_real_shell_tab_preserves_arguments(
    shell: str, shell_environment: Path, catalog: Path
) -> None:
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"{shell} is not installed")
    setup = shell_environment / "setup"
    preamble = {
        # Bash can be built to read a system file that sets its own prompt.
        "bash": "PS1='FORGE_READY> '\n",
        "zsh": "autoload -Uz compinit && compinit -D\n",
        "fish": "function fish_prompt; printf 'FORGE_READY> '; end\n",
    }[shell]
    setup.write_text(preamble + SCRIPTS[shell], encoding="utf-8")
    args = {
        "bash": ["--noprofile", "--rcfile", str(setup), "-i"],
        "zsh": ["-f", "-i"],
        "fish": ["--no-config", "-i", "-C", f"source {setup}"],
    }[shell]
    pid, fd = pty.fork()
    if pid == 0:
        os.execv(executable, [executable, *args])
    try:
        _read_until(fd, b"FORGE_READY> ")
        if shell == "zsh":
            os.write(fd, f"source {setup}\n".encode())
            _read_until(fd, b"FORGE_READY> ")
        (shell_environment / "unique-file.yaml").touch()
        if shell == "fish":
            quote = "'" + str(catalog).replace("'", "\\'") + "'"
        else:
            quote = shlex.quote(str(catalog))
        workspace = f"--workspace {quote}"
        for command, expected in (
            (
                f"forge show {workspace} -- -odd:\t",
                ["show", "--workspace", str(catalog), "--", RUN],
            ),
            (
                f"forge retry {workspace} -- -odd:\tstep:\t",
                ["retry", "--workspace", str(catalog), "--", RUN, STEP],
            ),
            ("forge plan unique-\t", ["plan", "unique-file.yaml"]),
            ("forge plan --profile=unique-\t", ["plan", "--profile=unique-file.yaml"]),
        ):
            os.write(fd, command.encode() + b"\r")
            output = _read_until(fd, b"CAPTURED")
            if b"FORGE_READY> " not in output.split(b"CAPTURED", 1)[-1]:
                _read_until(fd, b"FORGE_READY> ")
            received = (shell_environment / "received").read_bytes()
            assert received.split(b"\0") == [value.encode() for value in [*expected, ""]]
            assert not (shell_environment / "injected").exists()
    finally:
        os.close(fd)
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
