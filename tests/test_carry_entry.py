"""Public carry previews, confirmation and recovery through the CLI and Python."""

from __future__ import annotations

import json
import shlex
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from forge_carry_fixture import REASON, Training
from test_remote_steps import (  # noqa: F401 - pytest finds the fake provider fixtures by name
    Forge,
    Project,
    forge,
    project,
    remote,
)

from mivern_forge import CarryNotConfirmed, CarryPreview, Pipeline, Step, Workspace
from mivern_forge.cli import main
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline import identity_code
from mivern_forge.pipeline.carry import CarryReasonRequired
from mivern_forge.pipeline.state import StateStore


@pytest.fixture
def files(tmp_path: Path) -> Path:
    (tmp_path / "train.py").write_text(
        "from pathlib import Path\n\n"
        "def train(value: int) -> int:\n"
        "    with Path(__file__).with_name('train.calls').open('a') as calls:\n"
        "        calls.write('trained\\n')\n"
        "    return value + 1\n"
    )
    (tmp_path / "evaluate.py").write_text(
        "def evaluate(model: int) -> int:\n    raise ValueError('metric is undefined')\n"
    )
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\n"
        "kind: Pipeline\n"
        "name: carry-entry\n"
        "steps:\n"
        "  train:\n"
        "    operation: {python: './train.py:train'}\n"
        "    inputs: {value: 3}\n"
        "  evaluate:\n"
        "    operation: {python: './evaluate.py:evaluate'}\n"
        "    inputs: {model: 'step://train/result'}\n"
    )
    return pipeline


def _options(pipeline: Path) -> list[str]:
    return [str(pipeline), "--workspace", str(pipeline.parent / "runs"), "--no-color"]


def _next_command(stderr: str) -> list[str]:
    return shlex.split(next(line for line in stderr.splitlines() if line.startswith("forge run ")))


def _code(stderr: str) -> str:
    command = _next_command(stderr)
    return command[command.index("--confirm") + 1]


def test_cli_carry_flow(
    files: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(identity_code, "process_started_ns", time.time_ns)
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    first = capsys.readouterr()
    assert first.out == "" and "Step evaluate failed" in first.err
    evaluate = files.with_name("evaluate.py")
    evaluate.write_text("def evaluate(model: int) -> int:\n    return model * 2\n")
    draft = ["run", *options, "--run-id", "second", "--carry", "train=first"]
    assert main(draft) == 1
    preview = capsys.readouterr()
    assert preview.out == ""
    assert "Carry train from run first, made " in preview.err
    assert "Code and environment are unchanged." in preview.err
    assert "Files: verified" in preview.err
    assert preview.err.count("Nothing was started.") == 1
    assert "Nothing has started." not in preview.err
    assert "\x1b" not in preview.err
    assert _next_command(preview.err)[1:] == [
        "run",
        str(files),
        "--workspace",
        options[2],
        "--run-id",
        "second",
        "--carry",
        "train=first",
        "--confirm",
        _code(preview.err),
        "--reason",
        "TEXT",
    ]
    catalog = Workspace(options[2])
    assert [run.run_id for run in catalog.runs()] == ["first"]
    assert main(["plan", *options, "--carry", "train=first"]) == 0
    planned = capsys.readouterr()
    plan = json.loads(planned.out)
    assert main(["plan", *options]) == 0
    plain = json.loads(capsys.readouterr().out)
    assert plan["plan_key"] == plain["plan_key"] and plan["run_id"] == plain["run_id"]
    assert plan["reuse_preview"]["train"]["status"] == "carries"
    assert plan["reuse_preview"]["evaluate"]["task_key"] is not None
    assert _code(planned.err) == _code(preview.err)
    assert main([*draft, "--confirm", "\x1b[31mwrong", "--reason", REASON]) == 1
    wrong = capsys.readouterr()
    assert wrong.out == "" and "\x1b" not in wrong.err
    assert _code(wrong.err) == _code(preview.err)
    assert main([*draft, "--confirm", _code(preview.err)]) == 2
    assert "requires --reason TEXT" in capsys.readouterr().err
    evaluate.write_text("def evaluate(model: int) -> int:\n    return model * 3\n")
    assert main(draft) == 1
    assert _code(capsys.readouterr().err) == _code(preview.err)
    train = files.with_name("train.py")
    train.write_text(train.read_text().replace("return value + 1", "return value + 2"))
    assert main([*draft, "--confirm", _code(preview.err), "--reason", REASON]) == 1
    changed = capsys.readouterr().err
    assert _code(changed) != _code(preview.err)
    assert "code_sha256" in changed and "train.py" in changed
    assert [run.run_id for run in catalog.runs()] == ["first"]
    yaml = files.read_text()
    files.write_text(yaml.replace("value: 3", "value: 4"))
    assert main(draft) == 1
    assert "params.binding.value" in capsys.readouterr().err
    files.write_text(yaml)

    confirmed = _next_command(changed)[1:]
    confirmed[-1] = f"\x1b[32m{REASON}\nChecked the caller"
    result = subprocess.run(
        [sys.executable, "-m", "mivern_forge", *confirmed],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    outcome = json.loads(result.stdout)
    assert outcome["status"] == "succeeded" and outcome["plan_key"] != plan["plan_key"]
    assert files.with_name("train.calls").read_text() == "trained\n"
    old = catalog.run("first").steps["train"].result
    new = catalog.run("second").steps["train"]
    assert old is not None and new.result is not None
    assert new.result.origin_id == old.result_id and not new.attempts
    assert outcome["outputs"]["train"]["result"]["artifact_id"] == old.outputs["result"].artifact_id
    assert main(["show", "second", "--workspace", options[2]]) == 0
    assert "carried from run first" in capsys.readouterr().out
    assert main(["get", "second", "train", "--workspace", options[2]]) == 0
    assert capsys.readouterr().out == "4\n"
    assert main(["explain", "second", "train", "--workspace", options[2]]) == 0
    explanation = capsys.readouterr().out
    assert "carried from run first" in explanation
    assert f"{REASON} Checked the caller" in explanation and "\x1b" not in explanation
    assert main(["run", *options, "--run-id", "second"]) == 1
    message = capsys.readouterr().err
    assert "--resume or resume=True" in message and "use a new run ID" in message
    assert main([*draft, "--confirm", _code(changed), "--reason", REASON]) == 1
    assert "--resume or resume=True" in capsys.readouterr().err
    assert main(["run", *options, "--run-id", "second", "--resume"]) == 0
    capsys.readouterr()
    evaluate.write_text("def evaluate(model: int) -> int:\n    return model * 4\n")
    for args in (["run", *options, "--run-id", "second"], draft):
        assert main(args) == 1
        message = capsys.readouterr().err
        assert "use a new run ID" in message
        assert "resume" not in message and "forge run " not in message


@pytest.mark.parametrize(
    ("command", "flags", "message"),
    [
        ("plan", ["--carry", "train=first"], "requires --workspace"),
        ("run", ["--confirm", "wrong"], "require --carry"),
        ("run", ["--reason", REASON], "require --carry"),
        ("run", ["--carry", "train"], "Use --carry STEP=RUN"),
        ("run", ["--carry", "train=first", "--carry", "train=second"], "only once"),
        ("run", ["--resume", "--carry", "train=first"], "Omit --carry"),
    ],
)
def test_carry_usage(
    command: str, flags: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as stopped:
        main([command, "missing.yaml", *flags])
    assert stopped.value.code == 2
    assert message in capsys.readouterr().err


def test_plan_preview_names_changed_packages(
    files: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    distribution = files.parent / "example_carry-1.dist-info"
    distribution.mkdir()
    metadata = distribution / "METADATA"
    metadata.write_text("Metadata-Version: 2.1\nName: example-carry\nVersion: 1\n")
    monkeypatch.syspath_prepend(str(files.parent))
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    capsys.readouterr()
    metadata.write_text("Metadata-Version: 2.1\nName: example-carry\nVersion: 2\n")

    control = Path(options[2]) / "control.sqlite"
    saved = control.read_bytes()
    assert main(["plan", *options, "--carry", "train=first"]) == 0
    preview = capsys.readouterr().err
    assert 'environment_sha256\n      example-carry  ["1"] to ["2"]' in preview
    assert control.read_bytes() == saved


@pytest.mark.parametrize("cache", ["never", "reuse"])
def test_carry_preview_shows_trace_notes(
    files: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, cache: str
) -> None:
    monkeypatch.syspath_prepend(str(files.parent))
    helper = files.with_name(f"helper_{cache}.py")
    helper.write_text("def scale(value):\n    return value + 1\n")
    files.with_name("train.py").write_text(
        "import importlib\nimport subprocess\n"
        "def train(value: int) -> int:\n"
        "    if value < 0:\n"
        "        subprocess.run(['true'], check=True)\n"
        f"    return importlib.import_module('hel' + 'per_{cache}').scale(value)\n"
    )
    files.write_text(files.read_text().replace("  train:\n", f"  train:\n    cache: {cache}\n"))
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    capsys.readouterr()
    pipeline = load_pipeline(files)
    before = pipeline.preview_carry({"train": "first"}, workspace=options[2])
    helper.write_text("def scale(value):\n    return value + 2\n")

    after = pipeline.preview_carry({"train": "first"}, workspace=options[2])
    assert after.steps[0].changed == ()
    assert any("importlib.import_module" in problem for problem in after.steps[0].problems)
    assert any("subprocess.run" in warning for warning in after.steps[0].warnings)
    assert before.code == after.code
    different_notes = after.model_copy(
        update={"steps": (after.steps[0].model_copy(update={"problems": (), "warnings": ()}),)}
    )
    assert different_notes.code == after.code
    for command, code in (("run", 1), ("plan", 0)):
        assert main([command, *options, "--carry", "train=first"]) == code
        stderr = capsys.readouterr().err
        assert "Forge found no change in the code it can follow." in stderr
        assert "Code and environment are unchanged." not in stderr
        assert stderr.count("importlib.import_module") == 1
        assert stderr.count("subprocess.run") == 1


@pytest.mark.parametrize("run_id", ["bad id", "-bad", "\x1b[31mbad", "first"])
def test_run_id_refused_before_carry_preview(
    files: Path, capsys: pytest.CaptureFixture[str], run_id: str
) -> None:
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    capsys.readouterr()
    assert main(["run", *options, f"--run-id={run_id}", "--carry", "train=first"]) == 1
    stderr = capsys.readouterr().err
    expected = "use a new run ID" if run_id == "first" else "Invalid pipeline run ID"
    assert expected in stderr
    assert "forge run " not in stderr and "\x1b" not in stderr


@pytest.mark.parametrize("workspace", [".forge", "-ws"])
def test_next_command_handles_workspace_option(
    files: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, workspace: str
) -> None:
    monkeypatch.chdir(files.parent)
    argv = ["run", str(files), f"--workspace={workspace}"]
    assert main([*argv, "--run-id", "first"]) == 1
    capsys.readouterr()
    files.with_name("evaluate.py").write_text(
        "def evaluate(model: int) -> int:\n    return model\n"
    )
    assert main([*argv, "--run-id", "second", "--carry", "train=first"]) == 1
    command = _next_command(capsys.readouterr().err)
    if workspace == "-ws":
        assert "--workspace=-ws" in command
    else:
        assert all(not arg.startswith("--workspace") for arg in command)
    command[-1] = REASON
    assert main(command[1:]) == 0


def test_preview_without_saved_provenance_uses_digests_without_loading_reports(
    files: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    capsys.readouterr()
    state = StateStore(options[2])
    with state.connection(write=True) as db:
        db.execute("DELETE FROM run_details WHERE run_id = 'first'")
    train = files.with_name("train.py")
    train.write_text(train.read_text().replace("return value + 1", "return value + 2"))
    before = state.saved_plan("first")["steps"]["train"]["operation"]["code_sha256"]
    after = (
        load_pipeline(files).plan(options[2]).snapshot["steps"]["train"]["operation"]["code_sha256"]
    )
    assert before != after
    command = """
import sys
from mivern_forge.config import load_pipeline
preview = load_pipeline(sys.argv[1]).preview_carry({"train": "first"}, workspace=sys.argv[2])
print(preview)
for module in ("terminal", "workspace", "explanation"):
    assert f"mivern_forge.{module}" not in sys.modules, module
"""
    result = subprocess.run(
        [sys.executable, "-c", command, str(files), options[2]],
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert f"{before[:12]} to {after[:12]}" in result.stdout
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("reason", ["\x1b[31m", "\x07"])
def test_carry_requires_visible_reason(
    files: Path, capsys: pytest.CaptureFixture[str], reason: str
) -> None:
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    capsys.readouterr()
    command = ["run", *options, "--run-id", "second", "--carry", "train=first"]
    assert main(command) == 1
    code = _code(capsys.readouterr().err)
    assert main([*command, "--confirm", code, "--reason", reason]) == 2
    assert "requires --reason" in capsys.readouterr().err
    with pytest.raises(CarryReasonRequired):
        load_pipeline(files).run(
            options[2], run_id="third", carry={"train": "first"}, confirm=code, reason=reason
        )
    assert [run.run_id for run in Workspace(options[2]).runs()] == ["first"]


def test_python_carry(tmp_path: Path) -> None:
    def pipeline(training: Training) -> Pipeline:
        registry = training.runner.registry
        steps: list[Step] = []
        for name in ("prepare", "train", "evaluate"):
            spec = training.spec.steps[name]
            inputs = {"source": steps[-1].output} if steps else {}
            steps.append(
                Step(name, registry.require(spec.operation), inputs=inputs, params=spec.params)
            )
        return Pipeline("numbers", steps, base_dir=tmp_path, registry=registry)

    original = Training(tmp_path, evaluate="f")
    with pytest.raises(ValueError, match="metric"):
        pipeline(original).run(tmp_path, run_id="first")
    fixed = Training(tmp_path, code="a")
    edited = pipeline(fixed)
    wanted = {"train": "first"}
    preview = edited.preview_carry(wanted, workspace=tmp_path)
    assert isinstance(preview, CarryPreview)
    assert [item.step for item in preview.steps] == ["prepare", "train"]
    assert "because train read its output" in str(preview) and preview.code in str(preview)
    for code in (None, "wrong"):
        with pytest.raises(CarryNotConfirmed, match="Carry train from run first") as raised:
            edited.run(tmp_path, run_id="second", carry=wanted, confirm=code)
        assert raised.value.preview == preview
    assert len(Workspace(tmp_path).runs()) == 1
    with pytest.raises(ValueError, match="Say why"):
        edited.run(tmp_path, run_id="second", carry=wanted, confirm=preview.code, reason=" ")
    with pytest.raises(ValueError, match="require a carry"):
        edited.run(tmp_path, confirm=preview.code)
    result = edited.run(
        tmp_path, run_id="second", carry=wanted, confirm=preview.code, reason=REASON
    )
    assert result.status == "succeeded" and fixed.calls == {"evaluate": 1}


def test_confirmed_cli_carry_fails_when_a_file_is_damaged(
    files: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    capsys.readouterr()
    command = ["run", *options, "--run-id", "second", "--carry", "train=first"]
    assert main(command) == 1
    code = _code(capsys.readouterr().err)
    workspace = Path(options[2])
    catalog = Workspace(workspace)
    result = catalog.run("first").steps["train"].result
    assert result is not None
    folder = workspace / "artifacts" / result.outputs["result"].path / "payload"
    (payload,) = folder.iterdir()
    payload.chmod(0o600)
    payload.write_bytes(b"damaged")
    assert main([*command, "--confirm", code, "--reason", REASON]) == 1
    assert "cannot use the result carried from run first" in capsys.readouterr().err
    second = catalog.run("second")
    assert second.status == "failed" and not second.steps["train"].attempts
    assert files.with_name("train.calls").read_text() == "trained\n"


@pytest.mark.parametrize("after", [False, True])
def test_cli_resumes_after_a_kill(
    files: Path, capsys: pytest.CaptureFixture[str], after: bool
) -> None:
    options = _options(files)
    assert main(["run", *options, "--run-id", "first"]) == 1
    capsys.readouterr()
    files.with_name("evaluate.py").write_text(
        "def evaluate(model: int) -> int:\n    return model\n"
    )
    command = ["run", *options, "--run-id", "second", "--carry", "train=first"]
    assert main(command) == 1
    command += ["--confirm", _code(capsys.readouterr().err), "--reason", REASON]
    kill = f"""
import os, signal, sys
from mivern_forge.cli import main
from mivern_forge.pipeline.state import StateStore
accept = StateStore.accept_carried
def killed(*args, **kwargs):
    if {after!r}:
        accept(*args, **kwargs)
    os.kill(os.getpid(), signal.SIGKILL)
StateStore.accept_carried = killed
sys.exit(main(sys.argv[1:]))
"""
    stopped = subprocess.run(
        [sys.executable, "-c", kill, *command], capture_output=True, timeout=30, check=False
    )
    assert stopped.returncode == -signal.SIGKILL, stopped.stderr
    assert main(["run", *options, "--run-id", "second", "--resume"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "succeeded"
    assert files.with_name("train.calls").read_text() == "trained\n"


def test_cli_carries_every_modal_step(project: Project, forge: Forge) -> None:  # noqa: F811 - fixtures
    project.pipeline(fit=remote("numbers"))
    forge.run()
    options = project.command("two", "--carry", "fit=one")
    preview = forge(*options, code=1)
    assert "Files: at a provider, unchecked" in preview
    plan = forge(
        "plan",
        str(project.root / "x.yaml"),
        "--workspace",
        str(project.workspace),
        "--profile",
        str(project.root / "profile.yaml"),
        "--carry",
        "fit=one",
    )
    assert json.loads(plan.splitlines()[0])["reuse_preview"]["fit"]["status"] == "carries"
    assert "fit runs on Modal" not in plan
    assert _code(plan) == _code(preview)
    confirm = ["--confirm", _code(preview), "--reason", REASON]
    required = forge(*(arg for arg in options if arg != "--allow-modal"), *confirm, code=1)
    assert "Add --allow-modal" in required
    forge(*options, *confirm)
    assert project.jobs() == 1 and not project.attempts("fit", "two")
