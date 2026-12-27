"""Tests for --set STEP.inputs.NAME=VALUE on plan, run and saved retry."""

from __future__ import annotations

import io
import json
import shlex
import shutil
import signal
import sqlite3
import time
from pathlib import Path

import pytest

from mivern_forge.cli import main
from mivern_forge.pipeline import identity_code
from mivern_forge.workspace import ResultRecord, Workspace


class _TtyAnswer(io.StringIO):
    def isatty(self) -> bool:
        return True


if signal.getsignal(signal.SIGINT) == signal.SIG_IGN:
    # A background test run can inherit an ignored SIGINT.
    signal.signal(signal.SIGINT, signal.default_int_handler)


def _cli(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    code = main(list(args))
    out, err = capsys.readouterr()
    return code, out, err


def _read_json(workspace: Path, run_id: str, step_name: str) -> object:
    step = Workspace(workspace).run(run_id).steps[step_name]
    results = [p.result for p in step.parts.at_positions()] if step.parts else [step.result]
    values = []
    for result in results:
        assert isinstance(result, ResultRecord)
        root = Path(result.store) if result.store is not None else workspace / "artifacts"
        payload = root / result.outputs["result"].path / "payload" / "value.json"
        values.append(json.loads(payload.read_text(encoding="utf-8")))
    return values if step.parts else values[0]


@pytest.fixture
def basic_pipeline(tmp_path: Path) -> Path:
    (tmp_path / "steps.py").write_text(
        "from typing import Any, Literal\n"
        "def train(lr: float, name: str, epochs: int = 1, flag: bool = False, "
        "seed: int | None = None, tags: list[int] | None = None, "
        "meta: dict[str, Any] | None = None, extra: int = 9, "
        'choice: Literal["123", "456"] = "123", '
        'union: str | list[str] = "ok") -> dict[str, Any]:\n'
        '    return {"lr": lr, "name": name, "epochs": epochs, "flag": flag, '
        '"seed": seed, "tags": tags, "meta": meta, "extra": extra, '
        '"choice": choice, "union": union}\n'
        "def finish(summary: dict[str, Any], suffix: str) -> dict[str, Any]:\n"
        '    return {**summary, "suffix": suffix}\n',
        encoding="utf-8",
    )
    path = tmp_path / "train.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: set-demo\nsteps:\n"
        "  train:\n"
        "    operation: {python: ./steps.py:train}\n"
        "    inputs: {lr: 0.1, name: base, epochs: 2, flag: false, seed: 7, tags: [1], "
        'meta: {z: 9, a: 1}, choice: "123", union: ok}\n'
        "    cache: reuse\n    replay_safe: true\n"
        "  finish:\n"
        "    operation: {python: ./steps.py:finish}\n"
        "    inputs: {summary: step://train/result, suffix: done}\n"
        "    cache: reuse\n    replay_safe: true\n",
        encoding="utf-8",
    )
    return path


def test_plan_run_show_and_explain_keep_order_and_match_edited_yaml(
    basic_pipeline: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(identity_code, "process_started_ns", time.time_ns)
    p, ws = str(basic_pipeline), basic_pipeline.parent / "runs"
    flags = (
        "--set",
        "train.inputs.lr=1e-4",
        "--set",
        "train.inputs.name=qwen",
        "--set",
        "train.inputs.flag=true",
        "--set",
        "train.inputs.seed=null",
        "--set",
        "train.inputs.tags=[1, 2]",
        "--set",
        'train.inputs.meta={"b": 2, "a": 1}',
    )

    code, out, _ = _cli(capsys, "plan", p)
    base = json.loads(out)
    assert code == 0 and "set" not in base

    code, out, err = _cli(capsys, "plan", p, *flags)
    assert code == 0
    assert "forge: Set train.inputs.lr  0.1 to 0.0001" in err
    assert 'forge: Set train.inputs.meta  {"z": 9, "a": 1} to {"b": 2, "a": 1}' in err
    # Raw stdout JSON must preserve dict key order inside set.old and set.new.
    assert '{"b": 2, "a": 1}' in out and '{"z": 9, "a": 1}' in out
    plan_json = json.loads(out)
    assert list(plan_json["set"]["train.inputs.meta"]["old"]) == ["z", "a"]
    assert list(plan_json["set"]["train.inputs.meta"]["new"]) == ["b", "a"]

    edited = basic_pipeline.with_name("edited.yaml")
    text = basic_pipeline.read_text(encoding="utf-8")
    for old, new in (
        ("lr: 0.1", "lr: 0.0001"),
        ("name: base", "name: qwen"),
        ("flag: false", "flag: true"),
        ("seed: 7", "seed: null"),
        ("tags: [1]", "tags: [1, 2]"),
        ("meta: {z: 9, a: 1}", "meta: {b: 2, a: 1}"),
    ):
        text = text.replace(old, new)
    edited.write_text(text, encoding="utf-8")
    code, out, _ = _cli(capsys, "plan", str(edited))
    edited_json = json.loads(out)
    assert code == 0 and "set" not in edited_json
    assert (plan_json["plan_key"], plan_json["run_id"]) == (
        edited_json["plan_key"],
        edited_json["run_id"],
    )

    code, out, _ = _cli(capsys, "run", p, "--workspace", str(ws), *flags)
    run_id = json.loads(out)["run_id"]
    assert code == 0 and run_id == plan_json["run_id"]
    assert _read_json(ws, run_id, "finish") == {
        "lr": 0.0001,
        "name": "qwen",
        "epochs": 2,
        "flag": True,
        "seed": None,
        "tags": [1, 2],
        "meta": {"b": 2, "a": 1},
        "extra": 9,
        "choice": "123",
        "union": "ok",
        "suffix": "done",
    }

    # Saved source_json records --set verbatim (preserving 1e-4) and forge show prints it.
    saved = (Workspace(ws).run(run_id).source or {}).get("set")
    assert saved is not None and "--set train.inputs.lr=1e-4" in saved
    code, shown, _ = _cli(capsys, "show", run_id, "--all", "--workspace", str(ws))
    assert code == 0 and f"Set  {saved}" in shown

    assert _cli(capsys, "run", p, "--workspace", str(ws), "--run-id", "base")[0] == 0
    code, out, _ = _cli(
        capsys, "explain", run_id, "train", "--against", "base", "--workspace", str(ws)
    )
    assert code == 0 and "binding.lr  0.1 to 0.0001" in out


@pytest.mark.parametrize(
    ("text", "expected"),
    [("", ""), ("010", "010"), ("2026-12-27", "2026-12-27"), ('"NaN"', "NaN")],
)
def test_non_json_and_quoted_text(
    basic_pipeline: Path, capsys: pytest.CaptureFixture[str], text: str, expected: str
) -> None:
    ws = basic_pipeline.parent / "runs"
    code, out, _ = _cli(
        capsys,
        "run",
        str(basic_pipeline),
        "--workspace",
        str(ws),
        "--set",
        f"train.inputs.name={text}",
    )
    assert code == 0
    output = _read_json(ws, json.loads(out)["run_id"], "train")
    assert isinstance(output, dict) and output["name"] == expected


@pytest.mark.parametrize(
    ("arg", "expected"),
    [
        ("train.inputs.lr=NaN", "train.inputs.lr is nan, and JSON has no such number"),
        ("train.inputs.lr=Infinity", "train.inputs.lr is inf, and JSON has no such number"),
        ("train.inputs.lr=-Infinity", "train.inputs.lr is -inf, and JSON has no such number"),
        ("train.inputs.tags=[1, NaN]", "train.inputs.tags[1] is nan, and JSON has no such number"),
        (
            'train.inputs.meta={"a": Infinity}',
            "train.inputs.meta['a'] is inf, and JSON has no such number",
        ),
        ('train.inputs.meta={"a": 1, "a": 2}', "duplicate JSON key 'a'"),
        ("train.inputs.epochs=1.5", "Step train cannot use input epochs"),
        ("trian.inputs.lr=0.01", "  Did you mean train?"),
        ("train.inputs.epchs=5", "  Did you mean epochs?"),
        ("train.inputs.extra=5", "The pipeline file does not give input extra for step train"),
        ("train.inputs.meta.a=5", "replaces one whole input at a time"),
    ],
)
def test_validation_and_suggestion_errors(
    basic_pipeline: Path, capsys: pytest.CaptureFixture[str], arg: str, expected: str
) -> None:
    code, _, err = _cli(capsys, "plan", str(basic_pipeline), "--set", arg)
    assert code == 1 and expected in err


@pytest.mark.parametrize(
    ("field", "value", "expect_hint"),
    [
        ("name", "123", True),
        ("name", "[1, 2]", True),
        ("union", "123", True),
        ("choice", "123", True),
        ("choice", "999", False),
    ],
)
def test_string_quoting_hint_for_str_union_and_literal(
    basic_pipeline: Path,
    capsys: pytest.CaptureFixture[str],
    field: str,
    value: str,
    expect_hint: bool,
) -> None:
    p = str(basic_pipeline)
    code, _, err = _cli(capsys, "plan", p, "--set", f"train.inputs.{field}={value}")
    assert code == 1
    assert (f"--set 'train.inputs.{field}=\"{value}\"'" in err) is expect_hint
    if expect_hint:
        code, out, _ = _cli(capsys, "plan", p, "--set", f'train.inputs.{field}="{value}"')
        assert code == 0 and json.loads(out)["set"][f"train.inputs.{field}"]["new"] == value

    code, _, err = _cli(capsys, "plan", p, "--set", "finish.inputs.sumary=1")
    assert code == 1 and "Did you mean summary?" not in err


@pytest.mark.parametrize(
    ("cmd", "args", "expected"),
    [
        ("plan", ["--set", "train.inputs.lr"], "Use --set STEP.inputs.NAME=VALUE"),
        ("plan", ["--set", "train.inputs.=1"], "Use --set STEP.inputs.NAME=VALUE"),
        ("plan", ["--set", ".inputs.lr=1"], "Use --set STEP.inputs.NAME=VALUE"),
        ("plan", ["--set", "train.each.file=[1]"], "--set cannot change each"),
        ("plan", ["--set", "train.cache=never"], "--set cannot change cache"),
        ("plan", ["--set", "train.compute.gpus=1"], "--set cannot change compute"),
        ("plan", ["--set", "adapters.hub.config.x=1"], "--set cannot change adapters"),
        ("plan", ["--set", "datasets.train=other.csv"], "--set cannot change datasets"),
        (
            "plan",
            ["--set", "train.inputs.lr=0.1", "--set", "train.inputs.lr=0.2"],
            "only once with --set",
        ),
        ("retry", ["r1", "train", "--set", "train.inputs.lr=0.1"], "unrecognized arguments"),
    ],
)
def test_usage_errors(
    cmd: str, args: list[str], expected: str, capsys: pytest.CaptureFixture[str]
) -> None:
    words = [cmd, *args] if cmd == "retry" else [cmd, "missing.yaml", *args]
    with pytest.raises(SystemExit) as stopped:
        main(words)
    assert stopped.value.code == 2 and expected in capsys.readouterr().err


def test_anchors_step_name_with_inputs_and_plain_vs_training_adapter(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "ops.py").write_text(
        "from mivern_forge.adapters.base import Adapter\n"
        "def echo(x: int) -> int:\n    return x\n"
        "class Plain(Adapter):\n"
        "    def configuration(self) -> dict[str, object]:\n        return {}\n"
        "    def train(self, request: str) -> str:\n        return request\n",
        encoding="utf-8",
    )
    # Whole-step alias, shared-inputs alias, step name containing '.inputs.', and plain adapter.
    path = tmp_path / "anchored.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: anchors\n"
        "adapters:\n  plain: {python: ./ops.py:Plain}\nsteps:\n"
        "  a: &whole\n    operation: {python: ./ops.py:echo}\n    inputs: &inp {x: 1}\n"
        "  b: *whole\n"
        "  c:\n    operation: {python: ./ops.py:echo}\n    inputs: *inp\n"
        "  foo.inputs.bar:\n    operation: {python: ./ops.py:echo}\n    inputs: {x: 1}\n"
        "  custom:\n    operation: plain.train\n    inputs: {request: old}\n",
        encoding="utf-8",
    )
    ws = tmp_path / "runs"
    flags = (
        "--set",
        "a.inputs.x=2",
        "--set",
        "b.inputs.x=3",
        "--set",
        "foo.inputs.bar.inputs.x=4",
        "--set",
        "custom.inputs.request=new",
    )
    code, out, _ = _cli(capsys, "plan", str(path), *flags)
    assert code == 0
    assert json.loads(out)["set"]["a.inputs.x"] == {"old": 1, "new": 2}
    assert json.loads(out)["set"]["b.inputs.x"] == {"old": 1, "new": 3}

    assert _cli(capsys, "run", str(path), "--workspace", str(ws), "--run-id", "r1", *flags)[0] == 0
    assert _read_json(ws, "r1", "a") == 2
    assert _read_json(ws, "r1", "b") == 3
    assert _read_json(ws, "r1", "c") == 1
    assert _read_json(ws, "r1", "foo.inputs.bar") == 4
    assert _read_json(ws, "r1", "custom") == "new"


def test_refuses_references_datasets_and_training_adapter_request(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "ops.py").write_text(
        "def make() -> int:\n    return 1\n"
        "def take(one: int, many: list[int], ds: object, meta: object, art: object, text: str) -> str:\n"
        "    return text\n",
        encoding="utf-8",
    )
    art = {
        "artifact_id": "a" * 64,
        "manifest_sha256": "a" * 64,
        "kind": "value",
        "contract": "mivern.forge.json/v1",
        "path": "attempts/x/result",
    }
    path = tmp_path / "refs.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: refs\n"
        "adapters:\n  trainer: {type: sentence_transformers}\n"
        "steps:\n  a: {operation: {python: ./ops.py:make}}\n"
        "  b:\n    operation: {python: ./ops.py:take}\n"
        f"    inputs: {{one: step://a/result, many: [step://a/result], "
        f"ds: {{from: step://a/result, fields: {{query: q}}}}, "
        f"meta: {{metadata_of: step://a/result}}, art: {{artifact: {json.dumps(art)}}}, text: hi}}\n"
        "  fit:\n    operation: trainer.train\n"
        "    inputs: {request: {dataset: step://a/result, recipe: {max_steps: 2}}}\n",
        encoding="utf-8",
    )
    for arg, reason in (
        ("b.inputs.one=2", "step reference"),
        ("b.inputs.many=[2]", "list of step references"),
        ("b.inputs.ds=2", "dataset binding"),
        ("b.inputs.meta=2", "dataset metadata reference"),
        ("b.inputs.art=2", "artifact reference"),
        ('fit.inputs.request={"max_steps": 5}', "training request"),
        ("b.inputs.text=step://a/result", "step reference"),
        ("b.inputs.text=step:other", "step reference"),
        ('b.inputs.text=["step://a/result"]', "list of step references"),
        (f"b.inputs.text={json.dumps({'artifact': art})}", "artifact reference"),
        (f"b.inputs.text={json.dumps({'metadata_of': 'step://a/result'})}", "dataset metadata"),
        (
            f"b.inputs.text={json.dumps({'from': 'step://a/result', 'fields': {'a': 'b'}})}",
            "dataset binding",
        ),
    ):
        code, _, err = _cli(capsys, "plan", str(path), "--set", arg)
        assert code == 1 and reason in err


def test_literal_dataset_path_and_file_warning(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pandas")
    (tmp_path / "a.csv").write_text("x\n1\n2\n", encoding="utf-8")
    (tmp_path / "b.csv").write_text("x\n10\n20\n", encoding="utf-8")
    (tmp_path / "note.txt").write_text("hello\n", encoding="utf-8")
    (tmp_path / "other.txt").write_text("world\n", encoding="utf-8")
    (tmp_path / "reader.py").write_text(
        "from pathlib import Path\nimport pandas as pd\n"
        "def total(frame: pd.DataFrame, note: str) -> dict[str, object]:\n"
        '    return {"sum": int(frame["x"].sum()), "note": Path(note).name}\n',
        encoding="utf-8",
    )
    path = tmp_path / "data.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: dataset-path\n"
        "adapters:\n  tables: {type: pandas}\nsteps:\n"
        "  rows: {operation: tables.read_csv, inputs: {path: a.csv}}\n"
        "  check:\n    operation: {python: ./reader.py:total}\n"
        "    inputs: {frame: step://rows/result, note: note.txt}\n    cache: reuse\n",
        encoding="utf-8",
    )
    flags = ("--set", "rows.inputs.path=b.csv", "--set", "check.inputs.note=other.txt")
    monkeypatch.chdir(tmp_path)
    code, out, err = _cli(capsys, "plan", str(path), *flags)
    assert code == 0 and "Input note names the file 'other.txt'" in err
    assert any("other.txt" in w for w in json.loads(out)["warnings"]["check"])

    elsewhere = tmp_path / "cwd"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    ws = tmp_path / "runs"
    assert _cli(capsys, "run", str(path), "--workspace", str(ws), "--run-id", "r1", *flags)[0] == 0
    assert _read_json(ws, "r1", "check") == {"sum": 30, "note": "other.txt"}


def test_adapter_input_of_a_wrong_type_names_the_step_and_the_quoted_value(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "2024").mkdir()
    (tmp_path / "2024" / "a.txt").write_text("one")
    pipeline = tmp_path / "files.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: files\n"
        "adapters: {files: {type: files}}\n"
        "steps: {raw: {operation: files.read_folder, inputs: {path: data}}}\n"
    )
    code, _, err = _cli(capsys, "plan", str(pipeline), "--set", "raw.inputs.path=2024")
    assert code == 1 and "Step raw cannot use input path. ValidationError: " in err
    assert "--set 'raw.inputs.path=\"2024\"'" in err
    assert _cli(capsys, "plan", str(pipeline), "--set", 'raw.inputs.path="2024"')[0] == 0


def test_resume_retry_approval_carry_and_01x_workspace(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    marker, code_file = tmp_path / "ready.txt", tmp_path / "job.py"
    code_file.write_text(
        "from pathlib import Path\n"
        "def prepare(lr: float, note: str) -> dict[str, object]:\n"
        '    return {"lr": lr, "note": note}\n'
        "def train(config: dict[str, object], scale: int) -> dict[str, object]:\n"
        f"    if not Path({str(marker)!r}).is_file():\n"
        '        raise ValueError("waiting")\n'
        '    return {**config, "scale": scale}\n',
        encoding="utf-8",
    )
    path = tmp_path / "job.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: recover-set\nsteps:\n"
        "  prepare:\n    operation: {python: ./job.py:prepare}\n"
        "    inputs: {lr: 0.1, note: base}\n    cache: reuse\n    replay_safe: true\n"
        "  train:\n    operation: {python: ./job.py:train}\n"
        "    inputs: {config: step://prepare/result, scale: 1}\n"
        "    replay_safe: false\n    compute: {}\n",
        encoding="utf-8",
    )
    ws, p = tmp_path / "runs", str(path)
    run_base = ("run", p, "--workspace", str(ws), "--run-id", "e1")
    multiline = "line one\nline\ttwo"
    initial = (
        "--set",
        "prepare.inputs.lr=0.01",
        "--set",
        f"prepare.inputs.note={multiline}",
        "--set",
        "train.inputs.scale=4",
    )

    # Failed run prints forge retry WITHOUT --set, and saves control-char value as one-line JSON.
    code, _, err = _cli(capsys, *run_base, *initial)
    assert (
        code == 1
        and "forge retry e1 train" in err
        and "--set" not in err.split("forge retry", 1)[1]
    )
    saved_set = (Workspace(ws).run("e1").source or {}).get("set")
    assert (
        saved_set
        == "--set prepare.inputs.lr=0.01 --set 'prepare.inputs.note=\"line one\\nline\\ttwo\"' --set train.inputs.scale=4"
    )
    marker.write_text("ok\n", encoding="utf-8")

    # --resume without --set or with different --set prints the exact saved options.
    for extra in ((), ("--set", "prepare.inputs.lr=0.02")):
        code, _, err = _cli(capsys, *run_base, "--resume", *extra)
        assert code == 1 and saved_set in err

    # --resume with matching --set hits ApprovalNeeded and prints forge retry WITHOUT --set.
    code, _, err = _cli(capsys, *run_base, "--resume", *shlex.split(saved_set))
    assert code == 1 and "approve one more attempt with: forge retry e1 train" in err
    assert "--set" not in err.split("approve one more attempt with:", 1)[1]

    # forge retry takes no --set and applies saved options, also across the [y/N] reload.
    attempt_id = Workspace(ws).run("e1").steps["train"].attempts[-1].attempt_id
    shutil.rmtree(ws / "artifacts" / "attempts" / attempt_id)
    with sqlite3.connect(ws / "control.sqlite") as db:
        db.execute(
            "UPDATE attempts SET status='unknown', ended_at=NULL WHERE attempt_id=?",
            (attempt_id,),
        )
    monkeypatch.setattr("sys.stdin", _TtyAnswer("y\n"))
    monkeypatch.setattr("sys.stderr.isatty", lambda: True)
    monkeypatch.delenv("CI", raising=False)
    code, _, err = _cli(capsys, "retry", "e1", "train", "--workspace", str(ws))
    assert code == 0 and "Run the step again? [y/N]" in err
    assert _read_json(ws, "e1", "train") == {"lr": 0.01, "note": multiline, "scale": 4}

    # Carrying a step from a run started with --set includes --set in the confirmation command.
    code, _, err = _cli(
        capsys,
        "run",
        p,
        "--workspace",
        str(ws),
        "--run-id",
        "e2",
        "--carry",
        "prepare=e1",
        *initial,
    )
    assert code == 1
    confirm_line = next(line for line in err.splitlines() if line.startswith("forge run "))
    assert "--set 'prepare.inputs.note=\"line one\\nline\\ttwo\"'" in confirm_line
    confirm_args = [a if a != "TEXT" else "kept" for a in shlex.split(confirm_line)[1:]]
    assert _cli(capsys, *confirm_args)[0] == 0
    assert _read_json(ws, "e2", "train") == {"lr": 0.01, "note": multiline, "scale": 4}

    # A run saved without source_json['set'] (as in 0.1.1) refuses --resume with --set clearly.
    assert _cli(capsys, "run", p, "--workspace", str(ws), "--run-id", "v011")[0] == 0
    with sqlite3.connect(ws / "control.sqlite") as db:
        assert "set" not in json.loads(
            db.execute("SELECT source_json FROM run_details WHERE run_id='v011'").fetchone()[0]
        )
    code, _, err = _cli(
        capsys,
        "run",
        p,
        "--workspace",
        str(ws),
        "--run-id",
        "v011",
        "--resume",
        "--set",
        "train.inputs.scale=2",
    )
    assert code == 1 and "started without --set" in err
    code_file.write_text(code_file.read_text(encoding="utf-8") + "\nX = 1\n", encoding="utf-8")
    code, _, err = _cli(capsys, "run", p, "--workspace", str(ws), "--run-id", "v011", "--resume")
    assert code == 1 and "different semantic plan" in err


def test_ctrl_c_resume_command_and_each_with_local_compute(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    flag = tmp_path / "go.txt"
    (tmp_path / "work.py").write_text(
        "import signal\nfrom pathlib import Path\n"
        "def scale(item: int, factor: int, note: str) -> dict[str, object]:\n"
        f"    if not Path({str(flag)!r}).is_file():\n"
        "        signal.raise_signal(signal.SIGINT)\n"
        '    return {"v": item * factor, "note": note}\n',
        encoding="utf-8",
    )
    path = tmp_path / "compute.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: compute-set\nsteps:\n"
        "  scale:\n    operation: {python: ./work.py:scale}\n    each: {item: [1, 2]}\n"
        "    inputs: {factor: 2, note: init}\n    replay_safe: true\n",
        encoding="utf-8",
    )
    # Name under each fails with clear message.
    code, _, err = _cli(capsys, "plan", str(path), "--set", "scale.inputs.item=3")
    assert code == 1 and "--set cannot change each" in err

    ws = tmp_path / "runs"
    note = "top\nbottom\tend"
    code, _, err = _cli(
        capsys,
        "run",
        str(path),
        "--workspace",
        str(ws),
        "--run-id",
        "c1",
        "--set",
        "scale.inputs.factor=5",
        "--set",
        f"scale.inputs.note={note}",
    )
    assert code == 130
    resume_line = next(line for line in err.splitlines() if line.startswith("forge run "))
    assert "--set 'scale.inputs.note=\"top\\nbottom\\tend\"'" in resume_line
    flag.write_text("ok\n", encoding="utf-8")
    assert _cli(capsys, *shlex.split(resume_line)[1:])[0] == 0
    assert _read_json(ws, "c1", "scale") == [{"v": 5, "note": note}, {"v": 10, "note": note}]
