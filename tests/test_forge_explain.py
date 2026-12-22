from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Literal

import pytest
import yaml
from pydantic import JsonValue, TypeAdapter

from mivern_forge import Workspace
from mivern_forge.cli import main
from mivern_forge.explanation import StepExplanation, compare_step
from mivern_forge.pipeline import identity_code
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.state import StateStore
from mivern_forge.preview import StepPreview

_PREVIEWS = TypeAdapter(dict[str, StepPreview])
_FIXTURE_PACKAGE = "forge-preview-fixture"


class PipelineFiles:
    def __init__(self, directory: Path) -> None:
        self.workspace = directory / "runs"
        self.path = directory / "pipeline.yaml"
        self.source = directory / "source.py"
        self.dependency = directory / "numbers.txt"
        self.consumer = directory / "consumer.py"
        self.dependency.write_text("1\n")
        self.write_source(1)
        self.consumer.write_text(
            "def collect(value: int) -> int:\n"
            "    return value * 2\n\n"
            "def ordered() -> int:\n"
            "    return 5\n"
        )

    def write_source(self, increment: int) -> None:
        self.source.write_text(
            f"def generate(value: int) -> int:\n    return value + {increment}\n"
        )

    def declare(
        self,
        *,
        value: JsonValue = 1,
        cache: Literal["never", "reuse"] = "reuse",
        packages: tuple[str, ...] = (),
        concurrency: int = 1,
        graph: bool = True,
        name: str = "preview",
        replay_safe: bool = False,
    ) -> None:
        steps: dict[str, object] = {
            "source": {
                "operation": {"python": "./source.py:generate"},
                "inputs": {"value": value},
                "code_dependencies": ["numbers.txt"],
                "packages": list(packages),
                "cache": "reuse" if graph else cache,
            }
        }
        if graph:
            steps["collect"] = {
                "operation": {"python": "./consumer.py:collect"},
                "inputs": {"value": "step://source/result"},
                "cache": cache,
                "replay_safe": replay_safe,
            }
            steps["ordered"] = {
                "operation": {"python": "./consumer.py:ordered"},
                "needs": ["source"],
                "cache": "reuse",
            }
        self.path.write_text(
            yaml.safe_dump(
                {
                    "apiVersion": "mivern.forge/v1",
                    "kind": "Pipeline",
                    "name": name,
                    "executor": {"type": "local", "concurrency": concurrency},
                    "steps": steps,
                }
            )
        )

    def execute(self, *args: str) -> int:
        return main([*args, "--workspace", str(self.workspace)])

    def stop_offering(self, task_key: str) -> None:
        with StateStore(self.workspace).connection(write=True) as db:
            db.execute("UPDATE results SET reusable=0 WHERE task_key=?", (task_key,))

    def run(self, run_id: str, output: pytest.CaptureFixture[str]) -> None:
        assert self.execute("run", str(self.path), "--run-id", run_id) == 0
        assert json.loads(output.readouterr().out)["status"] == "succeeded"

    def preview(self, output: pytest.CaptureFixture[str]) -> dict[str, StepPreview]:
        assert self.execute("plan", str(self.path)) == 0
        return _PREVIEWS.validate_python(json.loads(output.readouterr().out)["reuse_preview"])

    def explain(
        self, run: str, step: str, output: pytest.CaptureFixture[str], *options: str
    ) -> StepExplanation:
        assert self.execute("explain", run, step, "--json", *options) == 0
        return StepExplanation.model_validate_json(output.readouterr().out)

    def check_run(
        self, run_id: str, preview: dict[str, StepPreview], output: pytest.CaptureFixture[str]
    ) -> None:
        self.run(run_id, output)
        workspace = Workspace(self.workspace)
        run = workspace.run(run_id)
        for name, prediction in preview.items():
            if prediction.status == "depends":
                continue
            events = {event.event for event in workspace.logs(run_id, step=name)}
            expected_event = "reused" if prediction.status == "reuses" else "started"
            assert expected_event in events
            if prediction.task_key is not None:
                assert prediction.task_key == run.steps[name].task_key


@pytest.fixture
def files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> PipelineFiles:
    # Each command stands for a new process, which starts after the last edit.
    monkeypatch.setattr(identity_code, "process_started_ns", time.time_ns)
    return PipelineFiles(tmp_path)


@pytest.mark.parametrize(
    ("change", "part"),
    [
        ("source", "code_sha256"),
        ("code_dependency", "code_sha256"),
        ("parameter", "params"),
        ("missing_details", "code_sha256"),
    ],
)
def test_changed_upstream_key_in_parallel_run(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str], change: str, part: str
) -> None:
    files.declare(concurrency=3)
    files.run("first", capsys)
    if change in {"source", "missing_details"}:
        files.write_source(7)
    if change == "code_dependency":
        files.dependency.write_text("7\n")
    if change == "parameter":
        files.declare(value=7, concurrency=3)
    if change == "missing_details":
        with StateStore(files.workspace).connection(write=True) as db:
            db.execute("DELETE FROM run_details WHERE run_id='first'")

    control = files.workspace / "control.sqlite"
    saved = control.read_bytes()
    preview = files.preview(capsys)
    assert control.read_bytes() == saved
    assert preview["source"].reason == "no_saved_result"
    assert preview["collect"].reason == "upstream_runs"
    assert preview["collect"].upstream == ("source",)
    assert preview["collect"].task_key is None
    assert preview["ordered"].status == "reuses"
    files.check_run("second", preview, capsys)

    options = ("--against", "first") if change == "missing_details" else ()
    source = files.explain("second", "source", capsys, *options)
    assert source.against == "first"
    assert source.task_key != source.previous_task_key
    assert part in source.changed_parts
    if change in {"source", "code_dependency"}:
        assert source.source_files is not None
        (file,) = source.source_files
        assert Path(file.name) == (files.source if change == "source" else files.dependency)
        assert file.before != file.after
        assert files.execute("explain", "second", "source") == 0
        shown = capsys.readouterr().out
        assert f"\nChanged since run first:\n  code_sha256\n    {file.name}  " in shown
        assert "\n  inputs\n" not in shown
    if change == "missing_details":
        assert source.source_files is None
        assert files.execute("explain", "second", "source", *options) == 0
        assert "The source files were not recorded for both runs." in capsys.readouterr().out
    assert "upstream" in files.explain("second", "collect", capsys, *options).changed_parts
    ordered = files.explain("second", "ordered", capsys, *options)
    assert ordered.changed_parts == ()
    assert ordered.decision == "reused"


def test_changed_registered_operation(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str]
) -> None:
    files.source.write_text(
        "from mivern_forge.pipeline.artifacts import ContractRegistry, Record\n"
        "from mivern_forge.pipeline.operations import BoundParameters, Operation, OperationRegistry\n"
        "from mivern_forge.pipeline.values import PORTS, dump_value, register_value_contracts\n\n"
        "class Params(Record):\n"
        "    pass\n\n"
        "def execute(context, parameters):\n"
        "    draft = dump_value(1, 'json', context.workdir / 'result', context.workdir)\n"
        "    return {'result': draft}\n\n"
        "def make_registry():\n"
        "    registry = OperationRegistry(ContractRegistry())\n"
        "    register_value_contracts(registry.contracts)\n"
        "    for name in ('example.first@1', 'example.second@1'):\n"
        "        operation = Operation(name, Params, lambda raw, _: BoundParameters(raw, {}),\n"
        "            execute, {}, {'result': PORTS['json']}, '1' * 64, '2' * 64)\n"
        "        registry.register(operation)\n"
        "    return registry\n"
    )
    for run, operation in (("first", "example.first@1"), ("second", "example.second@1")):
        files.path.write_text(
            "apiVersion: mivern.forge/v1\n"
            "kind: Pipeline\n"
            "name: operation-change\n"
            "registry: './source.py:make_registry'\n"
            "steps:\n"
            "  source:\n"
            f"    operation: '{operation}'\n"
            "    cache: reuse\n"
        )
        preview = files.preview(capsys)
        assert preview["source"].reason == "no_saved_result"
        files.check_run(run, preview, capsys)
    record = files.explain("second", "source", capsys)
    assert record.changed_parts == ("operation",)


@pytest.mark.parametrize("package", [_FIXTURE_PACKAGE, "mivern-forge"])
def test_changed_package_version(
    files: PipelineFiles,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    package: str,
) -> None:
    folder = files.path.parent / f"{package.replace('-', '_')}-700.dist-info"
    folder.mkdir()
    metadata = folder / "METADATA"
    metadata.write_text(f"Metadata-Version: 2.1\nName: {package}\nVersion: 700\n")
    monkeypatch.syspath_prepend(str(folder.parent))
    packages = () if package == "mivern-forge" else (package,)
    files.declare(packages=packages, graph=False)
    files.run("first", capsys)
    metadata.write_text(f"Metadata-Version: 2.1\nName: {package}\nVersion: 701\n")

    preview = files.preview(capsys)
    assert preview["source"].reason == "no_saved_result"
    files.check_run("second", preview, capsys)
    record = files.explain("second", "source", capsys)
    assert record.changed_parts == ("environment_sha256",)
    assert record.packages is not None
    (version,) = record.packages
    assert version.name == package
    assert isinstance(version.before, list) and "700" in version.before
    assert isinstance(version.after, list) and "701" in version.after
    assert record.python is None
    assert files.execute("explain", "second", "source") == 0
    shown = capsys.readouterr().out
    assert f"\n  environment_sha256\n    {package}  " in shown and '"701"' in shown

    current, previous = (Workspace(files.workspace).run(name) for name in ("second", "first"))
    assert current.details is not None and previous.details is not None
    current.details["python_version"] = "3.12.0"
    changed = compare_step(current, "source", previous).python
    assert changed is not None and changed.after == "3.12.0"
    previous.details["python_version"] = None
    assert compare_step(current, "source", previous).python is None


def test_changed_external_input(files: PipelineFiles, capsys: pytest.CaptureFixture[str]) -> None:
    references: list[ArtifactRef] = []
    for value in (13, 25):
        files.declare(value=value, graph=False, name="external-inputs")
        run_id = f"input-{value}"
        files.run(run_id, capsys)
        result = Workspace(files.workspace).run(run_id).steps["source"].result
        assert result is not None
        references.append(result.outputs["result"])

    files.declare(value={"artifact": references[0].model_dump(mode="json")}, graph=False)
    files.run("first", capsys)
    files.declare(value={"artifact": references[1].model_dump(mode="json")}, graph=False)
    preview = files.preview(capsys)
    assert preview["source"].reason == "no_saved_result"
    files.check_run("second", preview, capsys)
    assert files.explain("second", "source", capsys).changed_parts == ("inputs",)


@pytest.mark.parametrize(
    ("case", "reason", "message"),
    [
        ("never", "cache_never", 'cache="never"'),
        ("policy_change", "cache_never", 'cache="never"'),
        ("corrupt", "invalid_result", "failed verification"),
        ("evicted", "no_saved_result", "No reusable saved result"),
    ],
)
def test_run_decision(
    files: PipelineFiles,
    capsys: pytest.CaptureFixture[str],
    case: str,
    reason: str,
    message: str,
) -> None:
    files.declare(cache="never" if case == "never" else "reuse")
    files.run("first", capsys)
    workspace = Workspace(files.workspace)
    first = workspace.run("first").steps["collect"]
    assert first.result is not None and first.task_key is not None
    if case == "corrupt":
        ref = first.result.outputs["result"]
        (files.workspace / "artifacts" / ref.path / "payload" / "value.json").write_text("0")
    if case == "evicted":
        files.stop_offering(first.task_key)
    if case == "policy_change":
        files.declare(cache="never")

    preview = files.preview(capsys)
    assert preview["collect"].reason == reason
    assert preview["collect"].task_key == first.task_key
    if case == "corrupt":
        assert workspace.reusable(first.task_key) is not None
    files.check_run("second", preview, capsys)
    explained = files.explain("second", "collect", capsys)
    assert explained.task_key == explained.previous_task_key
    assert explained.changed_parts == (("cache",) if case == "policy_change" else ())
    assert explained.decision == "ran"
    assert message in explained.reason


@pytest.mark.parametrize("same_output", [True, False])
def test_step_after_a_rerun_depends_on_its_output(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str], same_output: bool
) -> None:
    files.declare()
    files.run("first", capsys)
    source = Workspace(files.workspace).run("first").steps["source"]
    assert source.task_key is not None
    if same_output:
        files.stop_offering(source.task_key)
    else:
        files.write_source(7)
    preview = files.preview(capsys)
    assert preview["source"].status == "runs"
    assert preview["collect"] == StepPreview(
        status="depends", reason="upstream_runs", upstream=("source",)
    )
    files.check_run("second", preview, capsys)
    decision = files.explain("second", "collect", capsys).decision
    assert decision == ("reused" if same_output else "ran")


@pytest.mark.parametrize("cache", ["never", "reuse"])
def test_step_kept_by_its_own_run_still_ran(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str], cache: Literal["never", "reuse"]
) -> None:
    files.declare(cache=cache)
    files.run("first", capsys)
    before = files.explain("first", "collect", capsys)
    files.run("first", capsys)
    kept = Workspace(files.workspace).logs("first", step="collect")[-1]
    assert (kept.event, kept.detail) == ("reused", "verified owned attempt")
    assert files.explain("first", "collect", capsys) == before
    assert before.decision == "ran"


def test_step_with_a_damaged_result_is_not_reused(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str]
) -> None:
    files.declare(replay_safe=True)
    files.run("first", capsys)
    files.run("second", capsys)
    collect = Workspace(files.workspace).run("second").steps["collect"]
    assert collect.result is not None
    ref = collect.result.outputs["result"]
    (files.workspace / "artifacts" / ref.path / "payload" / "value.json").write_text("0")
    files.run("second", capsys)
    explained = files.explain("second", "collect", capsys)
    assert explained.decision == "ran"
    assert "failed verification" in explained.reason


def test_uncached_step_runs_whatever_its_upstream_does(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str]
) -> None:
    files.declare(cache="never")
    preview = files.preview(capsys)
    assert preview["collect"] == StepPreview(
        status="runs", reason="cache_never", upstream=("source",)
    )
    files.check_run("first", preview, capsys)


def test_comparison_selection_and_errors(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str]
) -> None:
    files.declare()
    files.run("first", capsys)
    files.declare(graph=False)
    files.run("missing-step", capsys)
    files.declare(name="different-pipeline")
    files.run("other-pipeline", capsys)
    files.declare(value=4)
    files.run("second", capsys)
    files.run("later", capsys)

    assert files.explain("second", "collect", capsys).against == "first"
    assert files.explain("first", "collect", capsys).against is None
    assert files.execute("explain", "second", "collect", "--against", "later") == 0
    assert "The result key is the same as in run later." in capsys.readouterr().out
    for run, step, options, message in (
        ("absent", "collect", [], "Unknown pipeline run: absent"),
        ("second", "absent", [], "Unknown pipeline step: absent in run second"),
        ("second", "collect", ["--against", "absent"], "Unknown pipeline run: absent"),
        ("second", "collect", ["--against", "missing-step"], "Unknown pipeline step: collect"),
    ):
        assert files.execute("explain", run, step, *options) == 1
        output = capsys.readouterr()
        assert output.out == ""
        assert output.err.startswith(f"forge: {message}")

    workspace = Workspace(files.workspace)
    current, previous = workspace.run("second"), workspace.run("first")
    record = compare_step(current, "source", previous)
    assert "without recording why" in record.reason

    # Older readers compare unfamiliar saved key parts without registering field names.
    steps = current.plan["steps"]
    assert isinstance(steps, dict) and isinstance(steps["source"], dict)
    steps["source"]["compute"] = {"world_size": 2}
    assert "compute" in compare_step(current, "source", previous).changed_parts


def test_plan_without_saved_state_adds_only_the_preview(
    files: PipelineFiles, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    files.declare()
    monkeypatch.chdir(files.path.parent)
    assert main(["plan", str(files.path)]) == 0
    plain = json.loads(capsys.readouterr().out)
    assert files.execute("plan", str(files.path)) == 0
    planned = json.loads(capsys.readouterr().out)
    preview = _PREVIEWS.validate_python(planned.pop("reuse_preview"))
    assert planned == plain
    assert not files.workspace.exists()
    assert not Path(".forge").exists()
    assert {name: step.status for name, step in preview.items()} == {
        "source": "runs",
        "collect": "depends",
        "ordered": "runs",
    }
    files.workspace.mkdir()
    assert files.preview(capsys) == preview
    assert list(files.workspace.iterdir()) == []
    files.check_run("first", preview, capsys)
