from __future__ import annotations

import json
import os
import select
import shlex
import signal
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
import yaml

from mivern_forge.cli import main
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.state import StateStore


def _write_pipeline(tmp_path: Path, **updates: object) -> Path:
    spec: dict[str, object] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "yaml-example",
        "steps": {
            "source": {
                "operation": {"python": "./operations.py:source"},
                "inputs": {"value": 3},
            }
        },
    }
    spec.update(updates)
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(spec, sort_keys=False), encoding="utf-8")
    return path


def _write_operations(tmp_path: Path) -> None:
    (tmp_path / "helper.py").write_text("OFFSET = 4\n", encoding="utf-8")
    (tmp_path / "operations.py").write_text(
        textwrap.dedent(
            """\
            from helper import OFFSET

            def source(value: int) -> int:
                print("source operation log")
                return value + OFFSET

            def collect(value: int, destination: str) -> dict[str, int]:
                import json
                from pathlib import Path
                Path(destination).write_text(json.dumps({"value": value}))
                return {"value": value}

            not_callable = 3
            """
        ),
        encoding="utf-8",
    )


def test_local_python_references_forward_edges_and_ordering(tmp_path: Path) -> None:
    _write_operations(tmp_path)
    destination = tmp_path / "observed.json"
    path = _write_pipeline(
        tmp_path,
        steps={
            "collect": {
                "operation": {"python": "./operations.py:collect"},
                "inputs": {"value": "step://source/result", "destination": str(destination)},
                "needs": ["source"],
            },
            "source": {
                "operation": {"python": "./operations.py:source"},
                "inputs": {"value": 3},
                "code_dependencies": ["./helper.py"],
            },
        },
        executor={"type": "local", "concurrency": 2},
    )
    original_path = sys.path.copy()
    pipeline = load_pipeline(path)
    assert sys.path == original_path
    assert not destination.exists()
    plan = pipeline.plan(workspace=tmp_path / "workspace")
    assert [step.name for step in plan.steps] == ["source", "collect"]
    result = pipeline.run(workspace=tmp_path / "workspace")
    assert result["collect"].value == {"value": 7}
    assert json.loads(destination.read_text()) == {"value": 7}


def test_explicit_installed_module_reference(tmp_path: Path) -> None:
    path = _write_pipeline(
        tmp_path,
        steps={
            "count": {
                "operation": {"python": "mivern_forge.pipeline.artifacts:digest"},
                "inputs": {"value": [1, 2]},
                "packages": ["pydantic"],
            }
        },
    )
    pipeline = load_pipeline(path)
    assert len(pipeline.plan(workspace=tmp_path / "workspace").steps) == 1
    pipeline.run(workspace=tmp_path / "workspace")


def test_declared_helper_edits_refresh_code_and_restore_import_state(tmp_path: Path) -> None:
    _write_operations(tmp_path)
    path = _write_pipeline(
        tmp_path,
        steps={
            "source": {
                "operation": {"python": "./operations.py:source"},
                "inputs": {"value": 3},
                "code_dependencies": ["helper.py"],
            }
        },
    )
    previous_helper = sys.modules.get("helper")
    previous_path = sys.path.copy()
    previous_finders = sys.meta_path.copy()
    first = load_pipeline(path)
    first_plan = first.plan(workspace=tmp_path / "first")
    assert first.run(workspace=tmp_path / "first")["source"].value == 7
    helper = tmp_path / "helper.py"
    original_metadata = helper.stat()
    helper.write_text("OFFSET = 9\n", encoding="utf-8")
    # Match bytecode-cache timestamps as well as file size: source pins must win.
    os.utime(helper, ns=(original_metadata.st_atime_ns, original_metadata.st_mtime_ns))
    second = load_pipeline(path)
    assert second.plan(workspace=tmp_path / "second").key != first_plan.key
    assert second.run(workspace=tmp_path / "second")["source"].value == 12
    assert sys.modules.get("helper") is previous_helper
    assert sys.path == previous_path
    assert sys.meta_path == previous_finders


@pytest.mark.parametrize("edited", ["helper", "step"])
def test_edit_after_loading_and_before_first_plan(tmp_path: Path, edited: str) -> None:
    _write_operations(tmp_path)
    path = _write_pipeline(
        tmp_path,
        steps={
            "source": {
                "operation": {"python": "./operations.py:source"},
                "inputs": {"value": 3},
                "code_dependencies": ["helper.py"],
                "cache": "reuse",
            }
        },
    )
    pipeline = load_pipeline(path)
    workspace = tmp_path / "workspace"
    if edited == "step":
        operations = tmp_path / "operations.py"
        source = operations.read_text(encoding="utf-8")
        assert "+ OFFSET" in source
        operations.write_text(source.replace("+ OFFSET", "- OFFSET"), encoding="utf-8")
        with pytest.raises(ValueError, match="changed source; reload it"):
            pipeline.plan(workspace=workspace)
        assert not workspace.exists()
        return

    # The constant in memory is the old one, so the result must not go to another run.
    (tmp_path / "helper.py").write_text("OFFSET = 9\n", encoding="utf-8")
    (step,) = pipeline.plan(workspace=workspace).steps
    assert not step.reusable
    assert (
        "helper.py changed after Python started. Restart Python to enable reuse." in step.problems
    )
    assert pipeline.run(workspace=workspace)["source"].value == 7


def test_custom_dataset_adapter_constructs_without_running_method(tmp_path: Path) -> None:
    marker = tmp_path / "called"
    (tmp_path / "custom.py").write_text(
        textwrap.dedent(
            f"""\
            from pathlib import Path
            from mivern_forge.adapters.base import DatasetAdapter

            class CustomAdapter(DatasetAdapter):
                def __init__(self, offset: int = 0) -> None:
                    self.offset = offset

                @property
                def dataset_type(self) -> type[object]:
                    return list

                def configuration(self) -> dict[str, int]:
                    return {{"offset": self.offset}}

                def rows(self, value: int) -> list[int]:
                    Path({str(marker)!r}).write_text("called")
                    return [value + self.offset]
            """
        ),
        encoding="utf-8",
    )
    path = _write_pipeline(
        tmp_path,
        adapters={"custom": {"python": "./custom.py:CustomAdapter", "config": {"offset": 2}}},
        steps={"source": {"operation": "custom.rows", "inputs": {"value": 3}}},
    )
    pipeline = load_pipeline(path)
    assert not marker.exists()
    assert pipeline.run(workspace=tmp_path / "workspace")["source"].value == [5]
    assert marker.read_text() == "called"


def test_yaml_builtin_pandas_resolves_source_beside_yaml(tmp_path: Path) -> None:
    pd = pytest.importorskip("pandas")
    (tmp_path / "data.csv").write_text("value\n2\n3\n", encoding="utf-8")
    path = _write_pipeline(
        tmp_path,
        adapters={"data": {"type": "pandas", "config": {"max_source_bytes": 100}}},
        steps={"source": {"operation": "data.read_csv", "inputs": {"path": "data.csv"}}},
    )
    result = load_pipeline(path).run(workspace=tmp_path / "workspace")
    frame = result["source"].value
    assert isinstance(frame, pd.DataFrame)
    assert frame.to_dict(orient="list") == {"value": [2, 3]}


def test_explicit_registry_factory_preserves_registered_operation(tmp_path: Path) -> None:
    (tmp_path / "registry.py").write_text(
        textwrap.dedent(
            """\
            import json
            from mivern_forge.pipeline.artifacts import ArtifactDraft, ContractRegistry, Record
            from mivern_forge.pipeline.operations import BoundParameters, Operation, OperationRegistry, Port

            class Parameters(Record):
                value: int = 1

            def validate(root, manifest):
                if not isinstance(json.loads((root / "data.json").read_text())["value"], int):
                    raise ValueError("Expected integer")

            def bind(raw, base_dir):
                return BoundParameters(raw, raw.model_dump(mode="json"))

            def execute(context, parameters):
                output = context.workdir / "data"
                output.mkdir()
                (output / "data.json").write_text(json.dumps({"value": parameters.value}))
                return {"data": ArtifactDraft(
                    kind="dataset", contract="sample.data/v1",
                    files={"data.json": "application/json"},
                )}

            def make_registry():
                contracts = ContractRegistry()
                contracts.register("sample.data/v1", validate)
                registry = OperationRegistry(contracts)
                registry.register(Operation(
                    name="sample.source@1", parameters=Parameters, bind=bind, execute=execute,
                    inputs={}, outputs={"data": Port(kind="dataset", contract="sample.data/v1")},
                    code_sha256="1" * 64, environment_sha256="2" * 64,
                ))
                return registry
            """
        ),
        encoding="utf-8",
    )
    path = _write_pipeline(
        tmp_path,
        registry="./registry.py:make_registry",
        steps={"source": {"operation": "sample.source@1", "params": {"value": 9}}},
    )
    result = load_pipeline(path).run(workspace=tmp_path / "workspace")
    assert json.loads((result["source"].path / "data.json").read_text()) == {"value": 9}


@pytest.mark.parametrize(
    "updates,match",
    [
        ({"unexpected": True}, "Extra inputs"),
        ({"executor": {"type": "local", "concurrency": True}}, "integer"),
        ({"adapters": {"p": {"type": "pandas", "unknown": True}}}, "Extra inputs"),
        ({"adapters": {"p": {"python": ""}}}, "at least 1 character"),
        ({"steps": {"source": {"operation": "missing.method"}}}, "Unknown operation"),
        (
            {"steps": {"source": {"operation": {"python": "./operations.py:not_callable"}}}},
            "callable",
        ),
        (
            {"steps": {"source": {"operation": {"python": "./operations.py:_private"}}}},
            "public attributes",
        ),
        (
            {
                "steps": {
                    "source": {
                        "operation": {"python": "./operations.py:source"},
                        "inputs": {"value": "step://missing/result"},
                    }
                }
            },
            "Unknown input step",
        ),
        (
            {
                "steps": {
                    "source": {
                        "operation": {"python": "./operations.py:source"},
                        "inputs": {"value": "step://source"},
                    }
                }
            },
            "Invalid step artifact reference",
        ),
        (
            {
                "steps": {
                    "source": {
                        "operation": {"python": "./operations.py:source"},
                        "inputs": {"value": "step://source/absent"},
                    }
                }
            },
            "Unknown step output",
        ),
        (
            {
                "steps": {
                    "source": {
                        "operation": {"python": "./operations.py:source"},
                        "needs": ["absent"],
                    }
                }
            },
            "Unknown ordering dependencies",
        ),
        (
            {
                "steps": {
                    "source": {
                        "operation": {"python": "./operations.py:source"},
                        "params": {},
                    }
                }
            },
            "params is supported only",
        ),
        ({"apiVersion": "mivern.pipeline/v1"}, "mivern.forge/v1"),
    ],
)
def test_invalid_schema_and_references(
    tmp_path: Path, updates: dict[str, object], match: str
) -> None:
    _write_operations(tmp_path)
    with pytest.raises(ValueError, match=match):
        load_pipeline(_write_pipeline(tmp_path, **updates))


@pytest.mark.parametrize(
    "options", [{}, {"profile": 0, "deadline": None}, {"python": 0, "config": []}]
)
def test_serial_modal_yaml_reports_migration_before_import(
    tmp_path: Path, options: dict[str, object], capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "operations.py").write_text("raise AssertionError('Unexpected import')\n")
    path = _write_pipeline(tmp_path, executor={"type": "modal", **options})
    message = (
        "The serial Modal executor was removed. Remove the executor block, add compute to "
        "the steps that run on Modal, and run forge with --profile FILE --allow-modal"
    )
    with pytest.raises(ValueError) as error:
        load_pipeline(path)
    assert str(error.value) == message

    workspace = tmp_path / "workspace"
    for command in ("plan", "run"):
        assert main([command, str(path), "--workspace", str(workspace), "--allow-modal"]) == 1
        output = capsys.readouterr()
        assert output.out == ""
        assert output.err == f"forge: {message}\n"
        assert not workspace.exists()


@pytest.mark.parametrize("command", ["plan", "run"])
def test_allow_modal_requires_profile(
    tmp_path: Path, command: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _write_operations(tmp_path)
    path = _write_pipeline(tmp_path)
    workspace = tmp_path / "workspace"
    assert main([command, str(path), "--workspace", str(workspace), "--allow-modal"]) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "forge: --allow-modal requires --profile FILE\n"
    assert not workspace.exists()


def test_duplicate_yaml_keys_are_rejected_before_import(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text("name: first\nname: second\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate YAML mapping key: 'name'"):
        load_pipeline(path)


def test_cycles_rejected_during_planning(tmp_path: Path) -> None:
    _write_operations(tmp_path)
    path = _write_pipeline(
        tmp_path,
        steps={
            "source": {
                "operation": {"python": "./operations.py:source"},
                "inputs": {"value": "step://source/result"},
            }
        },
    )
    pipeline = load_pipeline(path)
    with pytest.raises(ValueError, match="cycle"):
        pipeline.plan(workspace=tmp_path / "workspace")


def test_import_failure_restores_module_search_path(tmp_path: Path) -> None:
    (tmp_path / "operations.py").write_text("raise ValueError('bad module')\n", encoding="utf-8")
    path = _write_pipeline(tmp_path)
    original_path = sys.path.copy()
    with pytest.raises(ValueError, match="bad module"):
        load_pipeline(path)
    assert sys.path == original_path


def test_cli_plan_run_and_error_have_machine_readable_stdout(tmp_path: Path) -> None:
    _write_operations(tmp_path)
    path = _write_pipeline(tmp_path)
    workspace = tmp_path / "workspace"
    commands = [
        ("plan", []),
        ("run", ["--run-id", "cli-run"]),
        ("run", ["--run-id", "cli-run", "--resume"]),
    ]
    for command, options in commands:
        process = subprocess.run(
            [
                sys.executable,
                "-m",
                "mivern_forge",
                command,
                str(path),
                "--workspace",
                str(workspace),
                *options,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert process.returncode == 0, process.stderr
        assert isinstance(json.loads(process.stdout), dict)
        if command == "run":
            if "--resume" not in options:
                assert "source operation log" in process.stderr
            assert json.loads(process.stdout)["status"] == "succeeded"
            assert json.loads(process.stdout)["run_id"] == "cli-run"
            assert "source" in json.loads(process.stdout)["outputs"]
    process = subprocess.run(
        [sys.executable, "-m", "mivern_forge", "run", str(tmp_path / "absent.yaml")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert process.returncode == 1
    assert process.stdout == ""
    assert "forge:" in process.stderr
    assert "Traceback" not in process.stderr


@pytest.mark.parametrize(
    ("concurrency", "run_id", "replay_safe", "cancel"),
    [
        pytest.param(1, None, True, False, id="serial-default-id"),
        pytest.param(2, "named", False, False, id="parallel-replay-refused"),
        pytest.param(2, "named", True, False, id="parallel-replay-safe"),
        pytest.param(1, "named", True, True, id="cancelled"),
    ],
)
def test_cli_stops_a_running_pipeline(
    tmp_path: Path, concurrency: int, run_id: str | None, replay_safe: bool, cancel: bool
) -> None:
    (tmp_path / "operations.py").write_text(
        textwrap.dedent(
            """\
            import os
            from mivern_forge.adapters.base import current_task_context

            def prepare() -> int:
                return 4

            def wait_for_stop(value: int, name: str) -> int:
                ready = os.environ.get("FORGE_TEST_READY_FD")
                if ready is not None:
                    try:
                        os.write(int(ready), b"r")
                        while True:
                            current_task_context().check_cancelled()
                    finally:
                        print(f"Cleaned up {name}", flush=True)
                return value + 1
            """
        ),
        encoding="utf-8",
    )
    workers = [f"worker{i}" for i in range(concurrency)]
    path = _write_pipeline(
        tmp_path,
        executor={"type": "local", "concurrency": concurrency},
        steps={
            "prepare": {"operation": {"python": "./operations.py:prepare"}},
            **{
                worker: {
                    "operation": {"python": "./operations.py:wait_for_stop"},
                    "inputs": {"value": "step://prepare/result", "name": worker},
                    "replay_safe": replay_safe,
                }
                for worker in workers
            },
        },
    ).rename(tmp_path / "pipeline's file.yaml")
    workspace = tmp_path / "run workspace"
    command = [
        sys.executable,
        "-m",
        "mivern_forge",
        "run",
        path.name,
        "--workspace",
        workspace.name,
    ]
    if run_id is not None:
        command.extend(["--run-id", run_id])
    # This process is older than the files, so its own default run ID has a suffix.
    actual_run_id = run_id or f"run-{load_pipeline(path).plan(workspace).key[:24]}"
    state = StateStore(workspace)
    read_fd, write_fd = os.pipe()
    try:
        with subprocess.Popen(
            command,
            cwd=tmp_path,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            pass_fds=(write_fd,),
            # A background test run can inherit an ignored SIGINT.
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
            env=dict(os.environ, FORGE_TEST_READY_FD=str(write_fd)),
        ) as process:
            try:
                for _ in workers:
                    assert select.select([read_fd], [], [], 10)[0], "Step did not signal readiness"
                    assert os.read(read_fd, 1) == b"r"
                if cancel:
                    state.cancel(actual_run_id)
                else:
                    process.send_signal(signal.SIGINT)
                stdout, stderr = process.communicate(timeout=10)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.communicate(timeout=10)
    finally:
        os.close(read_fd)
        os.close(write_fd)

    assert "Traceback" not in stderr
    assert all(f"Cleaned up {name}" in stderr for name in workers)
    assert state.task(actual_run_id, "prepare")["status"] == "succeeded"
    if cancel:
        assert process.returncode == 3, stderr
        assert len(stdout.splitlines()) == 1
        result = json.loads(stdout)
        assert result["run_id"] == actual_run_id
        assert result["status"] == "cancelled"
        assert set(result["outputs"]) == {"prepare"}
        assert state.status(actual_run_id)["status"] == "cancelled"
        return

    assert process.returncode == 130, stderr
    assert stdout == ""
    assert state.status(actual_run_id)["status"] == "running"
    assert all(state.task(actual_run_id, name)["status"] == "running" for name in workers)
    assert f"Run {actual_run_id} interrupted" in stderr
    resume_line = next(line for line in stderr.splitlines() if line.startswith("forge run "))
    resume_command = shlex.split(resume_line)
    assert resume_command == [
        "forge",
        "run",
        str(path),
        "--workspace",
        str(workspace),
        "--run-id",
        actual_run_id,
        "--resume",
    ]
    result_process = subprocess.run(
        [sys.executable, "-m", "mivern_forge", *resume_command[1:]],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    if replay_safe:
        assert "refuse to replay" not in stderr
        assert result_process.returncode == 0, result_process.stderr
        assert json.loads(result_process.stdout)["status"] == "succeeded"
    else:
        assert "refuse to replay" in stderr
        assert all(name in stderr for name in workers)
        assert result_process.returncode == 1
        assert "operation does not permit replay" in result_process.stderr
