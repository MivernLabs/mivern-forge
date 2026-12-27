from __future__ import annotations

import json
import os
import pty
import re
import select
import shlex
import signal
import subprocess
import sys
import textwrap
from importlib.metadata import version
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


@pytest.mark.parametrize(
    "flags", [("--allow-vast",), ("--allow-modal",), (), ("--allow-modal", "--allow-vast")]
)
def test_plan_checks_approval_against_the_profile(tmp_path: Path, flags: tuple[str, ...]) -> None:
    _write_operations(tmp_path)
    pipeline = _write_pipeline(tmp_path)
    profile = tmp_path / "modal.yaml"
    profile.write_text(f"provider: modal\nvolume: files\nimage: python@sha256:{'1' * 64}\n")
    result = _forge(tmp_path, "plan", str(pipeline), "--profile", str(profile), *flags)
    if flags == ("--allow-vast",):
        assert result.returncode == 1
        assert result.stdout == ""
        assert result.stderr == (
            f"forge: With the profile {profile}, steps run on Modal and cost money. "
            "Add --allow-modal to allow that\n"
        )
    elif len(flags) == 2:
        assert result.returncode == 1
        assert result.stdout == ""
        assert "Remove --allow-vast" in result.stderr
    else:
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)["plan_key"]
    assert not (tmp_path / ".forge").exists()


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
        payload = json.loads(process.stdout)
        assert isinstance(payload, dict)
        assert process.stdout == f"{json.dumps(payload, sort_keys=True, allow_nan=False)}\n"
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


def _forge(
    folder: Path, *arguments: str, debug: bool = False, driver: str | None = None
) -> subprocess.CompletedProcess[str]:
    entry = ["-m", "mivern_forge"] if driver is None else [driver]
    return subprocess.run(
        [sys.executable, *entry, *arguments],
        cwd=folder,
        env=dict(os.environ, FORGE_DEBUG="1" if debug else ""),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


_COMMAND_ARGUMENTS = {
    "run": ("pipeline.yaml",),
    "plan": ("pipeline.yaml",),
    "runs": (),
    "show": ("demo",),
    "status": ("demo",),
    "logs": ("demo",),
    "explain": ("demo", "source"),
    "release": ("demo", "--model", "source", "--card", "card.md"),
    "releases": (),
    "compare": ("demo", "other"),
    "retry": ("demo", "source"),
    "cancel": ("demo",),
    "publish": ("demo", "--to", "acme/support"),
    "prune": (),
    "completion": ("bash",),
}


def test_top_level_help_and_version(tmp_path: Path) -> None:
    help_output = _forge(tmp_path, "--help")
    assert help_output.returncode == 0
    assert help_output.stderr == ""
    for command in _COMMAND_ARGUMENTS:
        assert re.search(rf"^  {command}\s+\S", help_output.stdout, re.MULTILINE)
    missing = _forge(tmp_path)
    assert missing.returncode == 2
    assert missing.stdout == ""
    assert missing.stderr == help_output.stdout
    for option in ("--version", "-V"):
        release = _forge(tmp_path, option)
        assert release.returncode == 0
        assert release.stdout == f"forge {version('mivern-forge')}\n"
        assert release.stderr == ""


def test_subcommand_descriptions_and_recovery_option_help(tmp_path: Path) -> None:
    for name in _COMMAND_ARGUMENTS:
        result = _forge(tmp_path, name, "--help")
        assert result.returncode == 0
        assert result.stderr == ""
        assert result.stdout.startswith(f"Usage  forge {name}")
        assert "\nExit codes\n" in result.stdout
        assert "\nExamples\n  forge " in result.stdout
        assert all(len(line) <= 80 for line in result.stdout.splitlines())
    assert "Use --run-id for an ID you set" in " ".join(
        _forge(tmp_path, "run", "--help").stdout.split()
    )
    assert "cannot find its job at the provider" in " ".join(
        _forge(tmp_path, "retry", "--help").stdout.split()
    )


def test_module_entry_point_does_not_import_console_start(tmp_path: Path) -> None:
    (tmp_path / "sitecustomize.py").write_text(
        "import sys\n"
        "def check(event, args):\n"
        "    if event == 'import' and args[0] == 'mivern_forge_start':\n"
        "        raise AssertionError('The module entry point imported the console starter')\n"
        "sys.addaudithook(check)\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, "-m", "mivern_forge", "--version"],
        env=dict(
            os.environ,
            PYTHONPATH=os.pathsep.join(filter(None, (str(tmp_path), os.environ.get("PYTHONPATH")))),
        ),
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == f"forge {version('mivern-forge')}\n"


@pytest.mark.parametrize("command", ["", *_COMMAND_ARGUMENTS])
def test_long_options_require_full_spelling_and_have_help(tmp_path: Path, command: str) -> None:
    prefix = (command,) if command else ()
    help_output = _forge(tmp_path, *prefix, "--help")
    assert help_output.returncode == 0, help_output.stderr
    entries = re.findall(r"^  (?:-[A-Za-z], )?(--[a-z][a-z-]*)(.*)$", help_output.stdout, re.M)
    assert entries
    for full, remainder in entries:
        takes_value = remainder.startswith(" ") and not remainder.startswith("  ")
        shortened = full[:-1]
        arguments = list(_COMMAND_ARGUMENTS.get(command, ()))
        if full in arguments:
            arguments[arguments.index(full)] = shortened
        else:
            arguments.append(f"{shortened}=1" if takes_value else shortened)
        rejected = _forge(tmp_path, *prefix, *arguments)
        assert rejected.returncode == 2, (command, shortened, rejected.stderr)
        assert f"unrecognized arguments: {shortened}" in rejected.stderr or (
            "required" in rejected.stderr and full in {"--model", "--card", "--to"}
        ), (command, shortened, rejected.stderr)
        assert rejected.stdout == ""


def test_run_and_log_filters_name_valid_values(tmp_path: Path) -> None:
    _write_operations(tmp_path)
    path = _write_pipeline(tmp_path)
    assert _forge(tmp_path, "run", path.name, "--run-id", "demo").returncode == 0
    unknown_status = _forge(tmp_path, "runs", "--status", "sucess")
    assert unknown_status.returncode == 2
    assert unknown_status.stdout == ""
    message = unknown_status.stderr.splitlines()[0]
    assert "sucess" in message
    _, _, choices = message.partition("choose from ")
    for status in (
        "cancelled",
        "cancelling",
        "failed",
        "interrupted",
        "invalid",
        "pending",
        "running",
        "succeeded",
    ):
        assert re.search(rf"\b{status}\b", choices)
    assert _forge(tmp_path, "runs", "--status", "succeeded").stdout.startswith(
        "RUN ID\tPIPELINE\tSTATUS\tUPDATED\ndemo\tyaml-example\tsucceeded\t"
    )
    unknown_step = _forge(tmp_path, "logs", "demo", "--step", "soruce")
    assert unknown_step.returncode == 1
    assert unknown_step.stdout == ""
    assert unknown_step.stderr == (
        "forge: Unknown pipeline step: soruce in run demo. Valid steps: source\n"
        "  Did you mean source?\n"
    )
    events = _forge(tmp_path, "logs", "demo", "--step", "source")
    assert events.returncode == 0
    assert all(line.split("\t")[2] == "source" for line in events.stdout.splitlines())


@pytest.mark.parametrize("concurrency", [1, 2])
@pytest.mark.parametrize("compute", [False, True])
@pytest.mark.parametrize(
    ("failure", "message"),
    [
        ("RuntimeError", "step broke"),
        ("empty RuntimeError", "No error message"),
        ("KeyError", "KeyError: 'rows'"),
        ("SystemExit", "SystemExit: 0"),
        ("binding", "TypeError: missing a required argument: 'rows'"),
    ],
)
def test_cli_reports_failed_step(
    tmp_path: Path, concurrency: int, compute: bool, failure: str, message: str
) -> None:
    source = {
        "RuntimeError": "raise RuntimeError('step broke')",
        "empty RuntimeError": "raise RuntimeError()",
        "SystemExit": "raise SystemExit(0)",
    }.get(failure, "return rows['rows']")
    (tmp_path / "operations.py").write_text(
        f"def prepare() -> dict[str, int]:\n    return {{}}\n\ndef fail(rows: dict[str, int]) -> int:\n    {source}\n",
        encoding="utf-8",
    )
    failing_step: dict[str, object] = {
        "operation": {"python": "./operations.py:fail"},
        "inputs": {"wrong" if failure == "binding" else "rows": "step://prepare/result"},
    }
    if compute:
        failing_step["compute"] = {"cpu": 1}
    path = _write_pipeline(
        tmp_path,
        executor={"type": "local", "concurrency": concurrency},
        steps={
            "prepare": {"operation": {"python": "./operations.py:prepare"}},
            "last": failing_step,
        },
    )
    result = _forge(tmp_path, "run", path.name, "--workspace", "my runs", "--run-id", "bad")
    assert result.returncode == 1, result.stderr
    assert result.stdout == ""
    subject = "Step last cannot run" if failure == "binding" else "Step last failed"
    heading = f"forge: {subject}. {message}"
    assert result.stderr.count(heading) == 1
    workspace = tmp_path / "my runs"
    if failure == "binding":
        assert result.stderr == f"{heading}\n"
        assert not (workspace / "control.sqlite").exists()
        return
    hint = "forge logs bad --step last --output" if compute else "forge show bad"
    assert f"  1 step has results\n  → {hint} --workspace 'my runs'\n" in result.stderr
    if not compute:
        assert "  operations.py:5 in fail\n    " + source in result.stderr
        assert "Traceback" not in result.stderr and "/mivern_forge/" not in result.stderr
    else:
        assert "The step printed to" in result.stderr
        (log,) = (workspace / "artifacts").glob("attempts/*/gen-*/log.txt")
        assert "Traceback" in log.read_text(encoding="utf-8")
    saved = _forge(tmp_path, "show", "bad", "--workspace", "my runs", "--json")
    attempt = json.loads(saved.stdout)["steps"]["last"]["attempts"][0]
    assert attempt["error"] == message
    shown = _forge(tmp_path, "show", "bad", "--workspace", "my runs")
    assert f"      {message}\n" in shown.stdout
    if not compute and failure == "KeyError":
        events = _forge(
            tmp_path, "logs", "bad", "--workspace", "my runs", "--step", "last", "--json"
        )
        failed = [
            event["detail"] for event in json.loads(events.stdout) if event["event"] == "failed"
        ]
        assert failed == ["'rows'"]


@pytest.mark.parametrize("command", ["plan", "run"])
def test_cli_names_the_step_and_the_input_with_a_wrong_value(tmp_path: Path, command: str) -> None:
    _write_operations(tmp_path)
    steps = {
        "source": {"operation": {"python": "./operations.py:source"}, "inputs": {"value": "many"}}
    }
    result = _forge(tmp_path, command, _write_pipeline(tmp_path, steps=steps).name)
    assert (result.returncode, result.stdout) == (1, "")
    assert result.stderr.startswith("forge: Step source cannot use input value. ValidationError: ")
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize("shared", [False, True], ids=["separate-errors", "shared-error"])
def test_cli_reports_both_failed_parallel_steps(tmp_path: Path, shared: bool) -> None:
    (tmp_path / "operations.py").write_text(
        "from threading import Barrier\n\n"
        "ready = Barrier(2, timeout=15)\n"
        "error = KeyError('shared')\n\n"
        "def source(name: str) -> int:\n"
        "    ready.wait()\n"
        f"    raise {'error' if shared else 'KeyError(name)'}\n",
        encoding="utf-8",
    )
    path = _write_pipeline(
        tmp_path,
        executor={"type": "local", "concurrency": 2},
        steps={
            name: {"operation": {"python": "./operations.py:source"}, "inputs": {"name": name}}
            for name in ("left", "right")
        },
    )
    result = _forge(tmp_path, "run", path.name, "--run-id", "bad")
    assert result.returncode == 1, result.stderr
    assert result.stdout == ""
    for name in ("left", "right"):
        detail = "shared" if shared else name
        assert result.stderr.count(f"forge: Step {name} failed. KeyError: {detail!r}") == 1
    assert "Traceback" not in result.stderr


def test_cli_debug_includes_traceback_and_causes(tmp_path: Path) -> None:
    (tmp_path / "operations.py").write_text(
        "def source(value: int) -> int:\n"
        "    try:\n"
        "        raise KeyError('root')\n"
        "    except KeyError as error:\n"
        "        raise RuntimeError('outer') from error\n",
        encoding="utf-8",
    )
    path = _write_pipeline(tmp_path)
    normal = _forge(tmp_path, "run", path.name, "--run-id", "normal")
    debug = _forge(tmp_path, "run", path.name, "--run-id", "debug", debug=True)
    assert normal.returncode == debug.returncode == 1
    assert "Traceback" not in normal.stderr and "'root'" not in normal.stderr
    assert debug.stderr.count("Traceback (most recent call last)") == 2
    assert "KeyError: 'root'" in debug.stderr
    assert "The above exception was the direct cause" in debug.stderr
    assert debug.stderr.endswith("RuntimeError: outer\n")


def test_cli_omits_library_frames_from_step_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    alias = tmp_path / "alias"
    alias.symlink_to(Path(__file__).resolve().parents[1] / "src", target_is_directory=True)
    monkeypatch.setenv("PYTHONPATH", str(alias))
    (tmp_path / "operations.py").write_text(
        "import json\n\ndef source(value: int) -> int:\n    return json.loads('{')\n",
        encoding="utf-8",
    )
    path = _write_pipeline(tmp_path)
    result = _forge(tmp_path, "run", path.name, "--run-id", "bad")
    assert result.returncode == 1
    assert "forge: Step source failed. JSONDecodeError:" in result.stderr
    assert "  operations.py:4 in source\n    return json.loads('{')\n" in result.stderr
    assert "/json/" not in result.stderr
    assert "/mivern_forge/" not in result.stderr


def test_cli_shows_a_saved_error_without_a_type(tmp_path: Path) -> None:
    (tmp_path / "operations.py").write_text(
        "def source(value: int) -> int:\n    raise KeyError('rows')\n", encoding="utf-8"
    )
    path = _write_pipeline(tmp_path)
    with pytest.raises(KeyError):
        load_pipeline(path).run(tmp_path / ".forge", run_id="bad")
    with StateStore(tmp_path / ".forge").connection(write=True) as db:
        db.execute("UPDATE attempts SET error=?", ("'rows'",))
    shown = _forge(tmp_path, "show", "bad")
    assert shown.returncode == 0
    assert "      'rows'\n" in shown.stdout


def test_cli_reports_unexpected_error_with_version_and_issue_link(tmp_path: Path) -> None:
    _write_operations(tmp_path)
    path = _write_pipeline(tmp_path)
    (tmp_path / "driver.py").write_text(
        "import operator, sys\n"
        "from mivern_forge import cli\n"
        "cli._show_compute = operator.itemgetter(0)\n"
        "raise SystemExit(cli.main(sys.argv[1:]))\n",
        encoding="utf-8",
    )
    result = _forge(tmp_path, "plan", path.name, driver="driver.py")
    assert result.returncode == 1
    assert result.stdout == ""
    assert result.stderr.startswith("forge: Unexpected error. TypeError:")
    assert f"This is Forge {version('mivern-forge')} on Python" in result.stderr
    assert "FORGE_DEBUG=1" in result.stderr
    assert "https://github.com/MivernLabs/mivern-forge/issues" in result.stderr
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize(
    ("source", "message", "frame"),
    [
        ("raise IndexError('bad index')\n", "IndexError: bad index", "operations.py:1 in <module>"),
        ("raise ValueError('bad config')\n", "bad config", "operations.py:1 in <module>"),
        ("def source(:\n", "SyntaxError: invalid syntax", "operations.py:1"),
        (
            "import missing_helper\n",
            "Cannot resolve Python reference ./operations.py:source: "
            "No module named 'missing_helper'",
            "operations.py:1 in <module>",
        ),
    ],
)
def test_cli_reports_user_module_errors(
    tmp_path: Path, source: str, message: str, frame: str
) -> None:
    (tmp_path / "operations.py").write_text(source, encoding="utf-8")
    path = _write_pipeline(tmp_path)
    result = _forge(tmp_path, "plan", path.name)
    assert result.returncode == 1
    assert result.stderr.startswith(f"forge: {message}\n  {frame}\n")
    assert "    " + source in result.stderr
    assert "Traceback" not in result.stderr and "This is Forge" not in result.stderr


def test_third_interrupt_keeps_the_resume_command_and_the_forced_exit(tmp_path: Path) -> None:
    path = _write_pipeline(tmp_path)
    (tmp_path / "operations.py").write_text("def source() -> int:\n    return 1\n")
    (tmp_path / "driver.py").write_text(
        "import os, sys\n"
        "from pathlib import Path\n"
        "from mivern_forge import cli\n"
        "from mivern_forge.pipeline.authoring import Pipeline\n"
        "from mivern_forge.pipeline.state import RunEvent\n"
        "def run(self, *args, **kwargs):\n"
        "    global found\n"
        "    found = self._diagnostics\n"
        "    found.interruption = cli.LocalRunInterruption(Path('.forge'), 'bad', ())\n"
        "    found.force_exit = True\n"
        "    raise KeyboardInterrupt\n"
        "def interrupted(*args):\n"
        "    raise KeyboardInterrupt\n"
        "def leave(code):\n"
        "    found.on_event(RunEvent('bad', 'late', 'succeeded', '', '2000-01-02T03:04:05Z'))\n"
        "    os._exit(7)\n"
        "Pipeline.run = run\n"
        "cli._show_step_errors = interrupted\n"
        "raise SystemExit(cli.main(sys.argv[1:], force_exit=leave))\n",
        encoding="utf-8",
    )
    result = _forge(tmp_path, "run", path.name, driver="driver.py")
    assert result.returncode == 7, result.stderr
    assert "--run-id bad --resume" in result.stderr.splitlines()[-1]


@pytest.mark.parametrize("error", ["IndexError", "ValueError"])
@pytest.mark.parametrize(
    "command",
    [
        ("release", "demo", "--model", "fit", "--card", "card.md"),
        ("publish", "demo", "--to", "acme/support"),
    ],
    ids=["release", "publish"],
)
def test_release_errors_redact_a_secret(
    tmp_path: Path, command: tuple[str, ...], error: str
) -> None:
    secret = "hf_" + ("Ab3Kq8Nz" * 4) + "X9"
    (tmp_path / "driver.py").write_text(
        "import os, sys\n"
        "from mivern_forge import cli\n"
        "def fail(*args, **kwargs):\n"
        f"    raise {error}(os.environ['SYNTHETIC_RELEASE_VALUE'])\n"
        "cli.Workspace = fail\n"
        "raise SystemExit(cli.main(sys.argv[1:]))\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, "driver.py", *command],
        cwd=tmp_path,
        env=dict(os.environ, SYNTHETIC_RELEASE_VALUE=secret, FORGE_DEBUG="1"),
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 1
    heading = "[secret]" if error == "ValueError" else "Unexpected error. IndexError: [secret]"
    assert result.stderr.startswith(f"forge: {heading}\n")
    assert "Traceback" in result.stderr
    assert secret not in result.stderr
    assert f"{error}: [secret]\n" in result.stderr.partition("Traceback")[2]


def test_cli_reports_a_step_and_the_error_that_stopped_the_run(tmp_path: Path) -> None:
    (tmp_path / "operations.py").write_text(
        "import os\n"
        "def a() -> int:\n"
        "    os.write(int(os.environ['READY']), b'a')\n"
        "    os.read(int(os.environ['BLOCK']), 1)\n"
        "    raise KeyError('a failed')\n"
        "def b() -> int:\n"
        "    return 1\n",
        encoding="utf-8",
    )
    path = _write_pipeline(
        tmp_path,
        executor={"type": "local", "concurrency": 2},
        steps={name: {"operation": {"python": f"./operations.py:{name}"}} for name in ("a", "b")},
    )
    (tmp_path / "driver.py").write_text(
        "import os, sys\n"
        "from mivern_forge.cli import main\n"
        "from mivern_forge.pipeline import runner\n"
        "from mivern_forge.pipeline.runner import LocalRunner, ReplayRefused\n"
        "ready, writer = os.pipe()\n"
        "block, release = os.pipe()\n"
        "os.environ.update(READY=str(writer), BLOCK=str(block))\n"
        "complete = LocalRunner._complete_step\n"
        "wait = runner.wait\n"
        "def execute(self, run_id, step, *args, **kwargs):\n"
        "    if step.name == 'b':\n"
        "        os.read(ready, 1)\n"
        "        raise ReplayRefused(run_id, step.name, 'Replay of b refused')\n"
        "    return complete(self, run_id, step, *args, **kwargs)\n"
        "def join(futures, *args, **kwargs):\n"
        "    if not kwargs:\n"
        "        os.write(release, b'a')\n"
        "    return wait(futures, *args, **kwargs)\n"
        "LocalRunner._complete_step = execute\n"
        "runner.wait = join\n"
        "raise SystemExit(main(sys.argv[1:]))\n",
        encoding="utf-8",
    )
    result = _forge(tmp_path, "run", path.name, "--run-id", "bad", driver="driver.py")
    assert result.returncode == 1, result.stderr
    assert "forge: Step a failed. KeyError: 'a failed'\n" in result.stderr
    assert "forge: Replay of b refused\n" in result.stderr
    assert "forge retry bad b" in result.stderr


def test_nested_pipeline_failure_belongs_to_the_outer_step(tmp_path: Path) -> None:
    (tmp_path / "operations.py").write_text(
        "from mivern_forge import Pipeline, Step\n"
        "def nested() -> int:\n"
        "    raise KeyError('inner failure')\n"
        "def source(value: int) -> int:\n"
        "    Pipeline('inner', [Step('nested', nested)]).run('inner-runs', run_id='inner')\n"
        "    return value\n",
        encoding="utf-8",
    )
    path = _write_pipeline(tmp_path)
    result = _forge(tmp_path, "run", path.name, "--run-id", "bad")
    assert result.returncode == 1, result.stderr
    assert result.stderr.count("forge: Step source failed. KeyError: 'inner failure'") == 1
    assert "forge: Step nested failed." not in result.stderr
    assert "forge show inner" not in result.stderr


def test_python_step_exception_remains_picklable(tmp_path: Path) -> None:
    (tmp_path / "operations.py").write_text(
        "def source(value: int) -> int:\n    raise KeyError('original')\n",
        encoding="utf-8",
    )
    (tmp_path / "driver.py").write_text(
        "import pickle\n"
        "from mivern_forge.config import load_pipeline\n"
        "try:\n"
        "    load_pipeline('pipeline.yaml').run(run_id='bad')\n"
        "except KeyError as error:\n"
        "    assert vars(error) == {}\n"
        "    assert pickle.loads(pickle.dumps(error)).args == ('original',)\n"
        "else:\n"
        "    raise AssertionError('The run did not propagate the KeyError')\n",
        encoding="utf-8",
    )
    _write_pipeline(tmp_path)
    result = _forge(tmp_path, driver="driver.py")
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("console", "module", "arguments"),
    [
        (True, "mivern_forge.cli_entry", ("--version",)),
        (True, "mivern_forge.cli", ("plan", "never-loaded.yaml")),
        (False, "mivern_forge.cli", ("plan", "never-loaded.yaml")),
    ],
    ids=["console-entry", "console-command", "module-command"],
)
def test_console_interrupt_during_import_exits_130(
    tmp_path: Path, console: bool, module: str, arguments: tuple[str, ...]
) -> None:
    (tmp_path / "sitecustomize.py").write_text(
        "import os, sys\n"
        "def wait_for_signal(event, args):\n"
        "    if event == 'import' and args[0] == os.environ['FORGE_TEST_IMPORT']:\n"
        "        os.write(int(os.environ['FORGE_TEST_READY']), b'r')\n"
        "        os.read(int(os.environ['FORGE_TEST_BLOCK']), 1)\n"
        "sys.addaudithook(wait_for_signal)\n",
        encoding="utf-8",
    )
    ready, report = os.pipe()
    block, release = os.pipe()
    program = (
        [Path(sys.executable).with_name("forge")]
        if console
        else [sys.executable, "-m", "mivern_forge"]
    )
    try:
        with subprocess.Popen(
            [*program, *arguments],
            env=dict(
                os.environ,
                PYTHONPATH=os.pathsep.join(
                    filter(None, (str(tmp_path), os.environ.get("PYTHONPATH")))
                ),
                FORGE_TEST_IMPORT=module,
                FORGE_TEST_READY=str(report),
                FORGE_TEST_BLOCK=str(block),
            ),
            pass_fds=(report, block),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        ) as forge:
            try:
                assert select.select([ready], [], [], 15)[0], "Forge never reached its import"
                assert os.read(ready, 1) == b"r"
                forge.send_signal(signal.SIGINT)
                stdout, stderr = forge.communicate(timeout=15)
                assert forge.returncode == 130
                assert stdout == "" and stderr == "forge: Interrupted\n"
            finally:
                if forge.poll() is None:
                    forge.kill()
                    forge.communicate(timeout=15)
    finally:
        for fd in (ready, report, block, release):
            os.close(fd)


@pytest.mark.parametrize("compute", [False, True], ids=["in-process", "compute"])
def test_interrupt_wait_message_requires_an_in_process_step(tmp_path: Path, compute: bool) -> None:
    wait = "signal.pause()" if compute else "os.read(int(os.environ['FORGE_TEST_BLOCK']), 1)"
    (tmp_path / "operations.py").write_text(
        "import os, signal\n"
        "def source(value: int) -> int:\n"
        "    if 'FORGE_TEST_BLOCK' in os.environ:\n"
        "        print('step ready', flush=True)\n"
        f"        {wait}\n"
        "    return value\n"
        "def companion() -> int:\n"
        "    if 'FORGE_TEST_BLOCK' in os.environ:\n"
        "        print('compute ready', flush=True)\n"
        "        signal.pause()\n"
        "    return 7\n",
        encoding="utf-8",
    )
    step: dict[str, object] = {
        "operation": {"python": "./operations.py:source"},
        "inputs": {"value": 3},
        "replay_safe": True,
    }
    steps = {"source": step}
    if compute:
        step["compute"] = {"cpu": 1}
    else:
        steps["companion"] = {
            "operation": {"python": "./operations.py:companion"},
            "compute": {"cpu": 1},
            "replay_safe": True,
        }
    path = _write_pipeline(tmp_path, executor={"type": "local", "concurrency": 2}, steps=steps)
    terminal, slave = pty.openpty()
    block, release = os.pipe()

    def read_line() -> bytes:
        line = bytearray()
        while not line.endswith(b"\n"):
            assert select.select([terminal], [], [], 15)[0], line
            line.extend(os.read(terminal, 1))
        return bytes(line).strip()

    try:
        with subprocess.Popen(
            [sys.executable, "-m", "mivern_forge", "run", path.name, "--run-id", "interrupted"],
            cwd=tmp_path,
            env=dict(os.environ, FORGE_TEST_BLOCK=str(block)),
            pass_fds=(block,),
            stdin=slave,
            stderr=slave,
            stdout=subprocess.PIPE,
            text=True,
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        ) as forge:
            try:
                expected = {b"step ready"} if compute else {b"step ready", b"compute ready"}
                progress = []
                while expected:
                    line = read_line()
                    if line in expected:
                        expected.remove(line)
                    else:
                        assert line.startswith(b"forge: ")
                        progress.append(line)
                assert any(b"source" in line and b"started" in line for line in progress)
                if not compute:
                    assert any(b"companion" in line and b"started" in line for line in progress)
                forge.send_signal(signal.SIGINT)
                if not compute:
                    assert read_line() == (
                        b"forge: Waiting for step source to end. Press Ctrl-C again to stop now"
                    )
                    forge.send_signal(signal.SIGINT)
                stdout, _ = forge.communicate(timeout=15)
                assert forge.returncode == 130
                assert stdout == ""
                assert read_line() == b"forge: Run interrupted interrupted. To resume:"
                resume = shlex.split(read_line().decode())
                assert resume[:2] == ["forge", "run"]
                assert not select.select([terminal], [], [], 0)[0]
            finally:
                if forge.poll() is None:
                    forge.kill()
                    forge.communicate(timeout=15)
    finally:
        for fd in (terminal, slave, block, release):
            os.close(fd)
    if not compute:
        resumed = _forge(tmp_path, *resume[1:])
        assert resumed.returncode == 0, resumed.stderr
        result = json.loads(resumed.stdout)
        assert result["status"] == "succeeded"
        assert set(result["outputs"]) == {"source", "companion"}


@pytest.mark.parametrize("failure_first", [False, True], ids=["interrupt-first", "failure-first"])
def test_interrupt_reports_step_failure_before_resume(tmp_path: Path, failure_first: bool) -> None:
    (tmp_path / "operations.py").write_text(
        "import os\n"
        "def source() -> int:\n"
        "    print('source ready', flush=True)\n"
        "    os.read(int(os.environ['FORGE_SOURCE_GATE']), 1)\n"
        "    return 1\n"
        "def peer() -> int:\n"
        "    print('peer ready', flush=True)\n"
        "    os.read(int(os.environ['FORGE_PEER_GATE']), 1)\n"
        "    raise KeyError('peer failed')\n",
        encoding="utf-8",
    )
    path = _write_pipeline(
        tmp_path,
        executor={"type": "local", "concurrency": 2},
        steps={
            name: {"operation": {"python": f"./operations.py:{name}"}}
            for name in ("source", "peer")
        },
    )
    (tmp_path / "driver.py").write_text(
        "import os, sys\n"
        "from mivern_forge.cli import main\n"
        "from mivern_forge.pipeline import runner\n"
        "wait = runner.wait\n"
        "def join(futures, *args, **kwargs):\n"
        "    if not kwargs:\n"
        "        print('joining', file=sys.stderr, flush=True)\n"
        "    return wait(futures, *args, **kwargs)\n"
        "runner.wait = join\n"
        "raise SystemExit(main(sys.argv[1:], force_exit=os._exit))\n",
        encoding="utf-8",
    )
    source, release_source = os.pipe()
    peer, release_peer = os.pipe()
    try:
        with subprocess.Popen(
            [sys.executable, "driver.py", "run", path.name, "--run-id", "bad"],
            cwd=tmp_path,
            env=dict(os.environ, FORGE_SOURCE_GATE=str(source), FORGE_PEER_GATE=str(peer)),
            pass_fds=(source, peer),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        ) as forge:
            assert forge.stderr is not None
            stream = forge.stderr

            def line() -> bytes:
                result = bytearray()
                while not result.endswith(b"\n"):
                    assert select.select([stream], [], [], 15)[0], result
                    byte = os.read(stream.fileno(), 1)
                    assert byte
                    result.extend(byte)
                return bytes(result)

            try:
                expected = {b"source ready\n", b"peer ready\n"}
                while expected:
                    item = line()
                    if item in expected:
                        expected.remove(item)
                    else:
                        assert item.startswith(b"forge: ")
                if failure_first:
                    os.write(release_peer, b"1")
                    failed_line = line()
                    assert b"peer" in failed_line and b"failed" in failed_line
                    assert line() == b"joining\n"
                forge.send_signal(signal.SIGINT)
                assert b"Waiting for step" in line()
                assert line() == b"joining\n"
                if failure_first:
                    forge.send_signal(signal.SIGINT)
                else:
                    os.write(release_peer, b"1")
                    os.write(release_source, b"1")
                stdout, stderr = forge.communicate(timeout=15)
                assert forge.returncode == 130, stderr
                assert stdout == b""
                failure = stderr.index(b"forge: Step peer failed. KeyError: 'peer failed'")
                assert failure < stderr.index(b"forge: Run bad interrupted. To resume:")
            finally:
                if forge.poll() is None:
                    forge.kill()
                    forge.communicate(timeout=15)
    finally:
        for fd in (source, release_source, peer, release_peer):
            os.close(fd)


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
        lines = stderr.splitlines()
        for name in workers:
            assert any(f"{name}  " in line and "cancelled" in line for line in lines)
        assert f"Run {actual_run_id} cancelled" in lines[-1]
        return

    assert process.returncode == 130, stderr
    assert stdout == ""
    if concurrency == 1:
        assert "forge: Waiting for " not in stderr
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
        assert "These steps are not replay-safe" not in stderr
        assert result_process.returncode == 0, result_process.stderr
        assert json.loads(result_process.stdout)["status"] == "succeeded"
    else:
        assert "These steps are not replay-safe" in stderr
        assert all(name in stderr for name in workers)
        assert result_process.returncode == 1
        assert "does not permit replay without explicit approval" in result_process.stderr
