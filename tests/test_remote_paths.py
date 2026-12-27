"""The CLI and Python plans check local paths before remote launches."""

from __future__ import annotations

import json
import socket
from pathlib import Path
from typing import Any, Literal

import pytest
import yaml
from terminal_program import forge as terminal_forge

from mivern_forge import Compute, Pipeline, Step, Workspace
from mivern_forge.cli import main
from mivern_forge.compute import remote_job
from mivern_forge.compute.profile import load_profile
from mivern_forge.compute.r2_credentials import ACCESS_KEY_ID_ENV, SECRET_ACCESS_KEY_ENV
from mivern_forge.compute.vast_client import API_KEY_ENV
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.planning import PlannedCompute, PlannedStep, untracked_file_warnings
from mivern_forge.pipeline.storage import FileArtifactStore

_IMAGE = "registry.example/worker@sha256:" + "a" * 64
_WARNING = "which is a path on this machine. The remote worker cannot reach that path"
_STEPS = """
from pathlib import Path


def touch(path: str) -> None:
    Path(path).touch()


def inspect(value: object) -> str:
    return str(value)


def fit(value: str, path: str) -> str:
    return value + path

"""


def make_local_result(path: str) -> str:
    Path(path).touch()
    return "ready"


class Project:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.workspace = root / "runs"
        self.path = self.workspace / "data.csv"
        self.marker = root / "started"
        self.pipeline = root / "pipeline.yaml"
        self.profile = root / "profile.yaml"
        (root / "steps.py").write_text(_STEPS)

    def write(self, value: object, *, provider: str = "modal", **settings: Any) -> None:
        compute = (
            {"max_duration": "30m", "gpus": 1, "device_type": "t4"}
            if provider == "vast"
            else {"max_duration": "1m"}
        )
        self.document(
            prepare={
                "operation": {"python": "./steps.py:touch"},
                "inputs": {"path": str(self.marker)},
            },
            fit={
                "operation": {"python": "./steps.py:inspect"},
                "inputs": {"value": value},
                "compute": compute,
                "needs": ["prepare"],
                **settings,
            },
        )
        profile: dict[str, Any] = {"provider": provider, "image": _IMAGE}
        if provider == "modal":
            profile["volume"] = "data"
        else:
            profile.update(
                max_price_per_hour=0.1,
                max_price_per_gb=0.05,
                storage={"kind": "r2", "account": "a" * 32, "bucket": "example"},
            )
        self.profile.write_text(yaml.safe_dump(profile))

    def document(self, **steps: Any) -> None:
        document = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "path-check",
            "steps": steps,
        }
        self.pipeline.write_text(yaml.safe_dump(document, sort_keys=False))

    def arguments(self, command: str, *options: str) -> list[str]:
        return [command, str(self.pipeline), "--profile", str(self.profile), *options]


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Project:
    def no_network(*args: object, **kwargs: object) -> None:
        pytest.fail("The path check must finish without contacting a provider")

    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setenv(API_KEY_ENV, "synthetic-vast-key")
    monkeypatch.setenv(ACCESS_KEY_ID_ENV, "synthetic-r2-key")
    monkeypatch.setenv(SECRET_ACCESS_KEY_ENV, "synthetic-r2-secret")
    return Project(tmp_path)


@pytest.mark.parametrize("provider", ["modal", "vast"])
@pytest.mark.parametrize("position", ["nested", "key"])
def test_workspace_path_fails_in_plan_and_run(
    project: Project, capsys: pytest.CaptureFixture[str], provider: str, position: str
) -> None:
    literal = str(project.path)
    value = {"records": [{"path": literal}]} if position == "nested" else {literal: "data"}
    project.write(value, provider=provider)
    workspace = ("--workspace", str(project.workspace))
    assert main(project.arguments("plan", *workspace)) == 1
    planned = capsys.readouterr()
    assert planned.out == ""
    assert f"holds a path in the workspace {project.workspace}" in planned.err

    with pytest.raises(ValueError) as error:
        load_pipeline(project.pipeline).plan(
            project.workspace, profile=load_profile(project.profile)
        )
    assert str(error.value) in planned.err

    assert main(project.arguments("run", *workspace, f"--allow-{provider}")) == 1
    assert str(error.value) in capsys.readouterr().err
    assert not project.marker.exists()
    assert Workspace(project.workspace).runs() == ()


def test_override_fails_in_the_default_workspace(
    project: Project, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    project.write("before")
    monkeypatch.chdir(project.root)
    literal = project.root / ".forge" / "data.csv"
    assert main(project.arguments("plan", "--set", f"fit.inputs.value={literal}")) == 1
    assert f"holds a path in the workspace {literal.parent}" in capsys.readouterr().err


def test_local_step_can_take_the_path_and_project_can_be_the_workspace(project: Project) -> None:
    project.write(str(project.path), compute=None)
    profile = load_profile(project.profile)
    pipeline = load_pipeline(project.pipeline)
    assert pipeline.plan(project.workspace, profile=profile).steps[-1].compute is None

    project.write("remote")
    pipeline = load_pipeline(project.pipeline)
    assert pipeline.plan(project.root, profile=profile).steps[-1].compute is not None


def test_source_in_the_workspace_is_refused(project: Project) -> None:
    project.workspace.mkdir()
    (project.workspace / "lookup.txt").write_text("data")
    project.write("remote", code_dependencies=["./runs/lookup.txt"])
    with pytest.raises(ValueError, match=r"Forge does not send .*lookup.txt"):
        load_pipeline(project.pipeline).plan(
            project.workspace, profile=load_profile(project.profile)
        )


@pytest.mark.parametrize("tty", [None, "stderr"])
@pytest.mark.parametrize("cache", ["never", "reuse"])
def test_plan_warning_keeps_json_and_prints_once(
    project: Project, tty: Literal["stderr"] | None, cache: str
) -> None:
    file = project.root / "example.csv"
    file.touch()
    project.write([file.name, file.name, str(project.root)], cache=cache)
    result = terminal_forge(project.workspace, *project.arguments("plan"), tty=tty, columns=180)
    assert result.code == 0, result
    assert result.err.decode().count(_WARNING) == 1
    preview = json.loads(result.out)["reuse_preview"]["fit"]
    assert len(preview["warnings"]) == 1
    assert "FilesAdapter step without compute" in preview["warnings"][0]


def test_standard_image_paths_do_not_warn(project: Project) -> None:
    project.write(["/", ".", "..", "/tmp", "/home", "/opt", "/var", "/usr", "/usr/bin"])
    plan = load_pipeline(project.pipeline).plan(
        project.workspace, profile=load_profile(project.profile)
    )
    assert not plan.steps[-1].warnings


def _warnings(project: Project, workspace: Path | None = None) -> tuple[str, ...]:
    plan = load_pipeline(project.pipeline).plan(
        workspace or project.workspace, profile=load_profile(project.profile)
    )
    return plan.steps[-1].warnings


@pytest.mark.parametrize("text", ["runs/data.csv", "./link/data.csv", "~/data.csv"])
def test_other_ways_to_write_a_path_warn(
    project: Project, monkeypatch: pytest.MonkeyPatch, text: str
) -> None:
    monkeypatch.setenv("HOME", str(project.workspace))
    project.workspace.mkdir()
    project.path.touch()
    (project.root / "link").symlink_to(project.workspace)
    project.write({"first": "no path", "second": [text]})
    (warning,) = _warnings(project)
    assert warning.startswith(f"Input value has {text!r}, {_WARNING}")


def test_a_workspace_path_through_a_link_is_refused(project: Project) -> None:
    link = project.root / "link"
    link.symlink_to(project.workspace)
    project.write(str(link / "data.csv"))
    for workspace in (link, project.workspace):
        with pytest.raises(ValueError, match="holds a path in the workspace"):
            _warnings(project, workspace)


def test_a_project_that_is_its_own_workspace_gets_the_warning(project: Project) -> None:
    project.write("steps.py")
    assert len(_warnings(project, project.root)) == 1


def test_a_file_that_forge_sends_does_not_warn(project: Project) -> None:
    (project.root / "labels.csv").touch()
    project.write("labels.csv", code_dependencies=["./labels.csv"])
    assert _warnings(project) == ()


def test_a_file_that_a_python_step_sends_does_not_warn(project: Project) -> None:
    project.write("labels.csv")
    labels = project.root / "labels.csv"
    labels.touch()

    def warnings(*sent: Path) -> tuple[str, ...]:
        step = Step(
            "fit",
            make_local_result,
            inputs={"path": "labels.csv"},
            compute=Compute(max_duration="1m"),
            code_dependencies=sent,
        )
        plan = Pipeline("python", [step], base_dir=project.root).plan(
            project.workspace, profile=load_profile(project.profile)
        )
        return plan.steps[0].warnings

    assert len(warnings()) == 1
    assert not warnings(labels)


def test_an_adapter_with_its_own_note_does_not_warn(project: Project) -> None:
    (project.root / "labels.csv").touch()
    project.write("profile")
    document = yaml.safe_load(project.pipeline.read_text())
    document["adapters"] = {"files": {"python": "mivern_forge.adapters.files:FilesAdapter"}}
    document["steps"] = {
        "labels": {
            "operation": "files.read",
            "inputs": {"path": "labels.csv"},
            "compute": {"max_duration": "1m"},
        }
    }
    project.pipeline.write_text(yaml.safe_dump(document))
    plan = load_pipeline(project.pipeline).plan(
        project.workspace, profile=load_profile(project.profile)
    )
    assert not plan.steps[-1].warnings
    assert "The image must have them at the same path" in plan.steps[-1].notes[-1]


def _waiting(project: Project, **fit: Any) -> None:
    """Write a remote step that can reuse a result and waits for a step that has to run."""
    project.write("profile")
    project.document(
        prepare={
            "operation": {"python": "test_remote_paths:make_local_result"},
            "inputs": {"path": str(project.marker)},
        },
        fit={
            "operation": {"python": "./steps.py:fit"},
            "inputs": {"value": "step://prepare/result", "path": str(project.path)},
            "compute": {"max_duration": "1m"},
            "cache": "reuse",
            **fit,
        },
    )


@pytest.mark.parametrize("each", [None, "list", "step"])
def test_an_unrelated_run_does_not_hide_a_workspace_path(
    project: Project, capsys: pytest.CaptureFixture[str], each: str | None
) -> None:
    project.document(other={"operation": {"python": "./steps.py:inspect"}, "inputs": {"value": 1}})
    load_pipeline(project.pipeline).run(project.workspace, run_id="other")
    if each == "list":
        literals = {
            "inputs": {"value": "step://prepare/result"},
            "each": {"path": ["a", str(project.path)]},
        }
        _waiting(project, **literals, replay_safe=True)
    elif each == "step":
        inputs = {"inputs": {"path": str(project.path)}, "each": {"value": "step://prepare/result"}}
        _waiting(project, **inputs, replay_safe=True)
    else:
        _waiting(project)
    workspace = ("--workspace", str(project.workspace))
    for command in (("plan", *workspace), ("run", *workspace, "--allow-modal")):
        assert main(project.arguments(*command)) == 1
        assert "holds a path in the workspace" in capsys.readouterr().err
    assert not project.marker.exists()


def test_untracked_file_warning_uses_the_digest_beside_each_dictionary(tmp_path: Path) -> None:
    for name in ("scalar", "in-list", "nested", "pinned"):
        (tmp_path / name).touch()
    warnings = untracked_file_warnings(
        {
            "digest": "a" * 64,
            "scalar": "scalar",
            "list": ["in-list", {"file": "nested"}],
            "pinned": {"file": "pinned", "digest": "b" * 64},
        },
        cwd=tmp_path,
        dependencies=(),
    )
    (warning,) = warnings
    assert "Input list names the file 'nested'" in warning


def test_literal_parts_build_one_source_bundle(
    project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = project.root / "first.csv"
    second = project.root / "second.csv"
    first.touch()
    second.touch()
    project.write(
        None,
        inputs={},
        each={"value": [1, 2, str(first), str(second)]},
        cache="reuse",
        replay_safe=True,
    )
    build = remote_job._source_bundle
    bundles: list[str] = []

    def count(step: PlannedStep, compute: PlannedCompute) -> remote_job._SourceBundle:
        bundles.append(step.name)
        return build(step, compute)

    monkeypatch.setattr(remote_job, "_source_bundle", count)
    plan = load_pipeline(project.pipeline).plan(
        project.workspace, profile=load_profile(project.profile)
    )
    assert bundles == ["fit"]
    assert len(plan.steps[-1].remote_warnings) == 1


def test_later_literal_part_still_checks_workspace_values(project: Project) -> None:
    project.write(
        None,
        inputs={},
        each={"value": [1, 2, {str(project.path): "data"}]},
        cache="reuse",
        replay_safe=True,
    )
    with pytest.raises(ValueError, match=r"fit:2.semantic_parameters.binding.value holds a path"):
        load_pipeline(project.pipeline).plan(
            project.workspace, profile=load_profile(project.profile)
        )


@pytest.mark.parametrize("history", [False, True])
def test_new_run_checks_paths_without_reading_saved_artifacts(
    project: Project, monkeypatch: pytest.MonkeyPatch, history: bool
) -> None:
    prepare = {
        "operation": {"python": "test_remote_paths:make_local_result"},
        "inputs": {"path": str(project.marker)},
        "cache": "reuse",
    }
    if history:
        project.document(prepare=prepare)
        load_pipeline(project.pipeline).run(project.workspace, run_id="cached")
        project.marker.unlink()

    project.write("profile")
    project.document(
        prepare=prepare,
        fit={
            "operation": {"python": "./steps.py:fit"},
            "inputs": {"value": "step://prepare/result", "path": str(project.path)},
            "compute": {"max_duration": "1m"},
            "cache": "reuse",
        },
    )

    def no_artifact_reads(*args: object) -> None:
        pytest.fail("The new-run path check read an artifact file")

    monkeypatch.setattr(FileArtifactStore, "read", no_artifact_reads)
    monkeypatch.setattr(FileArtifactStore, "verify", no_artifact_reads)
    with pytest.raises(ValueError, match="holds a path in the workspace"):
        load_pipeline(project.pipeline).run(
            project.workspace, run_id="remote", profile=load_profile(project.profile)
        )
    assert not project.marker.exists()
