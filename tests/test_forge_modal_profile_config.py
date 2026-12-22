from __future__ import annotations

import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from pydantic import JsonValue
from test_forge_modal_application import Harness, fixed_clock, profile_document

from mivern_forge.adapters.execution.configured_modal import ConfiguredModalExecutor
from mivern_forge.cli import main
from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.execution._modal_sdk import ModalLiveExecutionDisabled


def test_profile_yaml_loads_without_factory_data_or_remote_imports(tmp_path: Path) -> None:
    profile, document = profile_document(tmp_path)
    document["steps"] = {"source": {"operation": {"python": "not_installed_remote_only:source"}}}
    pipeline = load_pipeline_document(document, base_dir=tmp_path)
    assert isinstance(pipeline.executor, ConfiguredModalExecutor)
    assert pipeline.executor.profile == profile
    assert pipeline.steps == ()
    assert pipeline.to_document() == pipeline.document
    assert not Path(profile.paths.base_dir).exists()


@pytest.mark.parametrize(
    "changes",
    [
        {"python": "module:factory"},
        {"config": {}},
        {"concurrency": 2},
        {"allow_launch": True},
        {"allow_modal": True},
        {"deadline": None},
        {"deadline": "2030-01-01T00:00:00"},
    ],
)
def test_profile_modes_cannot_mix_with_authority_or_factory_settings(
    tmp_path: Path, changes: dict[str, JsonValue]
) -> None:
    _, document = profile_document(tmp_path)
    executor = document["executor"]
    assert isinstance(executor, dict)
    executor.update(changes)
    with pytest.raises(ValueError):
        load_pipeline_document(document, base_dir=tmp_path)


def test_cli_denial_is_clean_and_happens_before_optional_imports(tmp_path: Path) -> None:
    _, document = profile_document(tmp_path)
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(document))
    script = """import importlib.abc, sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'modal','modal_proto','torch','pandas','pyarrow','mivern_embed'}:
            raise AssertionError('unexpected import: ' + fullname)
sys.meta_path.insert(0, Block())
from mivern_forge.cli import main
raise SystemExit(main(['run', sys.argv[1], '--workspace', sys.argv[2]]))
"""
    workspace = tmp_path / "controller"
    process = subprocess.run(
        [sys.executable, "-B", "-c", script, str(path), str(workspace)],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert process.returncode == 1
    assert process.stdout == ""
    assert "--allow-modal" in process.stderr
    assert "Traceback" not in process.stderr
    assert not workspace.exists()


def test_one_yaml_cli_launch_and_reattach_preserve_exact_artifact_references(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    fixed_clock(monkeypatch, harness)
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(harness.document))
    workspace = str(harness.workspace)
    assert main(["run", str(path), "--workspace", workspace, "--allow-modal"]) == 0
    first = capsys.readouterr()
    result = json.loads(first.out)
    assert result["status"] == "succeeded"
    assert set(result["outputs"]) == {"left", "right", "merged"}
    assert main(["run", str(path), "--workspace", workspace]) == 0
    second = capsys.readouterr()
    assert json.loads(second.out) == result
    assert sum(value.submissions for value in harness.transports) == 3


def test_yamls_cannot_retain_in_process_launch_authority(tmp_path: Path) -> None:
    _, document = profile_document(tmp_path)
    pipeline = load_pipeline_document(document, base_dir=tmp_path)
    executor = pipeline.executor
    assert isinstance(executor, ConfiguredModalExecutor)
    executor.authorize_launch(pipeline)
    exported = pipeline.to_document()
    restored = load_pipeline_document(copy.deepcopy(exported), base_dir=tmp_path)
    assert isinstance(restored.executor, ConfiguredModalExecutor)
    workspace = tmp_path / "unapproved"
    with pytest.raises(ModalLiveExecutionDisabled):
        restored.run(workspace)
    assert not workspace.exists()
    assert "allow" not in json.dumps(exported)


def test_aware_yaml_timestamp_scalar_is_supported(tmp_path: Path) -> None:
    _, document = profile_document(tmp_path)
    executor = document["executor"]
    assert isinstance(executor, dict)
    path = tmp_path / "pipeline.yaml"
    text = yaml.safe_dump(document).replace(
        "'2026-10-29T12:10:00+00:00'", "2026-10-29T12:10:00+00:00"
    )
    path.write_text(text)
    assert isinstance(load_pipeline(path).executor, ConfiguredModalExecutor)


def test_cli_plan_reports_the_owned_run_id_and_run_reuses_that_preparation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    fixed_clock(monkeypatch, harness)
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(harness.document))
    workspace = str(harness.workspace)
    assert main(["plan", str(path), "--workspace", workspace, "--allow-modal"]) == 0
    planned = json.loads(capsys.readouterr().out)
    assert "reuse_preview" not in planned
    envelope = harness.transports[0].envelope
    assert envelope is not None
    assert planned["run_id"] == envelope.intent.request.action.document.run_id
    assert (
        main(
            [
                "run",
                str(path),
                "--workspace",
                workspace,
                "--allow-modal",
                "--run-id",
                planned["run_id"],
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["run_id"] == planned["run_id"]
    assert sum(value.submissions for value in harness.transports) == 3
