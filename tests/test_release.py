"""Build and verify release bundles through the Python and CLI entry points."""

from __future__ import annotations

import gzip
import hashlib
import json
import sqlite3
import string
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from remote_fakes import install_fake_location
from test_remote_steps import Project

from mivern_forge import ReleaseBundle, Workspace
from mivern_forge import release as release_module
from mivern_forge.cli import main
from mivern_forge.compute import targets
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, Licence
from mivern_forge.pipeline.state import ControllerBusy, StateStore, controller_lock
from mivern_forge.release import (
    ReleaseFile,
    check_folder_entries,
    scan_release,
    verify_bundle_payload,
)
from mivern_forge.release_card import (
    HubSource,
    LocalSource,
    ReleaseType,
    _edit_front,
    card_metadata,
    licence_findings,
    make_finding,
    read_user_card,
    render_card,
)

_SOURCE = """
from mivern_forge import Evaluation, FileExport, Metric, Score
from mivern_forge.adapters.base import ModelExport, current_task_context

def rows() -> FileExport:
    path = current_task_context().workdir / "rows.txt"
    path.write_text("example")
    return FileExport(path)

def train(data: FileExport) -> ModelExport:
    return model(data.path.read_text())

def model(content: str = "remote") -> ModelExport:
    root = current_task_context().workdir / "model"
    root.mkdir()
    (root / "weights.bin").write_text(content)
    (root / "README.md").write_text("Original card")
    (root / ".gitattributes").touch()
    (root / ".gitignore").touch()
    (root / "nested").mkdir()
    (root / "nested/.gitignore").touch()
    return ModelExport(root)

def evaluate(model: ModelExport, data: FileExport) -> Evaluation:
    assert model.path.is_dir()
    assert data.path.is_file()
    score = Score(Metric("accuracy", "1", True), 0.5, evaluated=4, expected=5, reason="Missing row | <&")
    return Evaluation(benchmark="data", settings={"batch": 4}, scores=[score])

def evaluate_pair(model: ModelExport, other: ModelExport, data: FileExport) -> Evaluation:
    assert other.path.is_dir()
    return evaluate(model, data)
"""

_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: release-test
steps:
  rows:
    operation: {python: "./steps.py:rows"}
    cache: reuse
    replay_safe: true
  train:
    operation: {python: "./steps.py:train"}
    inputs: {data: "step://rows/result"}
    cache: reuse
    replay_safe: true
  other:
    operation: {python: "./steps.py:model"}
    inputs: {content: "other weights"}
  scores:
    operation: {python: "./steps.py:evaluate"}
    inputs: {model: "step://train/result", data: "step://rows/result"}
  wrong:
    operation: {python: "./steps.py:evaluate"}
    inputs: {model: "step://other/result", data: "step://rows/result"}
  pair:
    operation: {python: "./steps.py:evaluate_pair"}
    inputs: {model: "step://train/result", other: "step://other/result", data: "step://rows/result"}
"""


def _card(root: Path, front: str = "license: apache-2.0") -> Path:
    path = root / "card.md"
    path.write_text(f"---\n{front}\n---\n# My release\n", encoding="utf-8")
    return path


def _hub_source(kind: ReleaseType, name: str) -> HubSource:
    return HubSource(
        type=kind,
        repo_id=name,
        revision="a" * 40,
        licence=Licence(expression="mit", scope=kind),
        license_name=None,
        license_link=None,
    )


def _run(root: Path, run: str) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mivern_forge",
            "run",
            "pipeline.yaml",
            "--workspace",
            "runs",
            "--run-id",
            run,
        ],
        cwd=root,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)


@pytest.fixture
def workspace(tmp_path: Path) -> Workspace:
    (tmp_path / "steps.py").write_text(_SOURCE)
    (tmp_path / "pipeline.yaml").write_text(_PIPELINE)
    _run(tmp_path, "first")
    _run(tmp_path, "second")
    return Workspace(tmp_path / "runs")


def test_model_bundle_with_reused_source_and_partial_evaluation(
    workspace: Workspace, tmp_path: Path
) -> None:
    run = workspace.run("second")
    assert run.steps["train"].result is not None and run.steps["train"].result.origin_id is not None
    card = _card(tmp_path)
    release = workspace.release("second", model="train", evaluation="scores", card=card)
    assert release == workspace.release("second", model="train", evaluation="scores", card=card)
    assert release == workspace.open_release(release.id[:12])
    assert workspace.releases() == (release,)
    folder = tmp_path / "runs" / "releases" / release.id
    assert sorted(item.name for item in folder.iterdir()) == ["README.md", "release.json"]
    result = run.steps["train"].result
    rows = run.steps["rows"].result
    assert rows is not None
    body = release.body
    assert body.source.run_id == "second"
    assert body.source.artifact_id == result.outputs["result"].artifact_id
    assert body.source.result_key == result.task_key
    assert body.card.input_sha256 == hashlib.sha256(card.read_bytes()).hexdigest()
    assert body.card.generator_version == 1
    assert body.selection.mode == "all"
    assert [item.path for item in body.payload] == ["weights.bin"]
    assert (
        body.payload[0].git_blob_id
        == hashlib.sha1(b"blob 7\0example", usedforsecurity=False).hexdigest()
    )
    assert body.payload[0].sha256 == hashlib.sha256(b"example").hexdigest()
    assert {item.path for item in body.left_out} == {
        ".gitattributes",
        ".gitignore",
        "README.md",
        "nested/.gitignore",
    }
    assert [item.rule for item in body.findings] == ["licence-unknown"]
    assert "Step 'rows' (output 'result')" in body.findings[0].message
    assert body.evaluation is not None
    assert body.evaluation.scores[0].evaluated == 4
    assert body.evaluation.settings == {"batch": 4}
    readme = (folder / "README.md").read_text()
    assert "model-index" not in readme
    assert "| accuracy | 1 | all | 0.5 | 4 | 5 | Missing row \\| &lt;&amp; |" in readme
    assert release.id in readme
    assert body.evaluation.benchmark_sha256 in readme
    assert "second" not in readme and body.source.code_sha256 not in readme
    assert hashlib.sha256(readme.encode()).hexdigest() == release.readme_sha256


@pytest.mark.parametrize("step", ["wrong", "pair"])
def test_evaluation_requires_exactly_the_released_model(
    workspace: Workspace, tmp_path: Path, step: str
) -> None:
    with pytest.raises(ValueError, match="exactly one model input"):
        workspace.release("first", model="train", evaluation=step, card=_card(tmp_path))


def test_release_selection_and_cli(
    workspace: Workspace, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "runs"
    card = _card(tmp_path, "license: other")
    args = ["--workspace", str(path)]
    assert main(["release", "first", "--dataset", "rows", "--card", str(card), *args]) == 0
    assert "Release " in capsys.readouterr().out
    assert main(["releases", "--json", *args]) == 0
    [raw] = json.loads(capsys.readouterr().out)
    assert raw.pop("publishes") == []
    release = ReleaseBundle.model_validate(raw)
    assert release.body.type == "dataset"
    assert [item.path for item in release.body.payload] == ["rows.txt"]
    assert [item.rule for item in release.body.findings] == ["licence-missing"]
    only = workspace.release("first", dataset="rows", card=card, card_only=True)
    assert only.body.selection.mode == "card"
    assert only.body.payload == ()
    include = workspace.release("first", dataset="rows", card=card, include=["*.txt"])
    assert [item.path for item in include.body.payload] == ["rows.txt"]
    assert len({include.id, only.id, release.id}) == 3
    with pytest.raises(ValueError, match="No release payload matched.*missing"):
        workspace.release("first", dataset="rows", card=card, include=["*.txt", "missing*"])


@pytest.mark.parametrize(
    ("file", "message"),
    [
        ("release.json", "body digest mismatch"),
        ("README.md", "README.md digest mismatch"),
        ("weights.bin", "payload digest/size mismatch"),
    ],
)
def test_open_refuses_changed_bundle_files(
    workspace: Workspace, tmp_path: Path, file: str, message: str
) -> None:
    release = workspace.release("first", model="train", card=_card(tmp_path))
    if file == "weights.bin":
        result = workspace.run("first").steps["train"].result
        assert result is not None
        path = tmp_path / "runs" / "artifacts" / result.outputs["result"].path / "payload" / file
        path.chmod(0o600)
        path.write_bytes(b"changed")
    else:
        path = tmp_path / "runs" / "releases" / release.id / file
        if file == "release.json":
            path.write_bytes(path.read_bytes().replace(b'"run_id":"first"', b'"run_id":"other"'))
        else:
            path.write_bytes(b"changed")
    with pytest.raises(ValueError, match=message):
        workspace.open_release(release.id)


def test_release_requires_completed_run_and_step(workspace: Workspace, tmp_path: Path) -> None:
    card = _card(tmp_path)
    with closing(sqlite3.connect(tmp_path / "runs" / "control.sqlite")) as db, db:
        db.execute("UPDATE runs SET status = 'running' WHERE run_id = 'first'")
        db.execute("UPDATE tasks SET status = 'pending' WHERE run_id = 'second' AND name = 'train'")
    with pytest.raises(ValueError, match="must have succeeded"):
        workspace.release("first", model="train", card=card)
    with pytest.raises(ValueError, match="no successful accepted result"):
        workspace.release("second", model="train", card=card)


def test_folder_entry_limit_counts_subfolders() -> None:
    check_folder_entries(f"weights/{index}/file" for index in range(10_000))
    with pytest.raises(ValueError, match="Folder 'weights'.*10,000 entries"):
        check_folder_entries(f"weights/{index}/file" for index in range(10_001))
    with pytest.raises(ValueError, match="both a file and a folder"):
        check_folder_entries(("README.md", "README.md/data"))


def test_finding_id_binds_version_position_and_each_file_digest() -> None:
    expected = make_finding(
        "not-scanned", rules_version="1", paths={"a": "0" * 64, "b": "1" * 64}, message="One"
    )
    for version, paths, position in (
        ("2", expected.paths, None),
        ("1", expected.paths | {"a": "2" * 64}, None),
        ("1", expected.paths | {"b": "2" * 64}, None),
        ("1", expected.paths, "another position"),
    ):
        assert (
            expected.id
            != make_finding(
                expected.rule,
                rules_version=version,
                paths=paths,
                position=position,
                message="Changed",
            ).id
        )
    assert (
        expected.id
        == make_finding(
            expected.rule,
            rules_version="1",
            paths={"b": "1" * 64, "a": "0" * 64},
            message="Changed",
        ).id
    )


def test_release_copies_a_remote_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = Project(tmp_path)
    try:
        install_fake_location(monkeypatch)
        monkeypatch.setattr(targets, "open_profile", project.open_profile)
        (project.root / "steps.py").write_text(_SOURCE)
        project.pipeline(train={"operation": "model", "compute": {"max_duration": 60}})
        assert main(project.command("one")) == 0
        card = _card(tmp_path)
        workspace = Workspace(project.workspace)
        with pytest.raises(ValueError, match="--profile FILE --allow-modal"):
            workspace.release("one", model="train", card=card)
        release = workspace.release(
            "one", model="train", card=card, profile=project.root / "profile.yaml", allow_modal=True
        )
        assert [file.path for file in release.body.payload] == ["weights.bin"]
        copy = (
            project.workspace / "artifacts" / "copies" / release.body.source.artifact_id / "payload"
        )
        assert (copy / "weights.bin").read_text() == "remote"
        assert workspace.open_release(release.id) == release
    finally:
        project.close()


def test_release_reused_model_after_its_first_input_was_deleted(
    workspace: Workspace, tmp_path: Path
) -> None:
    rows = workspace.run("first").steps["rows"].result
    assert rows is not None
    payload = tmp_path / "runs" / "artifacts" / rows.outputs["result"].path / "payload"
    payload.chmod(0o700)
    (payload / "rows.txt").unlink()
    _run(tmp_path, "third")
    reused = workspace.run("third").steps["train"].result
    assert reused is not None and reused.origin_id is not None
    assert workspace.run("first").status == "invalid"
    for run in ("first", "second", "third"):
        bundle = workspace.release(run, model="train", card=_card(tmp_path))
        assert "Step 'rows'" in bundle.body.findings[0].message
    with pytest.raises(ValueError, match="no successful accepted result"):
        workspace.release("first", dataset="rows", card=_card(tmp_path))


def test_legacy_input_missing_manifest_names_the_origin(
    workspace: Workspace, tmp_path: Path
) -> None:
    rows = workspace.run("first").steps["rows"].result
    assert rows is not None
    folder = tmp_path / "runs" / "artifacts" / rows.outputs["result"].path
    folder.chmod(0o700)
    (folder / "artifact.json").unlink()
    with closing(sqlite3.connect(tmp_path / "runs" / "control.sqlite")) as db, db:
        db.execute(
            "UPDATE attempts SET inputs_json = NULL WHERE attempt_id = ?", (rows.attempt_id,)
        )
    with pytest.raises(ValueError, match="manifest for the artifact of step 'rows' in run 'first'"):
        workspace.release("second", model="train", card=_card(tmp_path))


def test_cli_checks_folder_limit(
    workspace: Workspace,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(release_module, "MAX_FOLDER_ENTRIES", 1)
    assert (
        main(
            [
                "release",
                "first",
                "--model",
                "train",
                "--card",
                str(_card(tmp_path)),
                "--workspace",
                str(tmp_path / "runs"),
            ]
        )
        == 1
    )
    assert "exceeds the Hub limit of 1 entries" in capsys.readouterr().err
    assert workspace.releases() == ()


def test_payload_rejects_changed_artifact_or_file_list(
    workspace: Workspace, tmp_path: Path
) -> None:
    bundle = workspace.release("first", model="train", card=_card(tmp_path))
    state = StateStore(tmp_path / "runs")
    alternate = workspace.run("first").steps["other"].result
    assert alternate is not None
    other = bundle.body.source.model_copy(
        update={"artifact_id": alternate.outputs["result"].artifact_id}
    )
    mismatched = (
        (bundle.body.model_copy(update={"source": other}), "accepted result"),
        (bundle.body.model_copy(update={"payload": ()}), "artifact manifest"),
    )
    for body, message in mismatched:
        with pytest.raises(ValueError, match=message):
            verify_bundle_payload(workspace, state, bundle.model_copy(update={"body": body}))


def test_release_requires_manifest_lineage_and_producer(
    workspace: Workspace, tmp_path: Path
) -> None:
    train = workspace.run("first").steps["train"].result
    other = workspace.run("first").steps["other"].result
    assert train is not None and other is not None
    with closing(sqlite3.connect(tmp_path / "runs" / "control.sqlite")) as db, db:
        inputs = {
            "data": {
                "artifact": other.outputs["result"].model_dump(),
                "location_id": None,
                "result_id": other.result_id,
            }
        }
        db.execute(
            "UPDATE attempts SET inputs_json = ? WHERE attempt_id = ?",
            (json.dumps(inputs), train.attempt_id),
        )
    card = _card(tmp_path)
    with pytest.raises(ValueError, match="accepted input lineage"):
        workspace.release("first", model="train", card=card)
    with closing(sqlite3.connect(tmp_path / "runs" / "control.sqlite")) as db, db:
        db.execute(
            "UPDATE results SET task_key = ? WHERE result_id = ?", ("9" * 64, train.result_id)
        )
    with pytest.raises(ValueError, match="another producer"):
        workspace.release("first", model="train", card=card)


def test_release_records_the_executed_git_state(workspace: Workspace, tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "runs" / "control.sqlite")) as db, db:
        for run, commit, dirty in (("first", "a" * 40, True), ("second", "b" * 40, False)):
            details = {"git": {"commit": commit, "branch": "fixture", "dirty": dirty}}
            db.execute(
                "UPDATE run_details SET details_json = ? WHERE run_id = ?",
                (json.dumps(details), run),
            )
    bundle = workspace.release("second", model="train", card=_card(tmp_path))
    assert bundle.body.source.git_commit == "a" * 40
    assert bundle.body.source.git_dirty is True


def test_release_validates_the_evaluation_contract(workspace: Workspace, tmp_path: Path) -> None:
    result = workspace.run("first").steps["scores"].result
    assert result is not None
    ref = result.outputs["result"]
    folder = tmp_path / "runs" / "artifacts" / ref.path
    path = folder / "artifact.json"
    manifest = ArtifactManifest.model_validate_json(path.read_bytes())
    invalid = manifest.model_copy(
        update={
            "payloads": (manifest.payloads[0].model_copy(update={"media_type": "text/plain"}),),
        }
    ).encode()
    path.chmod(0o600)
    path.write_bytes(invalid)
    checksum = hashlib.sha256(invalid).hexdigest()
    changed = ArtifactRef(
        **{**ref.model_dump(), "artifact_id": checksum, "manifest_sha256": checksum}
    )
    with closing(sqlite3.connect(tmp_path / "runs" / "control.sqlite")) as db, db:
        db.execute(
            "UPDATE results SET outputs_json = ? WHERE result_id = ?",
            (json.dumps({"result": changed.model_dump()}), result.result_id),
        )
    with pytest.raises(ValueError, match="evaluation.json with application/json"):
        workspace.release("first", model="train", card=_card(tmp_path), evaluation="scores")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("---\nlicense: mit\n", "closing ---"),
        ("---\nlicense: mit\nlicense: apache-2.0\n---\n", "Duplicate release card key 'license'"),
        ("---\n{license: mit}\n---\n", "block mapping"),
        ("---\ntitle: {{ name }}\n---\n", "not valid YAML"),
        ("---\nlicense: mit\n---\n- Forge release `" + "a" * 64 + "`\n", "finished release card"),
    ],
)
def test_bad_user_cards_are_refused(tmp_path: Path, text: str, message: str) -> None:
    path = tmp_path / "card.md"
    path.write_text(text)
    with pytest.raises(ValueError, match=message):
        read_user_card(path)


def test_workspace_lock_and_changed_render(
    workspace: Workspace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    card = _card(tmp_path)
    with controller_lock(tmp_path / "runs"), pytest.raises(ControllerBusy):
        workspace.release("first", model="train", card=card)
    original = render_card
    workspace.release("first", model="train", card=card)

    def render(*args: object, **kwargs: object) -> bytes:
        from typing import Any, cast

        return cast(Any, original)(*args, **kwargs) + b"Changed render\n"  # type: ignore[no-any-return]

    monkeypatch.setattr(release_module, "render_card", render)
    with pytest.raises(ValueError, match="differs from this render"):
        workspace.release("first", model="train", card=card)


def test_ambiguous_prefix_and_damaged_catalog(
    workspace: Workspace, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    good = workspace.release("first", model="train", card=_card(tmp_path))
    root = tmp_path / "runs" / "releases"
    damaged_id = good.id[0] + ("0" if good.id[1] != "0" else "1") * 63
    bad = root / damaged_id
    bad.mkdir()
    with pytest.raises(ValueError, match="ambiguous"):
        workspace.open_release(good.id[0])
    with pytest.raises(ValueError, match="Restore the saved bundle"):
        workspace.releases()
    assert main(["releases", "--json", "--workspace", str(tmp_path / "runs")]) == 1
    out = capsys.readouterr()
    assert [entry["sha256"] for entry in json.loads(out.out)] == [good.id]
    assert damaged_id in out.err and "run forge release again" in out.err


def test_release_folder_must_not_be_a_symlink(workspace: Workspace, tmp_path: Path) -> None:
    bundle = workspace.release("first", model="train", card=_card(tmp_path))
    directory = tmp_path / "runs" / "releases" / bundle.id
    moved = directory.rename(tmp_path / bundle.id)
    directory.symlink_to(moved, target_is_directory=True)
    with pytest.raises(ValueError, match="directory must not be a symlink"):
        workspace.open_release(bundle.id)
    moved.rename(tmp_path / "elsewhere")
    with pytest.raises(ValueError, match="directory must not be a symlink"):
        workspace.release("first", model="train", card=_card(tmp_path))


def test_release_scans_payload_card_and_names(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    token = "hf" + "_" + string.ascii_letters[:34]
    folder = tmp_path / "content"
    folder.mkdir()
    (folder / "one.json").write_text(json.dumps({"key": token}))
    (folder / f"{token}.txt").write_text("name")
    (folder / "excluded" / "nested").mkdir(parents=True)
    (folder / "excluded" / "nested" / (token + ".skip")).write_text("excluded")
    pq.write_table(pa.table({"note": [token]}), folder / "two.parquet", compression="zstd")
    for name in ("a.gz", "b.gz"):
        (folder / name).write_bytes(gzip.compress(b"example"))
    steps = """
from pathlib import Path
from shutil import copytree
from mivern_forge import DirectoryExport
from mivern_forge.adapters.base import current_task_context

def files() -> DirectoryExport:
    root = current_task_context().workdir / "copy"
    copytree(Path(__file__).with_name("content"), root)
    return DirectoryExport(root)
"""
    (tmp_path / "steps.py").write_text(steps)
    (tmp_path / "pipeline.yaml").write_text("""
apiVersion: mivern.forge/v1
kind: Pipeline
name: release-secrets
steps:
  files:
    operation: {python: "./steps.py:files"}
""")
    _run(tmp_path, "first")
    card = _card(tmp_path, f"license: mit\ninfo: {token}")
    workspace = Workspace(tmp_path / "runs")
    args = ["--workspace", str(tmp_path / "runs")]
    include = ("*.json", "*.parquet", "*.gz", "*.txt")
    bundle = workspace.release("first", dataset="files", card=card, include=include)
    # Build two releases with the same payload names and bytes but different cards.
    card.write_text(card.read_text() + "\nRevised description.\n")
    second = workspace.release("first", dataset="files", card=card, include=include)
    one = next(f for f in bundle.body.findings if "one.json" in f.paths)
    assert one.id in {f.id for f in second.body.findings}
    (folder / "one.json").write_text(json.dumps({"key": token, "extra": True}))
    _run(tmp_path, "second")
    includes = tuple(flag for glob in include for flag in ("--include", glob))
    assert (
        main(["release", "second", "--dataset", "files", "--card", str(card), *includes, *args])
        == 0
    )
    result = capsys.readouterr()
    assert token not in result.out + result.err and "Card " in result.out
    third = next(b for b in workspace.releases() if b.body.source.run_id == "second")
    assert one.id not in {f.id for f in third.body.findings}
    groups = [f for f in third.body.findings if f.rule == "not-scanned"]
    assert len(groups) == 1 and groups[0].paths.keys() == {"a.gz", "b.gz"}
    findings = [f for f in third.body.findings if f.rule == "hugging-face-token"]
    assert all(f.message.count("looks like") == 1 for f in findings)
    assert len(findings) == 4
    readme = (tmp_path / "runs" / "releases" / third.id / "README.md").read_bytes()
    scanned = readme.replace(f"- Forge release `{third.id}`\n".encode(), b"")
    assert scanned != readme
    assert [f.paths["README.md"] for f in findings if "README.md" in f.paths] == [
        hashlib.sha256(scanned).hexdigest()
    ]
    assert any("two.parquet" in f.paths for f in findings)
    assert any("[secret]" in key for f in findings for key in f.paths)
    assert token not in "".join(f.model_dump_json() for f in third.body.findings)
    assert main(["releases", "--json", *args]) == 0
    display = capsys.readouterr().out
    assert token not in display and "[secret].skip" in display


@pytest.mark.parametrize(
    ("suffix", "content"), [(".txt", b"name"), (".gz", gzip.compress(b"example", mtime=0))]
)
def test_finding_id_uses_the_real_path(tmp_path: Path, suffix: str, content: bytes) -> None:
    found = []
    for letters in (string.ascii_letters[:34], string.ascii_letters[10:44]):
        name = "hf" + "_" + letters + suffix
        (tmp_path / name).write_bytes(content)
        file = ReleaseFile(
            path=name,
            size_bytes=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
            git_blob_id="0" * 40,
        )
        found.append(scan_release(tmp_path, (file,), b"# Card\n"))
    assert [f.paths for f in found[0]] == [f.paths for f in found[1]]
    assert not {f.id for f in found[0]} & {f.id for f in found[1]}


@pytest.mark.parametrize(
    "front",
    [
        "other: &d [own/data]\ndatasets: *d",
        "other: &d own/data\ndatasets:\n- a/b\n- *d",
    ],
)
def test_card_edit_refuses_a_yaml_alias(tmp_path: Path, front: str) -> None:
    card = read_user_card(_card(tmp_path, front))
    with pytest.raises(ValueError, match="cannot edit datasets with a YAML alias"):
        card_metadata(card, (_hub_source("dataset", "a/data"),), release_type="model")


def test_card_edit_refuses_a_change_to_another_key() -> None:
    with pytest.raises(ValueError, match="changed other front matter keys"):
        _edit_front("title: |\n  text", {"datasets": ["a/data"]}, "\n")


@pytest.mark.parametrize(
    ("front", "datasets"),
    [
        ("datasets:\nlanguage: [en]", ["a/data"]),
        ("datasets: null\nbase_model: ~\nlanguage: [en]", ["a/data"]),
        ("base_model:\nlanguage: [en]\ndatasets: |\n  own/data", ["own/data", "a/data"]),
        ("datasets: >\n  own/data\n\nlanguage: [en]", ["own/data", "a/data"]),
        ("~: note\nlanguage: [en]", ["a/data"]),
        ("datasets:\n- own/data  # mine\n# next\nlanguage: [en]", ["own/data", "a/data"]),
    ],
)
def test_model_card_edits_keep_valid_front_matter(
    tmp_path: Path, front: str, datasets: list[str]
) -> None:
    card = read_user_card(_card(tmp_path, front))
    sources = (_hub_source("model", "a/first"), _hub_source("dataset", "a/data"))
    edited, _ = card_metadata(card, sources, release_type="model")
    opening, content, rest = edited.split("---\n")
    assert (opening, rest) == ("", "")
    values = yaml.safe_load(content)
    values.pop(None, None)
    assert values == {
        "base_model": "a/first",
        "datasets": datasets,
        "language": ["en"],
    }


@pytest.mark.parametrize(
    "front", ["license: null", "license: ~", "license:", "license: other\nlicense_name: null"]
)
def test_empty_licence_counts_as_missing(tmp_path: Path, front: str) -> None:
    card = read_user_card(_card(tmp_path, front))
    assert [f.rule for f in licence_findings(card.licence, (), ())] == ["licence-missing"]


def test_dataset_card_does_not_choose_a_base_or_extend_datasets(tmp_path: Path) -> None:
    card = read_user_card(_card(tmp_path, "license: unknown\ndatasets: [owner/dataset]"))
    sources = (
        HubSource(
            type="model",
            repo_id="a/first",
            revision="a" * 40,
            licence=Licence(expression="mit", scope="model"),
            license_name=None,
            license_link=None,
        ),
        HubSource(
            type="model",
            repo_id="a/second",
            revision="b" * 40,
            licence=Licence(expression="MIT", scope="model"),
            license_name=None,
            license_link=None,
        ),
        HubSource(
            type="dataset",
            repo_id="a/data",
            revision="c" * 40,
            licence=Licence(expression="CC-BY-ND-4.0", scope="dataset"),
            license_name=None,
            license_link=None,
        ),
    )
    front, bases = card_metadata(card, sources, release_type="dataset")
    readme = render_card(
        card,
        front,
        release_type="dataset",
        release_id=None,
        forge_version="0.1",
        sources=sources,
        bases=bases,
        benchmark=None,
        scores=(),
    ).decode()
    assert "datasets: [owner/dataset]\n" in readme and "base_model:" not in readme
    assert "Source model `a/first`" in readme and "Source model `a/second`" in readme
    assert "Source dataset `a/data`" in readme
    assert {f.rule for f in licence_findings(card.licence, sources, bases)} == {
        "licence-unknown",
        "licence-restricted",
    }


def test_licence_finding_identity_excludes_display_names(tmp_path: Path) -> None:
    card = read_user_card(_card(tmp_path))
    origin = LocalSource(artifact_id="a" * 64, run_id="first", step="rows", output="result")
    rename = origin.model_copy(update={"step": "other", "run_id": "second"})
    replacement = origin.model_copy(update={"artifact_id": "b" * 64})
    [original, renamed, replaced] = [
        licence_findings(card.licence, (source,), ())[0] for source in (origin, rename, replacement)
    ]
    assert renamed.id == original.id and renamed.message != original.message
    assert replaced.id != original.id
    new_card = read_user_card(_card(tmp_path, "license: mit"))
    [redacted] = licence_findings(new_card.licence, (origin,), ())
    assert redacted.id != original.id


def test_missing_card_and_wrong_output_have_next_steps(
    workspace: Workspace, tmp_path: Path
) -> None:
    with pytest.raises(ValueError, match="Pass the original Markdown file with --card"):
        workspace.release("first", model="train", card=tmp_path / "absent.md")
    with pytest.raises(ValueError, match=r"result \(file\).*Choose a step"):
        workspace.release("first", model="rows", card=_card(tmp_path))


def test_deleted_evaluation_volume_names_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = Project(tmp_path)
    try:
        install_fake_location(monkeypatch)
        monkeypatch.setattr(targets, "open_profile", project.open_profile)
        (project.root / "steps.py").write_text(_SOURCE)
        project.pipeline(
            rows={"operation": "rows"},
            train={"operation": "train", "inputs": {"data": "step://rows/result"}},
            scores={
                "operation": "evaluate",
                "inputs": {"model": "step://train/result", "data": "step://rows/result"},
                "compute": {"max_duration": 60},
            },
        )
        assert main(project.command("one")) == 0
        (project.provider.root / "volume-id").write_text("vo-replaced")
        with pytest.raises(
            ValueError, match="Release without --evaluation, or run the evaluation again"
        ):
            Workspace(project.workspace).release(
                "one",
                model="train",
                evaluation="scores",
                card=_card(tmp_path),
                profile=project.root / "profile.yaml",
                allow_modal=True,
            )
    finally:
        project.close()
