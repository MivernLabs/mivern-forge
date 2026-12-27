"""``forge prune``, ``compare`` and ``release`` on files in R2, against loopback servers.

The fake provider runs the steps. Their files and the saved location then move to the stand-in for
R2, because these commands see only what an attempt left behind.
"""

from __future__ import annotations

import json
import shlex
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from functools import partial
from pathlib import Path
from typing import Any

import pytest
import r2_standin
import yaml
from r2_standin import KEY_ID, SECRET, Fault, R2StandIn, Stored
from remote_fakes import FakeFiles
from test_checkpoints import _TRAINER, saves
from test_r2_worker import LOCATION, r2  # noqa: F401 - a fixture
from test_remote_steps import Project, project, remote  # noqa: F401 - a fixture
from vast_standin import KEY, VastStandIn, serve_vast

from mivern_forge import PrunePreview, Workspace
from mivern_forge.cli import main
from mivern_forge.compute import copies, provider_rules, targets
from mivern_forge.compute.checkpoints import MANIFEST
from mivern_forge.compute.profile import ComputeProfile, ModalProfile
from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.r2_credentials import ACCESS_KEY_ID_ENV, SECRET_ACCESS_KEY_ENV
from mivern_forge.compute.r2_objects import R2Bucket
from mivern_forge.compute.remote import RemoteTarget
from mivern_forge.compute.vast_client import VastClient
from mivern_forge.compute.vast_job import bundle_path, error_path
from mivern_forge.compute.vast_worker import live_folder

pytest.importorskip("boto3")

_STEPS = (
    _TRAINER
    + """

from mivern_forge import Evaluation, Metric, Score
from mivern_forge.adapters.base import ModelExport, current_task_context


def model() -> ModelExport:
    root = current_task_context().workdir / "model"
    root.mkdir()
    (root / "weights.bin").write_text("weights from R2")
    return ModelExport(root)


def evaluate(model: ModelExport) -> Evaluation:
    score = Score(Metric("accuracy", "1", True), 0.5, evaluated=4, expected=4)
    return Evaluation(benchmark="model", settings={"batch": 4}, scores=[score])
"""
)
PLACE = f"R2 bucket {LOCATION.bucket}/{LOCATION.root}"


class Lab:
    """A workspace with finished runs, whose files are in R2 or on the fake Modal provider."""

    def __init__(
        self, steps: Project, storage: R2StandIn, capsys: pytest.CaptureFixture[str]
    ) -> None:
        self.project, self.r2, self._capsys = steps, storage, capsys
        self.modal = steps.root / "profile.yaml"
        self.vast = steps.root / "vast.yaml"
        self.card = steps.root / "card.md"
        self.card.write_text("---\nlicense: apache-2.0\n---\n# My release\n")
        self.said: list[str] = []
        self.profile()
        (steps.root / "steps.py").write_text(_STEPS)

    def profile(self, **changes: object) -> None:
        storage = {"kind": "r2", **LOCATION.model_dump(), **changes}
        limits = {"max_price_per_hour": 0.15, "max_price_per_gb": 0.02}
        image = "registry.example/worker@sha256:" + "a" * 64
        profile = {"provider": "vast", **limits, "storage": storage, "image": image}
        self.vast.write_text(yaml.safe_dump(profile))

    def forge(self, *arguments: str, code: int = 0) -> str:
        self._capsys.readouterr()
        found = main([*arguments, "--workspace", str(self.project.workspace)])
        out, err = self._capsys.readouterr()
        self.said.append(out + err)
        assert found == code, f"exit code {found}\n{out}\n{err}"
        return out + err

    def in_r2(self, *arguments: str, code: int = 0) -> str:
        return self.forge(*arguments, "--profile", str(self.vast), "--allow-vast", code=code)

    def on_modal(self, *arguments: str, code: int = 0) -> str:
        return self.forge(*arguments, "--profile", str(self.modal), "--allow-modal", code=code)

    def preview(self) -> dict[str, Any]:
        shown: dict[str, Any] = json.loads(self.in_r2("prune", "--json"))
        return shown

    def train(self, run_id: str, *, fails: bool = False) -> None:
        """Run a step that saves two checkpoints. A retry of one that fails succeeds at once."""
        folder = self.project.shared / run_id
        folder.mkdir()
        starts = [[*saves("a", "b"), *(["fail"] if fails else [])], []]
        script = {"store": str(self.project.provider.root / "volume"), "starts": starts}
        (folder / "script.json").write_text(json.dumps(script))
        self.project.pipeline("train", fit=remote("train", inputs={"folder": str(folder)}))
        self._run(run_id, "train", code=int(fails))

    def evaluate(self, run_id: str) -> None:
        """Run a step that makes a model and a step that scores something."""
        score = remote("evaluate", inputs={"model": "step://model/result"})
        self.project.pipeline("scores", model=remote("model"), evaluate=score)
        self._run(run_id, "scores")

    def _run(self, run_id: str, name: str, code: int = 0) -> None:
        self.forge_without_workspace(self.project.command(run_id, name=name), code)

    def forge_without_workspace(self, command: list[str], code: int = 0) -> str:
        self._capsys.readouterr()
        found = main(command)
        out, err = self._capsys.readouterr()
        self.said.append(out + err)
        assert found == code, out + err
        return out + err

    def move_to_r2(self) -> None:
        """Move every file of the fake provider, and the location that the state names."""
        volume = self.project.provider.root / "volume"
        for path in sorted(volume.rglob("*")):
            if path.is_file():
                self.put(path.relative_to(volume).as_posix(), path.read_bytes())
                path.unlink()
        identity = json.dumps(LOCATION.model_dump(), sort_keys=True)
        with closing(sqlite3.connect(self.project.workspace / "control.sqlite")) as db, db:
            db.execute(
                "UPDATE locations SET kind=?, identity_json=? WHERE kind=?",
                (R2Location.kind, identity, FakeFiles.kind),
            )

    def put(self, path: str, content: bytes, *, root: str = "training/") -> None:
        self.r2.objects[f"{root}{path}"] = Stored(content, '"0"', {})

    def attempt(self, run_id: str) -> str:
        return self.project.attempts("fit", run_id)[-1].attempt_id

    def checkpoints(self, run_id: str) -> set[str]:
        folder = f"training/attempts/{self.attempt(run_id)}/gen-"
        return {key for key in self.r2.objects if key.startswith(folder) and "/checkpoints/" in key}

    def key(self, part: str) -> str:
        """Return the one object whose key has this part."""
        (key,) = [key for key in self.r2.objects if part in key]
        return key

    def damage(self, key: str) -> None:
        """Change an object and keep its size."""
        stored = self.r2.objects[key]
        self.r2.objects[key] = Stored(b"?" * len(stored.data), stored.etag, stored.metadata)


@pytest.fixture
def vast() -> Iterator[VastStandIn]:
    with serve_vast() as server:
        yield server


@pytest.fixture
def lab(
    project: Project,  # noqa: F811 - a fixture
    r2: R2StandIn,  # noqa: F811 - a fixture
    vast: VastStandIn,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> Iterator[Lab]:
    def open_profile(profile: ComputeProfile) -> RemoteTarget:
        if isinstance(profile, ModalProfile):
            return project.open_profile(profile)
        return provider_rules.require_provider_rules(profile.provider).open_target(profile)

    monkeypatch.setattr(targets, "open_profile", open_profile)
    client = partial(VastClient, endpoint=vast.endpoint)
    monkeypatch.setattr(provider_rules, "VastClient", client)
    monkeypatch.setattr(copies, "RETRY_WAITS", (0, 0))
    # How long a last upload can take.
    monkeypatch.setattr(R2Location, "settle_seconds", 0.1)
    monkeypatch.setenv("VAST_API_KEY", KEY)
    monkeypatch.setenv(ACCESS_KEY_ID_ENV, KEY_ID)
    monkeypatch.setenv(SECRET_ACCESS_KEY_ENV, SECRET)
    lab = Lab(project, r2, capsys)
    yield lab
    assert vast.requests == [], "A command that only reads saved files asked Vast.ai"
    saved = b"".join(path.read_bytes() for path in project.workspace.rglob("*") if path.is_file())
    said = "".join(lab.said).encode()
    for secret in (KEY, KEY_ID, SECRET, "X-Amz-", "private-response-text"):
        assert secret.encode() not in said, "An output has a key"
        assert secret.encode() not in saved, "A saved file has a key"


# forge prune


def test_prune_deletes_exactly_the_checkpoints_of_a_finished_step(lab: Lab) -> None:
    lab.train("one")
    lab.train("failed", fails=True)
    lab.move_to_r2()
    # Objects of somebody else in the same bucket.
    for found in lab.checkpoints("one"):
        path = found.removeprefix("training/")
        lab.put(path, b"not ours", root="")
        lab.put(path, b"not ours", root="training2/")
    gone, before = lab.checkpoints("one"), dict(lab.r2.objects)
    lab.r2.requests.clear()

    unseen = lab.forge("prune")
    runs = "These runs can have files to delete there: one, failed."
    assert f"Forge did not look at the {PLACE}. {runs}" in unseen
    assert "There is nothing to delete." in unseen and lab.r2.requests == []
    (line,) = [line for line in unseen.splitlines() if "--profile FILE" in line]
    command = [str(lab.vast) if part == "FILE" else part for part in shlex.split(line)]
    assert command[-1] == "--allow-vast"
    listed = lab.forge_without_workspace(command[1:])
    assert listed.count("delete\tone\tfit\tcheckpoints\t") == 2 and PLACE in listed
    assert f"--profile {lab.vast} --allow-vast --confirm " in listed

    preview = lab.preview()
    names = {key.split("/checkpoints/")[1].split("/")[0] for key in gone}
    assert {Path(item["path"]).name for item in preview["items"]} == names == {"a", "b"}
    assert preview["size_bytes"] == sum(len(before[key].data) for key in gone)
    assert {item["run_id"] for item in preview["kept"]} == {"failed"}
    refused = lab.in_r2("prune", "--confirm", "0" * 12, code=1)
    assert "are not those of that preview, so Forge deleted nothing" in refused
    assert f"--profile {lab.vast} --allow-vast" in refused
    assert lab.r2.count("DeleteObject") == 0 and lab.r2.objects == before

    report = json.loads(lab.in_r2("prune", "--confirm", preview["code"], "--json"))
    assert report["deleted"] == preview["items"] and report["failed"] == []
    assert lab.r2.objects == {key: value for key, value in before.items() if key not in gone}
    deleted = [key for action, key in lab.r2.requests if action == "DeleteObject"]
    # No start uses a checkpoint without its record, so the records go first.
    assert {key.rpartition("/")[2] for key in deleted[:2]} == {MANIFEST}
    assert lab.preview()["items"] == []


def temporary(lab: Lab, key: str) -> list[str]:
    """Add what an attempt can leave behind. Return the job, the error file and the live log."""
    paths = [bundle_path(key), error_path(key)]
    paths += [f"{live_folder(key)}/20261226T080000000000Z/{number:06}.txt" for number in (1, 2)]
    for path in paths:
        lab.put(path, b"temporary")
    return [f"training/{path}" for path in paths]


def by_name(entries: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {Path(it["path"]).name: it for it in entries if it["kind"] == "temporary"}


def test_prune_deletes_the_temporary_files_of_every_attempt_of_a_finished_step(lab: Lab) -> None:
    lab.train("one", fails=True)
    first = lab.attempt("one")
    lab.on_modal("retry", "one", "fit")
    second = lab.attempt("one")
    assert first != second
    lab.move_to_r2()
    gone = {*temporary(lab, first), *temporary(lab, second), *lab.checkpoints("one")}
    gone |= {key for key in lab.r2.objects if first in key and "/checkpoints/" in key}
    # Names that only begin like those of the attempt.
    others = ("live2/1.txt", "live", "error.json.old", "error.json/x", "job.zip/x")
    for path in (f"attempts/{first}/{name}" for name in others):
        lab.put(path, b"not temporary")
    before = dict(lab.r2.objects)

    preview = lab.preview()
    assert preview["kept"] == []
    found = [it for it in preview["items"] if it["kind"] == "temporary"]
    assert {(it["attempt_id"], Path(it["path"]).name, it["files"]) for it in found} == {
        (key, name, files)
        for key in (first, second)
        for name, files in (("job.zip", 1), ("error.json", 1), ("live", 2))
    }
    assert {it["single_file"] for it in found if it["files"] == 1} == {True}
    listed = lab.in_r2("prune")
    assert listed.count("delete\tone\tfit\ttemporary files\t") == 6
    assert "folders and 4 files.\n" in listed
    assert " and 4 files, " in lab.in_r2("prune", "--confirm", preview["code"])
    assert lab.r2.objects == {key: value for key, value in before.items() if key not in gone}
    with closing(sqlite3.connect(lab.project.workspace / "control.sqlite")) as db:
        query = "SELECT attempt_id, detail FROM events WHERE event='temporary-prune-started'"
        saved = dict(db.execute(query))
    names = "job.zip, live, error.json, 36 bytes"
    assert saved == {first: names, second: names}
    assert lab.preview()["items"] == []


@pytest.mark.parametrize("logs", ["every", "none", "of one start"])
def test_prune_keeps_what_shows_why_an_attempt_failed(lab: Lab, logs: str) -> None:
    lab.train("one", fails=True)
    lab.move_to_r2()
    job, error, *pieces = temporary(lab, lab.attempt("one"))
    complete = logs == "every"
    if logs == "none":
        del lab.r2.objects[lab.key("/log.txt")]
    if logs == "of one start":  # The machine started again, and its second start saved no log.
        folder = live_folder(lab.attempt("one"))
        lab.put(f"{folder}/20261226T090000000000Z/000001.txt", b"the second start")
        pieces.append(f"training/{folder}/20261226T090000000000Z/000001.txt")
    preview = lab.preview()
    kept = by_name(preview["kept"])
    assert by_name(preview["items"]).keys() == ({"job.zip", "live"} if complete else {"job.zip"})
    assert kept.keys() == ({"error.json"} if complete else {"error.json", "live"})
    assert {it["reason"] for it in kept.values()} == {
        "The step has no result in this run, and they can show why the attempt failed"
    }
    lab.in_r2("prune", "--confirm", preview["code"])
    assert job not in lab.r2.objects and error in lab.r2.objects
    assert all((piece in lab.r2.objects) is not complete for piece in pieces)
    assert lab.checkpoints("one")


def test_prune_with_temporary_files_that_change(lab: Lab) -> None:
    lab.train("one")
    lab.move_to_r2()
    key = lab.attempt("one")
    paths = temporary(lab, key)
    code = lab.preview()["code"]
    lab.put(f"{live_folder(key)}/20261226T080000000000Z/000003.txt", b"late")
    lab.in_r2("prune", "--confirm", code, code=1)
    assert set(paths) <= lab.r2.objects.keys() and lab.r2.count("DeleteObject") == 0
    lab.in_r2("prune", "--confirm", lab.preview()["code"])
    assert not [path for path in lab.r2.objects if key in path and "/live/" in path]


def test_prune_keeps_the_temporary_files_of_an_attempt_that_has_not_ended(lab: Lab) -> None:
    lab.train("one")
    lab.move_to_r2()
    code = lab.preview()["code"]
    paths = temporary(lab, lab.attempt("one"))
    with closing(sqlite3.connect(lab.project.workspace / "control.sqlite")) as db, db:
        db.execute("UPDATE attempts SET status='unresolved'")
    preview = lab.preview()
    assert preview["items"] == []
    assert by_name(preview["kept"]).keys() == {"job.zip", "error.json", "live"}
    assert all("how the attempt ended" in it["reason"] for it in preview["kept"])
    lab.in_r2("prune", "--confirm", code, code=1)
    assert set(paths) <= lab.r2.objects.keys() and lab.r2.count("DeleteObject") == 0


def test_prune_from_python_needs_only_the_preview(lab: Lab) -> None:
    lab.train("one")
    lab.move_to_r2()
    workspace = Workspace(lab.project.workspace)
    with pytest.raises(ValueError, match="on Vast.ai needs both a profile and allow_vast"):
        workspace.preview_prune(profile=lab.vast)
    preview = workspace.preview_prune(profile=lab.vast, allow_vast=True)
    assert (preview.volume, preview.environment) == (None, None)
    assert len(preview.items) == 2 and preview.storage is not None
    assert preview.storage.fields == LOCATION.model_dump()
    saved = PrunePreview.model_validate_json(preview.model_dump_json())
    lab.vast.unlink()
    assert workspace.prune(saved).deleted == preview.items and lab.checkpoints("one") == set()


def test_prune_without_the_right_to_delete(lab: Lab) -> None:
    lab.train("one")
    lab.move_to_r2()
    code, before = lab.preview()["code"], dict(lab.r2.objects)
    lab.r2.can_write = False
    said = lab.in_r2("prune", "--confirm", code, code=1)
    assert "Deleted 0 folders" in said and "R2 refused DeleteObject in bucket" in said
    assert lab.r2.objects == before


def test_prune_keeps_the_fallback_of_a_result_that_is_not_whole(lab: Lab) -> None:
    lab.train("one")
    lab.move_to_r2()
    code = lab.preview()["code"]
    (payload,) = [
        key for key in lab.r2.objects if "/payload/" in key and "/checkpoints/" not in key
    ]
    manifest = payload.partition("/payload/")[0] + "/artifact.json"
    stored = dict(lab.r2.objects)
    for change in ("missing", "damaged"):
        lab.r2.objects = dict(stored)
        if change == "missing":
            del lab.r2.objects[payload]
        else:
            lab.damage(manifest)
        preview = lab.preview()
        assert preview["items"] == [] and len(preview["kept"]) == 2
        assert all(
            "cannot confirm that the result is whole" in it["reason"] for it in preview["kept"]
        )
        lab.in_r2("prune", "--confirm", code, code=1)
    assert lab.r2.count("DeleteObject") == 0


@pytest.mark.parametrize(
    "change", [{"account": "f" * 32}, {"bucket": "other"}, {"root": ""}, {"jurisdiction": "eu"}]
)
def test_prune_with_a_profile_of_another_bucket(lab: Lab, change: dict[str, str]) -> None:
    lab.train("one")
    lab.move_to_r2()
    lab.r2.requests.clear()
    lab.profile(**change)
    preview = lab.preview()
    (kept,) = preview["kept"]
    assert preview["items"] == [] and lab.r2.requests == []
    assert kept["reason"].startswith(f"The files are on the {PLACE}, but the profile names the ")
    assert kept["reason"].endswith(f"with another {next(iter(change))}")


# One workspace with both providers.


def test_each_command_takes_the_storage_of_its_profile(lab: Lab) -> None:
    lab.train("one")
    lab.evaluate("scored")
    lab.move_to_r2()
    lab.train("two")
    lab.evaluate("again")
    volume = lab.project.provider.root / "volume"

    unseen = lab.forge("prune")
    first, second = unseen.split("Forge did not look at the ")[1:]
    assert first.startswith(f"{PLACE}. ") and "files to delete there: one, scored." in first
    assert "--allow-vast" in first and "--allow-modal" not in first
    assert second.startswith("fake-volume ") and "files to delete there: two, again." in second
    assert "--allow-modal" in second and "--allow-vast" not in second
    shown = json.loads(lab.forge("prune", "--json"))
    assert shown["remote_runs"] == ["one", "scored", "two", "again"]
    assert [(item["location"]["kind"], item["runs"]) for item in shown["unseen"]] == [
        (R2Location.kind, ["one", "scored"]),
        (FakeFiles.kind, ["two", "again"]),
    ]

    preview = lab.preview()
    assert {item["run_id"] for item in preview["items"]} == {"one"}
    assert {item["run_id"] for item in preview["kept"]} == {"two", "again"}
    (reason,) = {item["reason"] for item in preview["kept"]}
    assert reason.endswith("and the profile is for Vast.ai. Use a Modal profile")
    modal = json.loads(lab.on_modal("prune", "--json"))
    assert {item["run_id"] for item in modal["items"]} == {"two"}
    assert {item["reason"] for item in modal["kept"]} == {
        f"The files are on the {PLACE}, and the profile is for Modal. Use a Vast.ai profile"
    }
    assert modal["code"] != preview["code"]
    lab.on_modal("prune", "--confirm", preview["code"], code=1)
    lab.in_r2("prune", "--confirm", preview["code"])
    assert lab.checkpoints("one") == set()
    assert len(list(volume.glob("attempts/*/gen-*/checkpoints/*/checkpoint.json"))) == 2

    advice = "profile. One profile must match the evaluations of both runs"
    wrong = lab.in_r2("compare", "scored", "again", code=1)
    assert f"run 'again' is on Modal, and the profile is for Vast.ai. Use a Modal {advice}" in wrong
    wrong = lab.on_modal("compare", "scored", "again", code=1)
    assert f"run 'scored' is on Vast.ai, and the profile is for Modal. Use a Vast.ai {advice}" in (
        wrong
    )
    release = ("release", "scored", "--model", "model", "--card", str(lab.card))
    assert "is on Vast.ai, and the profile is for Modal" in lab.on_modal(*release, code=1)
    assert not (lab.project.workspace / "releases").exists()


def test_a_run_with_a_result_on_modal_and_checkpoints_in_r2(lab: Lab) -> None:
    """One command looks at one storage, so it cannot check this result."""
    lab.train("one", fails=True)
    lab.move_to_r2()
    checkpoints = lab.checkpoints("one")
    lab.on_modal("retry", "one", "fit")
    shown = json.loads(lab.forge("prune", "--json"))
    assert shown["remote_runs"] == ["one"]
    assert [(item["location"]["kind"], item["runs"]) for item in shown["unseen"]] == [
        (R2Location.kind, ["one"]),
        (FakeFiles.kind, ["one"]),
    ]
    preview = lab.preview()
    assert preview["items"] == []
    reasons = {item["location"]["kind"]: item["reason"] for item in preview["kept"]}
    assert (
        "cannot confirm that the result is whole. The files are on the Volume data"
        in (reasons[R2Location.kind])
    )
    assert checkpoints and checkpoints <= lab.r2.objects.keys()


# forge compare and forge release


def test_compare_and_release_read_verified_files(lab: Lab, monkeypatch: pytest.MonkeyPatch) -> None:
    lab.evaluate("one")
    lab.evaluate("two")
    lab.move_to_r2()
    before = dict(lab.r2.objects)
    compared = json.loads(lab.in_r2("compare", "one", "two", "--json"))
    assert compared["steps"][0]["scores"][0]["better"] == "tie"
    release = ("release", "one", "--model", "model", "--card", str(lab.card))
    made = lab.in_r2(*release)
    assert "from run one, step model" in made and "apache-2.0" in made
    (bundle,) = Workspace(lab.project.workspace).releases()
    assert [file.path for file in bundle.body.payload] == ["weights.bin"]
    assert lab.r2.objects == before

    # The verified copy on this machine is enough from now on.
    monkeypatch.setattr(r2_standin, "BUCKET", "gone")
    assert Workspace(lab.project.workspace).open_release(bundle.id) == bundle
    lab.forge(*release)


@pytest.mark.parametrize("storage", ["modal", "r2"])
def test_get_copies_remote_model(lab: Lab, tmp_path: Path, storage: str) -> None:
    lab.evaluate("one")
    if storage == "r2":
        lab.move_to_r2()
    command = ("get", "one", "model", "--to", str(tmp_path / "model"), "--json")
    approval = "--allow-vast" if storage == "r2" else "--allow-modal"
    assert f"--profile FILE {approval}" in lab.forge(*command, code=1)
    get = lab.in_r2 if storage == "r2" else lab.on_modal
    saved = json.loads(get(*command))
    model = tmp_path / "model"
    assert saved["path"] == str(model)
    assert (model / "weights.bin").read_text() == "weights from R2"
    local = Workspace(lab.project.workspace).result("one", "model")
    assert local.ref.artifact_id == saved["artifact_id"]
    assert (local.path / "weights.bin").read_text() == "weights from R2"


def test_get_refuses_remote_exports_before_download(
    lab: Lab, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lab.evaluate("one")
    source = lab.project.root / "steps.py"
    source.write_text(
        source.read_text()
        + """
def numbers() -> list[int]:
    return [2, 2]

def piece(n: int) -> ModelExport:
    return model()
"""
    )
    lab.project.pipeline(
        "parts",
        values={"operation": "numbers"},
        div=remote("piece", each={"n": "step://values/result"}, replay_safe=True),
    )
    lab.forge_without_workspace(lab.project.command("parts", name="parts"), 0)
    downloads: list[str] = []
    download = FakeFiles.download

    def count_download(files: FakeFiles, path: str, target: Path) -> None:
        downloads.append(path)
        download(files, path, target)

    monkeypatch.setattr(FakeFiles, "download", count_download)
    for command in (lab.forge, lab.on_modal):
        assert "model" in command("get", "one", "model", code=1)
        assert "Use --to" in command("get", "one", "model", code=1)
        evaluation = command("get", "one", "evaluate", code=1)
        assert "evaluation" in evaluation and "Use --to" in evaluation
        assert "a evaluation" not in evaluation
        assert "--part N" in command("get", "parts", "div", "--to", str(tmp_path / "whole"), code=1)
        assert downloads == []

    with pytest.raises(ValueError, match="part 1 of step 'div'") as error:
        Workspace(lab.project.workspace).result("parts", "div", part=1)
    assert "allow_modal" in str(error.value)
    lab.on_modal("get", "parts", "div", "--part", "1", "--to", str(tmp_path / "piece"))
    assert len(downloads) == 1


def test_damaged_objects(lab: Lab) -> None:
    lab.evaluate("one")
    lab.move_to_r2()
    release = ("release", "one", "--model", "model", "--card", str(lab.card))
    results = Workspace(lab.project.workspace).run("one").steps
    stored = dict(lab.r2.objects)
    for step, command in (("evaluate", ("compare", "one", "one")), ("model", release)):
        result = results[step].result
        assert result is not None
        folder = result.outputs["result"].path
        for part, problem in (
            ("/payload/", "payload digest/size mismatch"),
            ("/artifact.json", "manifest digest mismatch"),
        ):
            (key,) = [key for key in stored if key.startswith(f"training/{folder}{part}")]
            lab.r2.objects = dict(stored)
            lab.damage(key)
            assert problem in lab.in_r2(*command, code=1)
            del lab.r2.objects[key]
            assert "is missing or has the wrong size" in lab.in_r2(*command, code=1)
    assert not (lab.project.workspace / "releases").exists()


def test_a_bucket_that_is_gone(lab: Lab, monkeypatch: pytest.MonkeyPatch) -> None:
    lab.train("one")
    lab.evaluate("scored")
    lab.move_to_r2()
    code = lab.preview()["code"]
    monkeypatch.setattr(r2_standin, "BUCKET", "gone")
    preview = lab.preview()
    assert preview["items"] == []
    assert preview["kept"][0]["reason"] == f"The {PLACE} with the files does not exist any more"
    lab.in_r2("prune", "--confirm", code, code=1)
    release = ("release", "scored", "--model", "model", "--card", str(lab.card))
    for command in (("compare", "scored", "scored"), release):
        said = lab.in_r2(*command, code=1)
        assert f"The {PLACE} with the " in said and "does not exist any more" in said


def test_a_key_without_the_right_to_read(lab: Lab) -> None:
    lab.train("one")
    lab.evaluate("scored")
    lab.move_to_r2()
    release = ("release", "scored", "--model", "model", "--card", str(lab.card))
    refused = Fault("ListObjectsV2", status=403, code="AccessDenied")
    lab.r2.faults.append(refused)
    preview = lab.preview()
    assert preview["items"] == [] and "R2 refused" in preview["kept"][0]["reason"]
    for command in (("compare", "scored", "scored"), release):
        lab.r2.faults.append(refused)
        assert "R2 refused" in lab.in_r2(*command, code=1)


# The permission.


@pytest.mark.parametrize("command", ["prune", "compare", "release"])
def test_each_command_needs_the_permission_of_its_provider(lab: Lab, command: str) -> None:
    lab.evaluate("one")
    lab.move_to_r2()
    lab.r2.requests.clear()
    words = {
        "prune": ("prune",),
        "compare": ("compare", "one", "one"),
        "release": ("release", "one", "--model", "model", "--card", str(lab.card)),
    }[command]
    vast, modal = ("--profile", str(lab.vast)), ("--profile", str(lab.modal))
    for options, flag in (
        (vast, "--allow-vast"),
        ((*vast, "--allow-modal"), "--allow-vast"),
        (("--allow-vast",), "--allow-vast"),
        (modal, "--allow-modal"),
        ((*modal, "--allow-vast"), "--allow-modal"),
        (("--allow-modal",), "--allow-modal"),
    ):
        said = lab.forge(*words, *options, code=1)
        assert f"On the command line, add --profile FILE {flag}\n" in said
        assert "cost" not in said
    assert lab.r2.requests == []
    if command != "prune":
        assert "add --profile FILE --allow-vast" in lab.forge(*words, code=1)
    with pytest.raises(SystemExit):
        main([command, "--help"])
    help_text = lab._capsys.readouterr().out
    assert "--allow-vast" in help_text and "cost" not in help_text


def test_the_saved_bucket_has_every_field_of_its_name() -> None:
    """A new field that names a bucket must be compared too."""
    assert LOCATION.model_dump().keys() == R2Bucket.model_fields.keys()
