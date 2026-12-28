"""Publish releases through the real Hub client to a loopback Hub."""

from __future__ import annotations

import gzip
import json
import logging
import os
import shutil
import signal
import socket
import sqlite3
import string
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import Any

import pytest
import yaml
from hub_standin import HubStandIn, Moment, Repository, serve_hub
from huggingface_hub import constants

from mivern_forge import PublishPreview, PublishReceipt, ReleaseBundle, Workspace, publishing
from mivern_forge import release as release_module
from mivern_forge.adapters import hub_publish
from mivern_forge.cli import main
from mivern_forge.pipeline.state import ControllerBusy, PublishStatus, StateStore, controller_lock

_REPO = "acme/support"
_SECRET = "hf" + "_" + string.ascii_letters[:34]
_TOKEN = "hf" + "_" + string.ascii_letters[10:44]
_ONE = {
    "model.safetensors": b"first weights",
    "config.json": b'{"version": 1}',
    "extra/vocab.txt": b"a b c",
}
_TWO = {
    "model.safetensors": b"second weights",
    "config.json": b'{"version": 1}',
    "tokens.txt": b"tokens",
}
_CONTENT: dict[str, dict[str, bytes]] = {
    "one": _ONE,
    "two": _TWO,
    "rows": {"rows.jsonl": b'{"text": "a row"}\n'},
    "many": {f"{index:03}.txt": b"row" for index in range(100)},
    "reserved": {"config.json": b"{}", ".cache/huggingface/download/config.lock": b"x"},
    "packed": {"rows.gz": gzip.compress(b"rows", mtime=0)},
    "repacked": {"rows.gz": gzip.compress(b"other rows", mtime=0)},
    "named": {f"{_SECRET}.safetensors": b"weights with a secret name"},
}
_MODELS = ("one", "two", "many", "reserved", "named")
_STEPS = """
from pathlib import Path
from shutil import copytree

from mivern_forge import DirectoryExport
from mivern_forge.adapters.base import ModelExport, current_task_context

def copy(name: str) -> Path:
    root = current_task_context().workdir / "copy"
    copytree(Path(__file__).with_name("content") / name, root)
    return root

def model(name: str) -> ModelExport:
    return ModelExport(copy(name))

def data(name: str) -> DirectoryExport:
    return DirectoryExport(copy(name))
"""


@dataclass(frozen=True)
class Result:
    code: int
    out: str
    err: str

    @property
    def confirm(self) -> str:
        """The code that a preview printed."""
        assert self.code == 0, self
        return self.out.rsplit("--confirm ", 1)[1].strip()


@dataclass
class Site:
    root: Path
    hub: HubStandIn
    capsys: pytest.CaptureFixture[str]

    @property
    def path(self) -> Path:
        return self.root / "runs"

    @property
    def workspace(self) -> Workspace:
        return Workspace(self.path)

    @property
    def repository(self) -> Repository:
        return self.hub.repositories["model", _REPO]

    def release(self, name: str, text: str = "Card", **options: object) -> ReleaseBundle:
        card = self.root / "card.md"
        card.write_text(f"---\nlicense: mit\n---\n# {text}\n")
        kind = "model" if name in _MODELS else "dataset"
        return self.workspace.release("run", card=card, **{kind: name}, **options)  # type: ignore[arg-type] # The options of one call.

    def forge(self, *arguments: str) -> Result:
        self.capsys.readouterr()
        code = main([*arguments, "--workspace", str(self.path)])
        output = self.capsys.readouterr()
        return Result(code, output.out, output.err)

    def publish(self, release: ReleaseBundle, *options: str, to: str = _REPO) -> Result:
        return self.forge("publish", release.id[:12], "--to", to, *options)

    def confirm(self, release: ReleaseBundle, *options: str, to: str = _REPO) -> Result:
        """Preview a publish and confirm it."""
        code = self.publish(release, *options, to=to).confirm
        return self.publish(release, *options, "--confirm", code, to=to)

    def process(self, *arguments: str) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [sys.executable, "-m", "mivern_forge", *arguments, "--workspace", str(self.path)],
            env=_environment(self.root, self.hub),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            # A test run in the background ignores Ctrl-C, and its processes would too.
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.default_int_handler),
        )

    def pass_time(self) -> None:
        """Act as if the last change of each publish was long ago."""
        with closing(sqlite3.connect(self.path / "control.sqlite")) as db, db:
            db.execute("UPDATE publishes SET updated_at = '2026-01-01T00:00:00+00:00'")

    def statuses(self) -> list[str]:
        return [item.status for item in self.workspace.publishes()]

    def receipt(self) -> PublishReceipt:
        receipt = self.workspace.publishes()[-1].receipt
        assert receipt is not None
        return receipt


def _environment(root: Path, hub: HubStandIn) -> dict[str, str]:
    (root / "modal.toml").touch()
    return {
        "PATH": os.environ["PATH"],
        "HOME": str(root),
        "HF_HOME": str(root / "hf"),
        "HF_ENDPOINT": hub.endpoint,
        "HF_HUB_DISABLE_XET": "1",
        "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1",
        "HF_HUB_DISABLE_TELEMETRY": "1",
        "HF_HUB_DISABLE_PROGRESS_BARS": "1",
        "MODAL_CONFIG_PATH": str(root / "modal.toml"),
    }


@pytest.fixture(scope="module")
def finished_run(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("publishing")
    for name, files in _CONTENT.items():
        for path, content in files.items():
            file = root / "content" / name / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(content)
    (root / "steps.py").write_text(_STEPS)
    steps = {
        name: {
            "operation": {"python": f"./steps.py:{'model' if name in _MODELS else 'data'}"},
            "inputs": {"name": name},
        }
        for name in _CONTENT
    }
    document = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "publishing",
        "steps": steps,
    }
    (root / "pipeline.yaml").write_text(yaml.safe_dump(document))
    command = ["run", str(root / "pipeline.yaml"), "--run-id", "run"]
    subprocess.run(
        [sys.executable, "-m", "mivern_forge", *command, "--workspace", str(root / "runs")],
        check=True,
        capture_output=True,
        timeout=60,
    )
    return root


@pytest.fixture
def hub() -> Iterator[HubStandIn]:
    with serve_hub() as hub:
        yield hub


@pytest.fixture
def site(
    finished_run: Path,
    tmp_path: Path,
    hub: HubStandIn,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> Site:
    shutil.copytree(finished_run / "runs", tmp_path / "runs")
    # The client reads its settings at import. The token keeps it away from a login of the user.
    monkeypatch.setenv("HF_TOKEN", _TOKEN)
    monkeypatch.setattr(constants, "ENDPOINT", hub.endpoint)
    template = constants.HUGGINGFACE_CO_URL_TEMPLATE.split("/{repo_id}")[1]
    monkeypatch.setattr(
        constants, "HUGGINGFACE_CO_URL_TEMPLATE", f"{hub.endpoint}/{{repo_id}}{template}"
    )
    connect = socket.create_connection

    def connect_to_loopback(address: tuple[str, int], *args: Any, **options: Any) -> socket.socket:
        assert address[0] == "127.0.0.1", "A test must not reach another host"
        return connect(address, *args, **options)

    monkeypatch.setattr(socket, "create_connection", connect_to_loopback)
    monkeypatch.setattr(constants, "HF_HUB_DISABLE_XET", True)
    monkeypatch.setattr(constants, "HF_HUB_DISABLE_IMPLICIT_TOKEN", False)
    monkeypatch.setattr(publishing, "POLL_SECONDS", 0.01)
    return Site(tmp_path, hub, capsys)


def _published(site: Site, files: dict[str, bytes], receipt: PublishReceipt) -> None:
    """Check that main has these files and a card, and one promotion that the receipt names."""
    repository = site.repository
    assert repository.files.keys() == {*files, "README.md", ".gitattributes"}
    assert files.items() <= repository.files.items()
    promotions = [
        item.revision
        for item in repository.history(repository.head)
        if "Forge-Publish: " in item.message
    ]
    assert promotions == [receipt.revision]
    assert repository.commits[receipt.revision].parent == receipt.previous_revision
    assert repository.branches.keys() == {"main"}


# What a publish shows, sends and saves


def test_preview_changes_nothing_and_its_code_publishes(site: Site) -> None:
    release = site.release("one")
    preview = site.publish(release, "--files")
    assert site.hub.writes == [] and site.hub.repositories == {}
    assert f"{site.hub.endpoint}/{_REPO}  (model, new)" in preview.out
    assert "which is not the public Hub" in preview.out
    assert "Visibility  private" in preview.out
    assert "Adds        4 files" in preview.out and "  extra/vocab.txt" in preview.out
    assert "Deletes     0 files" in preview.out
    assert "Nothing has been sent" in preview.out
    with closing(sqlite3.connect(site.path / "control.sqlite")) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master")}
    assert "publishes" not in tables

    result = site.publish(release, "--confirm", preview.confirm)
    assert result.code == 0, result
    receipt = site.receipt()
    assert f"Published {_REPO} at {receipt.revision}  (private)" in result.out
    assert "verified 4 files" in result.out
    assert site.repository.private
    _published(site, _ONE, receipt)
    # The promotion copies the large file, and sends no byte of it again.
    assert len(site.hub.uploads) == 1
    assert receipt.release_id == release.id and receipt.api_version == "mivern.publish/v1"
    assert {file.path for file in receipt.files} == {*_ONE, "README.md"}
    staging = site.repository.commits[receipt.staging_revision]
    assert staging.files == site.repository.commits[receipt.revision].files
    marker = site.repository.commits[receipt.revision].message.removeprefix("Forge-Publish: ")
    assert len(marker) == 32
    branch = site.workspace.publishes()[0].staging_branch
    assert marker not in branch + staging.title + staging.message

    again = site.publish(release)
    assert again.code == 0 and "main already has exactly these files" in again.out
    assert "--confirm" not in again.out
    same = site.workspace.preview_publish(release.id, to=_REPO)
    with pytest.raises(ValueError, match="nothing to publish"):
        site.workspace.publish(same)
    repeated = site.publish(release, "--confirm", preview.confirm)
    assert repeated.code == 0 and receipt.revision in repeated.out
    _published(site, _ONE, receipt)


def test_releases_show_publishes(site: Site) -> None:
    release = site.release("one")
    assert json.loads(site.forge("releases", "--json").out)[0]["publishes"] == []
    assert site.confirm(release).code == 0
    receipt = site.receipt()
    assert f"published  model {_REPO}, private at {receipt.revision}" in site.forge("releases").out
    [row] = json.loads(site.forge("releases", "--json").out)
    [saved] = row.pop("publishes")
    assert ReleaseBundle.model_validate(row) == release
    assert PublishReceipt.model_validate(saved["receipt"]) == receipt
    assert saved["status"] == "published"


def test_python_publishes_a_model_and_a_dataset_that_forge_fetches(site: Site) -> None:
    receipts = {}
    for name, kind in (("one", "model"), ("rows", "dataset")):
        release = site.release(name)
        preview = site.workspace.preview_publish(release.id, to=f"acme/{name}")
        receipts[kind] = site.workspace.publish(preview)
    steps = {
        kind: {
            "operation": f"hub.fetch_{kind}",
            "inputs": {"repo_id": receipt.repo_id, "revision": receipt.revision},
        }
        for kind, receipt in receipts.items()
    }
    document = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "fetch",
        "adapters": {"hub": {"type": "hub"}},
        "steps": steps,
    }
    (site.root / "fetch.yaml").write_text(yaml.safe_dump(document))
    # The workspace also shows that a run still works next to the new tables.
    process = site.process("run", str(site.root / "fetch.yaml"), "--run-id", "fetch")
    out, err = process.communicate(timeout=60)
    assert process.returncode == 0, (out, err)
    outputs = json.loads(out)["outputs"]
    for kind, receipt in receipts.items():
        root = site.path / "artifacts" / outputs[kind]["result"]["path"] / "payload"
        for file in receipt.files:
            assert (root / file.path).stat().st_size == file.size_bytes
    with closing(sqlite3.connect(site.path / "control.sqlite")) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (2,)


def test_full_release_replaces_the_repository_and_a_selection_adds_to_it(site: Site) -> None:
    assert site.confirm(site.release("one")).code == 0
    first = site.receipt()
    two = site.release("two", "Second card")
    preview = site.publish(two)
    assert "Deletes     1 file\n  extra/vocab.txt\n" in preview.out
    assert "Adds        1 file" in preview.out and "Replaces    2 files" in preview.out
    assert "Unchanged   1 file\n" in preview.out
    assert site.publish(two, "--confirm", preview.confirm).code == 0
    receipt = site.receipt()
    assert receipt.deleted == ("extra/vocab.txt",)
    assert receipt.previous_revision == first.revision
    assert site.repository.files.keys() == {*_TWO, "README.md", ".gitattributes"}

    for release in (
        site.release("one", "Third card", include=["config.json"]),
        site.release("one", "Fourth card", card_only=True),
    ):
        assert "Deletes     0 files" in site.publish(release).out
        assert site.confirm(release).code == 0
        assert _TWO.items() <= site.repository.files.items()
        assert site.receipt().deleted == ()


def test_code_covers_every_fact(site: Site) -> None:
    site.hub.add(_REPO).commit("main", {"old.txt": b"old", "config.json": b"old"})
    release = site.release("packed")
    model = site.release("one")
    preview = site.workspace.preview_publish(model.id, to=_REPO)
    override = publishing.PublishOverride(
        finding_id=release.body.findings[0].id, rule="rule", message="message", reason="A reason"
    )
    changes: list[dict[str, object]] = [
        {"release_id": "0" * 64},
        {"readme_sha256": "0" * 64},
        {"endpoint": "https://huggingface.co"},
        {"repo_type": "dataset"},
        {"repo_id": "acme/other"},
        {"new": True},
        {"visibility": "public"},
        {"base_revision": "0" * 40},
        {"added": ("a",)},
        {"replaced": ("a",)},
        {"deleted": ("a",)},
        {"overrides": (override,)},
        {"overrides": (override.model_copy(update={"reason": "Another reason"}),)},
    ]
    codes = {preview.code} | {preview.model_copy(update=change).code for change in changes}
    assert len(codes) == len(changes) + 1
    assert preview.model_copy(update={"notices": ("A note",)}).code == preview.code


def test_old_code_is_refused(site: Site) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    preview = site.workspace.preview_publish(release.id, to=_REPO)
    site.hub.add(_REPO)
    refused = site.publish(release, "--confirm", code)
    assert refused.code == 1 and "does not stand for what Forge would publish now" in refused.err
    with pytest.raises(ValueError, match="does not stand for"):
        site.workspace.publish(preview)
    current = site.publish(release).confirm
    site.repository.commit("main", {"other.txt": b"other"})
    assert site.publish(release, "--confirm", current).code == 1
    assert site.hub.writes == [] and site.workspace.publishes() == ()


# Findings, overrides and visibility


def test_finding_blocks_until_an_override_for_this_repository(site: Site) -> None:
    release = site.release("packed")
    [finding] = release.body.findings
    assert finding.rule == "not-scanned"
    blocked = site.publish(release)
    assert blocked.code == 1 and "--confirm" not in blocked.out
    assert f"{finding.id[:12]}  not-scanned" in blocked.out
    preview = site.workspace.preview_publish(release.id, to=_REPO)
    with pytest.raises(ValueError, match="These findings block the publish"):
        site.workspace.publish(preview)
    assert site.hub.writes == []

    override = ("--override", finding.id[:12], "--reason")
    for reason in ("", "  "):
        assert "needs a reason with text" in site.publish(release, *override, reason).err
    assert "together" in site.publish(release, *override[:2]).err
    assert "no finding" in site.publish(release, "--override", "zz", "--reason", "A").err
    recorded = site.publish(release, *override, "Rows that we wrote")
    assert recorded.code == 0 and f"at {_REPO}, private." in recorded.out
    allowed = site.publish(release)
    assert '"Rows that we wrote"' in allowed.out

    assert site.publish(release, to="acme/other").code == 1
    other_file = site.release("repacked")
    assert site.publish(other_file).code == 1
    # The same file in a later release needs no new override.
    assert site.publish(site.release("packed", "Another card")).code == 0
    # A new reason changes the code.
    assert site.publish(release, *override, "Another reason").code == 0
    assert site.publish(release, "--confirm", allowed.confirm).code == 1
    assert site.confirm(release).code == 0
    [used] = site.receipt().overrides
    assert (used.finding_id, used.reason) == (finding.id, "Another reason")


def test_override_ends_with_the_visibility(site: Site) -> None:
    repository = site.hub.add(_REPO, kind="dataset")
    release = site.release("packed")
    override = ("--override", release.body.findings[0].id, "--reason", "Our rows")
    assert site.publish(release, *override).code == 0
    assert site.publish(release).code == 0
    repository.private = False
    assert "--public" in site.publish(release, *override).err
    assert site.publish(release, "--public").code == 1
    assert ", public." in site.publish(release, *override, "--public").out
    assert site.publish(release, "--public").code == 0


def test_public_repository_needs_the_option(site: Site) -> None:
    site.hub.add(_REPO, private=False)
    release = site.release("one")
    refused = site.publish(release)
    assert refused.code == 1 and "is public" in refused.err and "--public" in refused.err
    assert site.hub.writes == []
    preview = site.publish(release, "--public")
    assert "Visibility  public" in preview.out
    assert site.publish(release, "--confirm", preview.confirm).code == 1
    assert site.hub.writes == []
    result = site.publish(release, "--public", "--confirm", preview.confirm)
    assert result.code == 0 and "(public)" in result.out
    assert site.receipt().visibility == "public"


def test_unfinished_public_publish_needs_the_option_again(site: Site) -> None:
    site.hub.add(_REPO, private=False)
    release = site.release("one")
    code = site.publish(release, "--public").confirm
    site.hub.storage_full = True
    assert site.publish(release, "--public", "--confirm", code).code == 1
    site.hub.storage_full = False
    refused = site.publish(release, "--confirm", code)
    assert refused.code == 1 and "Add --public" in refused.err
    assert site.publish(release, "--public", "--confirm", code).code == 0


def test_new_repository_that_is_public_gets_no_file(site: Site) -> None:
    def open_up() -> None:
        site.repository.private = False

    site.hub.at("POST", "/repos/create", "after", _then(open_up))
    result = site.confirm(site.release("one"))
    assert result.code == 1 and "as a public repository" in result.err
    assert site.hub.uploads == [] and site.statuses() == ["stopped"]


# Refused before anything is sent


@pytest.mark.parametrize(
    ("path", "message"),
    [
        ("extra", "a file 'extra', and the release has a folder"),
        ("config.json/old.txt", "a folder 'config.json', and the release has a file"),
    ],
)
def test_file_and_folder_with_one_name_are_refused(site: Site, path: str, message: str) -> None:
    site.hub.add(_REPO).commit("main", {path: b"old"})
    result = site.publish(site.release("one"))
    assert result.code == 1 and message in result.err


def test_more_than_100_changed_files_are_refused(site: Site) -> None:
    refused = site.publish(site.release("many"))
    assert refused.code == 1 and "101 files" in refused.err and "--include" in refused.err
    assert site.hub.writes == []
    release = site.release("many", include=["0[0-8]?.txt", "09[0-8].txt"])
    assert "Adds        100 files" in site.publish(release).out
    assert site.confirm(release).code == 0


def test_folder_limit_counts_the_files_that_stay(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    site.hub.add(_REPO).commit("main", {f"extra/{index}": b"old" for index in range(4)})
    release = site.release("one", include=["extra/*"])
    monkeypatch.setattr(release_module, "MAX_FOLDER_ENTRIES", 4)
    result = site.publish(release)
    assert result.code == 1 and "Folder 'extra' exceeds the Hub limit" in result.err


def test_path_that_the_client_refuses_is_found_in_the_preview(site: Site) -> None:
    result = site.publish(site.release("reserved"))
    assert result.code == 1 and "folder that the client keeps for itself" in result.err


@pytest.mark.parametrize("name", ["support", "acme/support/more", "https://hub/acme", "a..b/c"])
def test_repository_name_needs_an_owner(site: Site, name: str) -> None:
    assert "OWNER/NAME" in site.publish(site.release("one"), to=name).err
    assert site.hub.requests == []


def test_renamed_repository_is_refused(site: Site) -> None:
    site.hub.add("acme/new")
    site.hub.renamed["model", _REPO] = "acme/new"
    result = site.publish(site.release("one"))
    assert result.code == 1 and "has the name acme/new" in result.err


def test_missing_permission_is_found_before_an_upload(site: Site) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.can_create = False
    result = site.publish(release, "--confirm", code)
    assert result.code == 1 and "token can write" in result.err
    assert site.hub.uploads == [] and site.hub.repositories == {}
    site.hub.add(_REPO)
    site.hub.can_write = False
    result = site.publish(release)
    assert result.code == 1 and "token can write" in result.err
    assert "private-response-text" not in result.err


# A repository that changes during a publish


def test_gitignore_that_drops_a_file_stops_the_publish(site: Site) -> None:
    repository = site.hub.add(_REPO)
    head = repository.commit("main", {".gitignore": b"config.json\n"})
    result = site.confirm(site.release("one"))
    assert result.code == 1 and "Missing: config.json" in result.err
    assert ".gitignore of the repository" in result.err
    assert repository.head == head and repository.branches.keys() == {"main"}
    assert site.statuses() == ["stopped"]


def _then(action: Callable[[], object]) -> Callable[[], bool]:
    def run() -> bool:
        action()
        return False

    return run


@pytest.mark.parametrize(
    "moment",
    [("POST", "/commit/forge-", "after"), ("POST", "/commit/main", "before")],
    ids=["before-the-check", "after-the-check"],
)
def test_moved_main_stops_the_publish(site: Site, moment: tuple[str, str, Moment]) -> None:
    repository = site.hub.add(_REPO)
    base = repository.head
    foreign = {"other.txt": b"other"}
    site.hub.at(*moment, _then(lambda: repository.commit("main", foreign)))
    result = site.confirm(site.release("one"))
    assert result.code == 1 and base in result.err and repository.head in result.err
    assert repository.files.keys() == {".gitattributes", "other.txt"}
    assert repository.branches.keys() == {"main"} and site.statuses() == ["stopped"]
    # A move that Forge can see stops the publish before it sends the promotion.
    promoted = any(path.endswith("/commit/main") for _, path in site.hub.writes)
    assert promoted is (moment[2] == "before")
    assert site.confirm(site.release("one")).code == 0


def test_changed_visibility_stops_the_publish(site: Site) -> None:
    repository = site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm
    repository.private = False
    assert site.publish(release, "--public", "--confirm", code).code == 1
    assert site.hub.writes == []
    repository.private = True

    def publish() -> None:
        repository.private = False

    site.hub.at("POST", "/commit/forge-", "after", _then(publish))
    result = site.publish(release, "--confirm", code)
    assert result.code == 1 and "is public now, and it was private" in result.err
    assert repository.files.keys() == {".gitattributes"}
    assert repository.branches.keys() == {"main"} and site.statuses() == ["stopped"]


def test_repository_that_becomes_public_before_the_upload_gets_no_file(site: Site) -> None:
    repository = site.hub.add(_REPO)

    def open_up() -> None:
        repository.private = False

    site.hub.at("POST", "/branch/forge-", "after", _then(open_up))
    result = site.confirm(site.release("one"))
    assert result.code == 1 and "is public now" in result.err
    assert site.hub.uploads == [] and site.statuses() == ["stopped"]


def test_file_in_a_repository_that_was_just_created_is_kept(site: Site) -> None:
    def add_file() -> None:
        site.repository.commit("main", {"config.json": b"other"})

    site.hub.at("POST", "/repos/create", "after", _then(add_file))
    result = site.confirm(site.release("one"))
    assert result.code == 1 and "already has files" in result.err
    assert site.repository.files["config.json"] == b"other" and site.statuses() == ["stopped"]


def test_repository_renamed_during_the_upload_stops_the_publish(site: Site) -> None:
    repository = site.hub.add(_REPO)

    def rename() -> None:
        site.hub.repositories["model", "acme/new"] = repository
        site.hub.renamed["model", _REPO] = "acme/new"

    site.hub.at("POST", "/commit/forge-", "after", _then(rename))
    result = site.confirm(site.release("one"))
    assert result.code == 1 and "has the name acme/new now" in result.err
    assert repository.files.keys() == {".gitattributes"} and site.statuses() == ["stopped"]


def test_two_workspaces_publish_to_one_repository(site: Site) -> None:
    repository = site.hub.add(_REPO)
    other = Site(site.root / "second", site.hub, site.capsys)
    shutil.copytree(site.path, other.path)
    mine, theirs = site.release("one"), other.release("two")
    their_code = other.publish(theirs).confirm
    results = []
    site.hub.at(
        "POST",
        "/commit/forge-",
        "after",
        _then(lambda: results.append(other.publish(theirs, "--confirm", their_code))),
    )
    lost = site.confirm(mine)
    assert lost.code == 1 and "other commits now" in lost.err
    assert results[0].code == 0 and other.statuses() == ["published"]
    assert _TWO.items() <= repository.files.items()
    assert repository.branches.keys() == {"main"}


# The files themselves


def _payload(site: Site, release: ReleaseBundle) -> Path:
    result = site.workspace.run("run").steps[release.body.source.step].result
    assert result is not None
    root = site.path / "artifacts" / result.outputs["result"].path / "payload"
    for path in (root, *root.rglob("*")):
        path.chmod(0o700)
    return root


def test_payload_is_verified_before_the_upload(site: Site) -> None:
    site.hub.add(_REPO)
    release = site.release("one")
    (_payload(site, release) / "model.safetensors").write_bytes(b"other weights")
    result = site.confirm(release)
    assert result.code == 1 and "payload digest" in result.err
    assert site.hub.uploads == [] and not any("/commit/" in path for _, path in site.hub.writes)


def test_file_that_changes_during_the_upload_never_reaches_main(site: Site) -> None:
    repository = site.hub.add(_REPO)
    release = site.release("one")
    file = _payload(site, release) / "config.json"
    site.hub.at("POST", "/preupload/", "after", _then(lambda: file.write_bytes(b'{"version": 9}')))
    result = site.confirm(release)
    assert result.code == 1 and "Other content: config.json" in result.err
    assert repository.files.keys() == {".gitattributes"} and site.statuses() == ["stopped"]


def test_card_that_changes_during_the_upload_is_sent_as_confirmed(site: Site) -> None:
    site.hub.add(_REPO)
    release = site.release("one")
    [card] = (site.path / "releases").rglob("README.md")
    confirmed = card.read_bytes()

    def change() -> None:
        card.chmod(0o600)
        card.write_bytes(b"Another card")

    site.hub.at("GET", "/branches|/refs", "before", _then(change))
    assert site.confirm(release).code == 0
    assert card.read_bytes() == b"Another card"
    assert site.repository.files["README.md"] == confirmed


def _change_promotion(repository: Repository) -> None:
    repository.commits[repository.head].files.pop("config.json")


def test_receipt_needs_matching_files_at_the_final_revision(site: Site) -> None:
    repository = site.hub.add(_REPO)
    site.hub.at("POST", "/commit/main", "after", _then(lambda: _change_promotion(repository)))
    release = site.release("one")
    result = site.confirm(release)
    assert result.code == 1 and "cannot tell" in result.err and "wrote no receipt" in result.err
    assert site.statuses() == ["promoting"] and site.workspace.publishes()[0].receipt is None
    preview = site.publish(release)
    assert "cannot tell" in preview.out and site.statuses() == ["promoting"]
    assert site.publish(release, "--confirm", preview.confirm).code == 0
    assert site.statuses() == ["stopped", "published"]


def test_full_storage_leaves_a_publish_that_goes_on(site: Site) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.storage_full = True
    result = site.publish(release, "--confirm", code)
    assert result.code == 1 and "storage left" in result.err and "same command" in result.err
    assert "private-response-text" not in result.err and "signature" not in result.err
    assert site.repository.files.keys() == {".gitattributes"} and site.statuses() == ["confirmed"]
    preview = site.publish(release)
    assert "goes on with the unfinished publish" in preview.out and preview.confirm == code
    site.hub.storage_full = False
    assert site.publish(release, "--confirm", code).code == 0
    _published(site, _ONE, site.receipt())
    assert site.statuses() == ["published"]


def test_card_that_the_hub_refuses(site: Site) -> None:
    site.hub.card_error = f'"license" must be one of a list {_SECRET}'
    result = site.confirm(site.release("one"))
    assert result.code == 1 and '"license" must be one of a list' in result.err
    assert "forge release again" in result.err and _SECRET not in result.err
    assert "same command" not in result.err
    preview = site.workspace.preview_publish(site.release("one").id, to=_REPO)
    with pytest.raises(ValueError, match="must be one of a list") as caught:
        site.workspace.publish(preview)
    assert _SECRET not in str(caught.value)


# Replies that do not arrive, and commits that arrive late


def test_lost_reply_of_create_repo_needs_a_new_preview(site: Site) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.at("POST", "/repos/create", "after", lambda: True)
    result = site.publish(release, "--confirm", code)
    assert result.code == 1 and "exists now, and it was new in the preview" in result.err
    assert site.statuses() == ["stopped"] and site.repository.branches.keys() == {"main"}
    assert site.publish(release, "--confirm", code).code == 1
    assert site.confirm(release).code == 0


def test_repository_that_the_account_cannot_see(site: Site) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.taken.add(_REPO)
    result = site.publish(release, "--confirm", code)
    assert result.code == 1 and "already has a repository" in result.err
    assert site.hub.uploads == [] and site.hub.repositories == {}


@pytest.mark.parametrize("foreign", [False, True], ids=["alone", "with-a-later-commit"])
def test_lost_reply_of_the_promotion(site: Site, foreign: bool) -> None:
    repository = site.hub.add(_REPO)

    def lose() -> bool:
        if foreign:
            repository.commit("main", {"other.txt": b"other"})
        return True

    site.hub.at("POST", "/commit/main", "after", lose)
    result = site.confirm(site.release("one"))
    assert result.code == 0, result
    receipt = site.receipt()
    commit = repository.commits[receipt.revision]
    assert commit.message.startswith("Forge-Publish: ")
    assert (receipt.revision != repository.head) is foreign
    assert "other.txt" not in commit.files


def test_promotion_that_arrives_after_a_timeout(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm
    arrive = Event()
    site.hub.at("POST", "/commit/main", "before", lambda: not arrive.wait(timeout=20))
    # Long enough for the other requests on a busy machine.
    monkeypatch.setattr(hub_publish, "REQUEST_SECONDS", 3)
    result = site.publish(release, "--confirm", code)
    monkeypatch.setattr(hub_publish, "REQUEST_SECONDS", 20)
    assert result.code == 1 and "same command again" in result.err
    assert site.statuses() == ["promoting"]
    # The next start asks for the history twice before the commit is there.
    site.hub.at("GET", "/commits/main", "after", _then(lambda: None))
    site.hub.at("GET", "/commits/main", "after", _then(arrive.set))
    result = site.publish(release, "--confirm", code)
    assert result.code == 0 and "Waiting for it" in result.err
    _published(site, _ONE, site.receipt())


@pytest.mark.parametrize(
    "path", [f"/models/{_REPO}$", "/tree/", "/commits/", "/refs", "/auth-check"]
)
def test_every_wait_for_the_hub_ends(
    site: Site, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm
    ended = Event()
    for _ in range(10):
        site.hub.at("GET", path, "before", lambda: ended.wait(timeout=5))
    monkeypatch.setattr(hub_publish, "REQUEST_SECONDS", 0.3)
    monkeypatch.setattr("huggingface_hub.utils._http.time.sleep", lambda seconds: None)
    result = site.publish(release, "--confirm", code)
    assert len(site.hub.hooks) < 10
    ended.set()
    assert result.code == 1 and "Cannot reach the Hub" in result.err


def test_promotion_that_arrives_after_the_wait(site: Site) -> None:
    """The commit lands between the last look at the history and the second promotion."""
    repository = site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.at("POST", "/commit/main", "before", lambda: True)
    assert site.publish(release, "--confirm", code).code == 1
    site.pass_time()
    marker = _marker(site)
    [branch] = repository.branches.keys() - {"main"}
    files = dict(repository.commits[repository.branches[branch]].files)
    site.hub.at(
        "GET",
        "/commits/main",
        "after",
        _then(lambda: repository.commit("main", files, "Forge", marker)),
    )
    result = site.publish(release, "--confirm", code)
    assert result.code == 0, result
    _published(site, _ONE, site.receipt())


def _marker(site: Site) -> str:
    with closing(sqlite3.connect(site.path / "control.sqlite")) as db:
        plan = json.loads(db.execute("SELECT plan_json FROM publishes").fetchone()[0])
    return f"Forge-Publish: {plan['marker']}"


def test_preview_settles_a_promotion_without_a_change_on_the_hub(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm

    def fail(publish: object, log: object = None) -> None:
        raise ValueError("The process ends here")

    with monkeypatch.context() as patch:
        patch.setattr(publishing, "_wait_for_promotion", fail)
        assert site.publish(release, "--confirm", code).code == 1
    assert site.statuses() == ["promoting"]
    writes = len(site.hub.writes)
    with sqlite3.connect(site.path / "control.sqlite") as db:
        same = site.publish(release)
        assert "Its receipt is saved now" in same.out and "nothing to publish" in same.out
        # Take the receipt away again, so that a preview of another release finds it too.
        db.execute("UPDATE publishes SET status = 'promoting', receipt_json = NULL")
    db.close()
    preview = site.publish(site.release("two"))
    assert "Its receipt is saved now" in preview.out
    assert "a staging branch that was left over" in preview.out
    assert site.statuses() == ["published"] and len(site.hub.writes) == writes
    assert len(site.repository.branches) == 2
    assert site.publish(site.release("two"), "--confirm", preview.confirm).code == 0
    assert site.repository.branches.keys() == {"main"}


def test_unfinished_promotion_comes_before_another_release(site: Site) -> None:
    repository = site.hub.add(_REPO)
    release, other = site.release("one"), site.release("two")
    code = site.publish(release).confirm
    other_code = site.publish(other).confirm
    site.hub.at("POST", "/commit/main", "before", lambda: True)
    assert site.publish(release, "--confirm", code).code == 1
    command = f"forge publish {release.id[:12]} --to {_REPO} --confirm {code}"
    for result in (site.publish(other), site.publish(other, "--confirm", other_code)):
        assert result.code == 1 and command in result.err
    assert site.publish(release).confirm == code
    assert repository.files.keys() == {".gitattributes"} and site.statuses() == ["promoting"]
    site.pass_time()
    assert site.publish(release, "--confirm", code).code == 0
    _published(site, _ONE, site.receipt())


def test_foreign_commit_after_a_promotion_that_never_arrived(site: Site) -> None:
    repository = site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.at("POST", "/commit/main", "before", lambda: True)
    assert site.publish(release, "--confirm", code).code == 1
    repository.commit("main", {"other.txt": b"other"})
    preview = site.publish(release)
    assert "ended." in preview.out and "other commits now" in preview.out
    assert "Preview it again" not in preview.out
    assert f"Main        at {repository.head}" in preview.out
    assert site.statuses() == ["stopped"]
    assert site.publish(release, "--confirm", preview.confirm).code == 0
    assert repository.branches.keys() == {"main"}


@pytest.mark.parametrize("history", ["squashed", "other-parent"])
def test_history_that_proves_nothing_keeps_the_publish_open(site: Site, history: str) -> None:
    repository = site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.at("POST", "/commit/main", "before", lambda: True)
    assert site.publish(release, "--confirm", code).code == 1
    [branch] = repository.branches.keys() - {"main"}
    files = dict(repository.commits[repository.branches[branch]].files)
    if history == "squashed":
        repository.branches.pop("main")
        repository.commit("main", files, "squashed")
    else:
        repository.commit("main", {"other.txt": b"other"})
        repository.commit("main", {**files, "other.txt": None}, "copied", _marker(site))
    result = site.publish(release, "--confirm", code)
    assert result.code == 1 and "cannot tell" in result.err
    preview = site.publish(site.release("two"))
    assert "cannot tell" in preview.out and "Confirming ends that publish" in preview.out
    assert site.statuses() == ["promoting"]
    # main has the files of the first release, so its preview has no code that could end the row.
    assert "ended now" in site.publish(release).out
    assert site.statuses() == ["stopped"]


def test_repository_that_was_made_again_replaces_the_open_publish(site: Site) -> None:
    site.hub.add(_REPO)
    release = site.release("one")
    code = site.publish(release).confirm
    site.hub.at("POST", "/commit/main", "before", lambda: True)
    assert site.publish(release, "--confirm", code).code == 1
    del site.hub.repositories["model", _REPO]
    for options in ((), ("--confirm", code)):
        gone = site.publish(release, *options)
        assert gone.code == 1 and "create a private one" in gone.err
    again = site.hub.add(_REPO)
    files = again.files
    again.branches.pop("main")
    again.commit("main", files, "made again")
    assert site.confirm(release).code == 0
    first, second = site.workspace.publishes()
    assert (first.status, second.status) == ("stopped", "published")
    assert first.receipt is None and "cannot tell" in str(first.error)
    _published(site, _ONE, site.receipt())


def test_deleted_repository_gets_the_release_again(site: Site) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    assert site.publish(release, "--confirm", code).code == 0
    first = site.receipt()
    del site.hub.repositories["model", _REPO]
    # A repository that is new again gives the same facts, so also the same code.
    assert site.publish(release).confirm == code
    assert site.publish(release, "--confirm", code).code == 0
    assert site.statuses() == ["published", "published"]
    assert site.receipt().publish_id != first.publish_id
    _published(site, _ONE, site.receipt())


@pytest.mark.parametrize("rules", ["RULES_VERSION", "LICENCE_RULES_VERSION"])
def test_release_checked_with_other_rules_is_refused(
    site: Site, monkeypatch: pytest.MonkeyPatch, rules: str
) -> None:
    release = site.release("one")
    site.hub.storage_full = True
    code = site.publish(release).confirm
    assert site.publish(release, "--confirm", code).code == 1
    site.hub.storage_full = False
    monkeypatch.setattr(publishing, rules, "2")
    for options in ((), ("--confirm", code), ("--override", "a", "--reason", "Fine")):
        result = site.publish(release, *options)
        assert result.code == 1 and "Run forge release again" in result.err
    assert site.hub.uploads == []


def test_copy_of_the_mark_does_not_hide_the_promotion(site: Site) -> None:
    repository = site.hub.add(_REPO)

    def copy_mark() -> bool:
        message = repository.commits[repository.head].message
        repository.commit("main", {"other.txt": b"other"}, "picked", message)
        return True

    site.hub.at("POST", "/commit/main", "after", copy_mark)
    assert site.confirm(site.release("one")).code == 0
    revision = site.receipt().revision
    assert revision == repository.commits[repository.head].parent


# Rows, branches and locks


def test_new_release_replaces_a_staged_one(site: Site) -> None:
    site.hub.add(_REPO)
    one, two = site.release("one"), site.release("two")
    site.hub.storage_full = True
    assert site.confirm(one).code == 1
    site.hub.storage_full = False
    [old] = site.repository.branches.keys() - {"main"}
    preview = site.publish(two)
    assert "replaces the unfinished publish" in preview.out and old in site.repository.branches
    assert site.publish(two, "--confirm", preview.confirm).code == 0
    assert site.statuses() == ["stopped", "published"]
    _published(site, _TWO, site.receipt())


def test_another_release_uses_the_repository_that_a_failed_publish_created(site: Site) -> None:
    site.hub.storage_full = True
    assert site.confirm(site.release("one")).code == 1
    site.hub.storage_full = False
    assert site.statuses() == ["confirmed"] and site.repository.files.keys() == {".gitattributes"}
    second = site.release("two")
    preview = site.publish(second)
    assert "(model)" in preview.out and "replaces the unfinished publish" in preview.out
    assert site.publish(second, "--confirm", preview.confirm).code == 0
    assert site.statuses() == ["stopped", "published"]
    _published(site, _TWO, site.receipt())


def test_new_release_replaces_one_that_was_staged(site: Site) -> None:
    repository = site.hub.add(_REPO)

    first, second = site.release("one"), site.release("two")
    code = site.publish(first).confirm
    save = publishing._Publish.save

    def save_and_hide(
        publish: publishing._Publish,
        status: PublishStatus,
        *,
        staged_revision: str | None = None,
    ) -> None:
        save(publish, status, staged_revision=staged_revision)
        if status == "staged":
            # The last check before the promotion does not see the repository.
            del site.hub.repositories["model", _REPO]

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(publishing._Publish, "save", save_and_hide)
        assert site.publish(first, "--confirm", code).code == 1
    site.hub.repositories["model", _REPO] = repository
    assert site.statuses() == ["staged"]
    assert site.confirm(second).code == 0
    assert site.statuses() == ["stopped", "published"]
    _published(site, _TWO, site.receipt())


def test_staging_branch_that_cannot_be_deleted_is_named_and_deleted_later(site: Site) -> None:
    site.hub.add(_REPO)
    site.hub.at("DELETE", "/branch/", "before", lambda: True)
    first = site.confirm(site.release("one"))
    assert first.code == 0 and "could not clean up its staging branches" in first.err
    [left] = site.repository.branches.keys() - {"main"}
    site.repository.branches["forge-of-somebody-else"] = site.repository.head
    second = site.release("two")
    assert left in site.publish(second).out
    assert site.confirm(second).code == 0
    assert site.repository.branches.keys() == {"main", "forge-of-somebody-else"}


def test_state_allows_one_open_publish_for_a_repository(site: Site) -> None:
    state = StateStore(site.path)
    place = {"release_id": "a" * 64, "endpoint": "e", "repo_type": "model", "plan_json": "{}"}
    with controller_lock(site.path):
        state.prepare_publishes()
        state.add_publish("one", repo_id="a/b", **place)
        with pytest.raises(sqlite3.IntegrityError):
            state.add_publish("two", repo_id="a/b", **place)
        state.save_publish("one", "stopped", error="Ended")
        state.add_publish("two", repo_id="a/b", **place)


def test_publish_needs_the_workspace_lock(site: Site) -> None:
    release = site.release("one")
    preview = site.workspace.preview_publish(release.id, to=_REPO)
    with controller_lock(site.path):
        assert site.publish(release).code == 0
        with pytest.raises(ControllerBusy):
            site.workspace.publish(preview)
    assert site.hub.writes == []


# Secrets


def test_output_and_state_hide_secrets(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(site.hub, "token", _TOKEN)
    release = site.release("named")
    findings = [item.id for item in release.body.findings]
    results = [site.publish(release, "--files")]
    for finding in findings:
        results.append(site.publish(release, "--override", finding, "--reason", f"Is {_SECRET}"))
    results.append(site.publish(release, "--files"))
    results.append(site.publish(release, "--confirm", results[-1].confirm))
    assert results[-1].code == 0 and "[secret].safetensors" in results[-2].out
    results.append(site.forge("releases"))
    results.append(site.forge("releases", "--json"))
    # The full release of another model deletes the file, and its preview names it.
    results.append(site.publish(site.release("one"), to=_REPO))
    assert "Deletes     1 file\n  [secret].safetensors" in results[-1].out
    for result in results:
        assert _SECRET not in result.out + result.err
        assert _TOKEN not in result.out + result.err
        assert "signature" not in result.err
    assert f"{_SECRET}.safetensors" in site.repository.files
    for commit in site.repository.commits.values():
        assert _SECRET not in commit.title + commit.message
    assert _TOKEN.encode() not in (site.path / "control.sqlite").read_bytes()


def test_logs_and_progress_bars_hide_a_secret_in_a_file_name(
    site: Site, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    release = site.release("named")
    for finding in release.body.findings:
        site.publish(release, "--override", finding.id, "--reason", "Fine")
    code = site.publish(release).confirm
    # The package has a class with the name of this module.
    bars = sys.modules["huggingface_hub.utils.tqdm"]
    monkeypatch.setattr(bars, "HF_HUB_DISABLE_PROGRESS_BARS", False)
    result = site.publish(release, "--confirm", code)
    assert result.code == 1 and "Unset that variable" in result.err
    assert site.hub.uploads == [] and _SECRET not in result.err
    monkeypatch.setattr(bars, "HF_HUB_DISABLE_PROGRESS_BARS", None)
    with caplog.at_level(logging.DEBUG, logger="huggingface_hub"):
        assert site.publish(release, "--confirm", code).code == 0
    assert "LFS file" in caplog.text and _SECRET not in caplog.text


def test_damaged_payload_hides_a_secret_in_its_name(site: Site) -> None:
    release = site.release("named")
    for finding in release.body.findings:
        site.publish(release, "--override", finding.id, "--reason", "Fine")
    preview = site.workspace.preview_publish(release.id, to=_REPO)
    (_payload(site, release) / f"{_SECRET}.safetensors").write_bytes(b"changed")
    with pytest.raises(ValueError, match=r"mismatch: \[secret\]\.safetensors") as caught:
        site.workspace.publish(preview)
    assert _SECRET not in str(caught.value)


def test_errors_hide_a_secret_in_a_file_name(site: Site) -> None:
    release = site.release("named")
    for finding in release.body.findings:
        site.publish(release, "--override", finding.id, "--reason", "Fine")
    repository = site.hub.add(_REPO)
    repository.commit("main", {".gitignore": f"{_SECRET}.safetensors".encode()})
    preview = site.workspace.preview_publish(release.id, to=_REPO)
    with pytest.raises(ValueError, match=r"Missing: \[secret\]\.safetensors") as caught:
        site.workspace.publish(preview)
    assert _SECRET not in str(caught.value)
    assert _SECRET not in str(site.workspace.publishes()[0].error)
    repository.commit("main", {f"{_SECRET}.safetensors/file": b"old"})
    with pytest.raises(ValueError, match="a folder") as caught:
        site.workspace.preview_publish(release.id, to=_REPO)
    assert _SECRET not in str(caught.value)


# A real process that ends at each step


@pytest.mark.parametrize(
    ("method", "path", "moment"),
    [
        ("POST", "/repos/create", "before"),
        ("POST", "/repos/create", "after"),
        ("PUT", "/storage/", "before"),
        ("POST", "/commit/forge-", "after"),
        ("POST", "/commit/main", "before"),
        ("POST", "/commit/main", "after"),
        ("GET", "/commits/main", "before"),
        ("DELETE", "/branch/forge-", "before"),
    ],
    ids=[
        "saved",
        "created",
        "uploading",
        "uploaded",
        "before-promotion",
        "during-promotion",
        "promoted",
        "receipt",
    ],
)
def test_killed_process_is_settled_by_the_next_one(
    site: Site, method: str, path: str, moment: Moment
) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    reached, killed = Event(), Event()

    def hold() -> bool:
        reached.set()
        killed.wait(timeout=60)
        return True

    site.hub.at(method, path, moment, hold)
    command = ("publish", release.id, "--to", _REPO, "--confirm")
    process = site.process(*command, code)
    assert reached.wait(timeout=60), process.communicate(timeout=5)
    process.send_signal(signal.SIGKILL)
    process.communicate(timeout=20)
    killed.set()
    if (path, moment) == ("/commit/main", "before"):
        site.pass_time()

    second = site.process(*command, code)
    out, err = second.communicate(timeout=60)
    if (path, moment) == ("/repos/create", "after"):
        assert second.returncode == 1 and "exists now" in err
        out = site.confirm(release).out
    else:
        assert second.returncode == 0, (out, err)
    receipt = site.receipt()
    assert receipt.revision in out
    _published(site, _ONE, receipt)
    assert len(site.hub.uploads) == 1
    assert site.statuses().count("published") == 1


def test_interrupt_leaves_a_publish_that_goes_on(site: Site) -> None:
    release = site.release("one")
    code = site.publish(release).confirm
    reached, stopped = Event(), Event()

    def hold() -> bool:
        reached.set()
        stopped.wait(timeout=60)
        return True

    site.hub.at("PUT", "/storage/", "before", hold)
    process = site.process("publish", release.id, "--to", _REPO, "--confirm", code)
    assert reached.wait(timeout=60)
    time.sleep(0.1)
    process.send_signal(signal.SIGINT)
    stopped.set()
    _, err = process.communicate(timeout=60)
    assert process.returncode == 130 and "Run the same command again" in err
    assert "Traceback" not in err
    assert site.publish(release, "--confirm", code).code == 0
    _published(site, _ONE, site.receipt())


def test_preview_record_round_trips(site: Site) -> None:
    preview = site.workspace.preview_publish(site.release("one").id, to=_REPO)
    assert PublishPreview.model_validate_json(preview.model_dump_json()).code == preview.code


def test_publish_excludes_the_tracked_source_path(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    # This client can reach only the loopback stand-in installed by site.
    monkeypatch.setattr(constants, "HF_HUB_OFFLINE", False)
    source = site.root / "private-training-path" / "rows.txt"
    source.parent.mkdir()
    source.write_text("synthetic input")
    steps = site.root / "tracked_steps.py"
    steps.write_text(
        "from pathlib import Path\n"
        "from mivern_forge import ModelExport, current_task_context\n"
        "def model(data: Path) -> ModelExport:\n"
        "    root = current_task_context().workdir / 'model'\n"
        "    root.mkdir()\n"
        "    (root / 'weights.bin').write_bytes(data.read_bytes())\n"
        "    return ModelExport(root)\n"
    )
    pipeline = site.root / "tracked.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: tracked-release\n"
        "adapters: {files: {type: files}}\nsteps:\n"
        f"  data: {{operation: files.read, inputs: {{path: '{source}'}}}}\n"
        "  train:\n    operation: {python: './tracked_steps.py:model'}\n"
        "    inputs: {data: step://data/result}\n"
    )
    ran = site.forge("run", str(pipeline), "--run-id", "tracked")
    assert ran.code == 0, ran
    assert str(source) in json.dumps(site.workspace.run("tracked").source)

    card = site.root / "tracked-card.md"
    card.write_text("---\nlicense: mit\n---\n# Synthetic model\n")
    bundle = site.workspace.release("tracked", model="train", card=card)
    release = site.path / "releases" / bundle.id
    for name in ("release.json", "README.md"):
        assert b"private-training-path" not in (release / name).read_bytes()
    for finding in bundle.body.findings:
        site.workspace.override_finding(bundle.id, finding.id, to=_REPO, reason="Synthetic input")
    sent = site.confirm(bundle)
    assert sent.code == 0, sent
    assert all(b"private-training-path" not in data for data in site.repository.files.values())
    assert all(b"private-training-path" not in data for data in site.hub.storage.values())
