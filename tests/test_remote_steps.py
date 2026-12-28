"""Runs whose steps go to a provider. The fake provider runs the real worker on this machine."""

from __future__ import annotations

import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import pytest
import yaml
from pydantic import JsonValue
from remote_fakes import APP_KIND, CALL_KIND, FakeFiles, FakeProvider, install_fake_location

from mivern_forge import Workspace
from mivern_forge.cli import main
from mivern_forge.cli_table import COMMANDS, Argument
from mivern_forge.compute import provider_rules, remote_follow, targets
from mivern_forge.compute.inventory import RequestCheck
from mivern_forge.compute.modal_limits import FINISH_MARGIN_SECONDS
from mivern_forge.compute.modal_logs import LogView
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.records import ComputeRequest
from mivern_forge.compute.remote import (
    JobNotStarted,
    Note,
    ProviderRefused,
    ProviderUnavailable,
    RemoteJob,
    RemoteTarget,
    SaveId,
)
from mivern_forge.compute.targets import open_profile as dispatch_profile
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline import runner
from mivern_forge.pipeline.state import Location, StateStore
from mivern_forge.workspace import AttemptRecord, ResultRecord

IMAGE = f"registry.example/trainer@sha256:{'a' * 64}"
_STEPS = """
import os
import time
from pathlib import Path


def numbers() -> list[int]:
    return [1, 2]


def total(values: list[int]) -> int:
    return sum(values)


def double(value: int) -> int:
    return value * 2


def gate(value: int, folder: str) -> int:
    if not Path(folder, "ready").exists():
        raise ValueError("The gate is closed")
    return value


def later(folder: str) -> list[int]:
    while not Path(folder, "ready").exists():
        time.sleep(0.02)
    return [1, 2]


def fail(folder: str = "") -> int:
    if folder:
        while not list(Path(folder).glob("*.ran")):
            time.sleep(0.02)
    raise ValueError("The loss is not a number")


def fail_late(folder: str) -> int:
    Path(folder, "late.ran").touch()
    while not Path(folder, "stop").exists():
        time.sleep(0.02)
    raise ValueError("The loss is not a number")


def wait(folder: str) -> int:
    Path(folder, f"{os.getpid()}.ran").touch()
    while not Path(folder, "go").exists():
        time.sleep(0.02)
    return 1
"""


class Project:
    """A project with its workspace and its fake providers, one for each Volume."""

    def __init__(self, folder: Path) -> None:
        self.root = folder / "project"
        self.shared = folder / "shared"
        self.workspace = folder / "runs"
        self.providers = folder / "providers"
        self.root.mkdir()
        self.shared.mkdir()
        self._opened: dict[str, FakeProvider] = {}
        self.provider = self.volume("data")
        (self.root / "steps.py").write_text(_STEPS)
        self.profile()

    def volume(self, name: str) -> FakeProvider:
        if name not in self._opened:
            self._opened[name] = FakeProvider(self.providers / name)
        return self._opened[name]

    def open_profile(self, profile: ModalProfile) -> RemoteTarget:
        provider = self.volume(profile.volume)
        return RemoteTarget(provider, provider.files, FINISH_MARGIN_SECONDS)

    def close(self) -> None:
        for provider in self._opened.values():
            provider.close()

    def profile(self, **settings: object) -> None:
        document = {"provider": "modal", "volume": "data", "image": IMAGE, "max_queue_time": 60}
        (self.root / "profile.yaml").write_text(yaml.safe_dump(document | settings))

    def pipeline(self, name: str = "x", concurrency: int = 1, **steps: dict[str, Any]) -> None:
        document = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": name,
            "executor": {"type": "local", "concurrency": concurrency},
            "steps": {
                step: {**settings, "operation": {"python": f"./steps.py:{settings['operation']}"}}
                for step, settings in steps.items()
            },
        }
        (self.root / f"{name}.yaml").write_text(yaml.safe_dump(document, sort_keys=False))

    def command(
        self, run_id: str, *options: str, name: str = "x", remote: bool = True
    ) -> list[str]:
        profile = ("--profile", str(self.root / "profile.yaml"), "--allow-modal")
        workspace = ("--workspace", str(self.workspace))
        file = str(self.root / f"{name}.yaml")
        return ["run", file, *workspace, "--run-id", run_id, *(profile if remote else ()), *options]

    def start(self, *arguments: str, die: str = "") -> subprocess.Popen[str]:
        """Start a real Forge process with the fake provider."""
        script = Path(__file__).with_name("remote_forge.py")
        return subprocess.Popen(
            (sys.executable, str(script), *arguments),
            env={**os.environ, "FORGE_PROVIDERS": str(self.providers), "FORGE_DIE": die},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def die(self, point: str, run_id: str = "one") -> None:
        """Run until Forge is killed at a point of the submit."""
        with self.start(*self.command(run_id), die=point) as forge:
            out, err = forge.communicate(timeout=60)
        assert forge.returncode == -signal.SIGKILL, (out, err)

    def jobs(self) -> int:
        """Return how many jobs were submitted. Each one costs money."""
        return len(list(self.providers.glob("*/jobs/fc-*")))

    def call(self) -> str:
        """Wait for the one job that has not ended yet."""
        until(lambda: len(self._active()) == 1)
        return self._active()[0]

    def _active(self) -> list[str]:
        return [
            path.name
            for path in (self.provider.root / "jobs").glob("fc-*")
            if not (path / "result.json").exists()
        ]

    def go(self) -> None:
        (self.shared / "go").touch()

    def ran(self) -> int:
        return len(list(self.shared.glob("*.ran")))

    def until_ran(self, count: int = 1) -> None:
        until(lambda: self.ran() >= count)

    def attempts(self, step: str = "fit", run_id: str = "one") -> tuple[AttemptRecord, ...]:
        return Workspace(self.workspace).run(run_id).steps[step].attempts

    def causes(self, step: str = "fit", run_id: str = "one") -> list[tuple[str | None, str]]:
        return [(item.cause, item.status) for item in self.attempts(step, run_id)]

    def status(self, run_id: str = "one") -> str:
        return Workspace(self.workspace).run(run_id).status

    def result(self, step: str = "fit", run_id: str = "one") -> ResultRecord:
        result = Workspace(self.workspace).run(run_id).steps[step].result
        assert result is not None
        return result

    def payload(self, step: str = "fit", run_id: str = "one") -> Path:
        """Return the file of a step's output in the Volume or in the workspace."""
        result = self.result(step, run_id)
        root = self.workspace / "artifacts"
        if result.location is not None:
            root = self.providers / str(result.location["volume"]) / "volume"
        (payload,) = (root / result.outputs["result"].path / "payload").iterdir()
        return payload

    def value(self, step: str = "fit", run_id: str = "one") -> object:
        return json.loads(self.payload(step, run_id).read_text())

    def events(self, event: str, run_id: str = "one") -> list[str]:
        try:
            logs = Workspace(self.workspace).logs(run_id, limit=1000)
        except ValueError:  # Another process has not registered the run yet.
            return []
        return [item.detail for item in logs if item.event == event]


class Forge:
    """Run forge commands in this process."""

    def __init__(self, project: Project, capsys: pytest.CaptureFixture[str]) -> None:
        self._project = project
        self._capsys = capsys

    def __call__(self, *arguments: str, code: int = 0) -> str:
        self._capsys.readouterr()
        found = main(list(arguments))
        out, err = self._capsys.readouterr()
        assert found == code, f"exit code {found}\n{out}\n{err}"
        return out + err

    def run(self, run_id: str = "one", *options: str, code: int = 0, **command: Any) -> str:
        return self(*self._project.command(run_id, *options, **command), code=code)

    def resume(self, run_id: str = "one", *, code: int = 0) -> str:
        return self.run(run_id, "--resume", code=code)

    def retry(self, *options: str, step: str = "fit", code: int = 0) -> str:
        workspace = str(self._project.workspace)
        source = Workspace(self._project.workspace).run("one").source or {}
        authority = ("--allow-modal",) if source.get("profile") or "--profile" in options else ()
        return self("retry", "one", step, "--workspace", workspace, *authority, *options, code=code)

    def cancel(self, run_id: str = "one") -> str:
        return self("cancel", run_id, "--workspace", str(self._project.workspace))


def until(condition: Callable[[], bool], timeout: float = 40) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.02)


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Project]:
    (tmp_path / "modal.toml").touch()
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(tmp_path / "modal.toml"))
    for name in ("MODAL_TOKEN_ID", "MODAL_TOKEN_SECRET", "HF_TOKEN", "HUGGING_FACE_HUB_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    project = Project(tmp_path)
    install_fake_location(monkeypatch)
    monkeypatch.setattr(targets, "open_profile", project.open_profile)
    monkeypatch.setattr(remote_follow, "LOOKUP_SECONDS", 1)
    yield project
    project.close()


@pytest.fixture
def forge(project: Project, capsys: pytest.CaptureFixture[str]) -> Forge:
    return Forge(project, capsys)


def remote(operation: str, **settings: Any) -> dict[str, Any]:
    return {"operation": operation, "compute": {"max_duration": 60}, **settings}


def waiting(project: Project, **settings: Any) -> dict[str, Any]:
    return remote("wait", inputs={"folder": str(project.shared)}, **settings)


NUMBERS = {"operation": "numbers"}
VALUES = {"inputs": {"values": "step://data/result"}}


# G1. Completion is an accepted result.


def test_remote_path_check_preserves_the_reused_steps_file_warning(
    project: Project, forge: Forge
) -> None:
    moved = project.workspace.with_name("moved")
    moved.mkdir()
    file = moved / "data.csv"
    file.write_text("label\ncat\n")
    with (project.root / "steps.py").open("a") as steps:
        steps.write("\n\ndef size(file: str) -> int:\n    return Path(file).stat().st_size\n")
    project.pipeline(fit=remote("size", inputs={"file": str(file)}, cache="reuse"))
    arguments = (
        "plan",
        str(project.root / "x.yaml"),
        "--profile",
        str(project.root / "profile.yaml"),
    )

    planned = forge(*arguments, "--workspace", str(project.workspace))
    assert "remote worker cannot reach that path" in planned
    assert "Forge does not see changes" not in planned
    assert forge.run("one", "--json").count("remote worker cannot reach that path") == 1

    # The saved result now belongs to a workspace that contains the literal file.
    for child in project.workspace.iterdir():
        child.rename(moved / child.name)
    project.workspace = moved

    planned = forge(*arguments, "--workspace", str(moved))
    assert '"status": "reuses"' in planned
    assert "Forge does not see changes to this file" in planned
    assert "remote worker cannot reach that path" not in planned
    assert "remote worker cannot reach that path" not in forge.run("two")
    assert project.jobs() == 1


@pytest.mark.parametrize(
    "change",
    [
        "invalid_at='now', invalid_reason='corrupt'",
        "reusable=0",
        "run_id=NULL, step=NULL",  # A result from the first version of the state file.
    ],
)
def test_a_waiting_step_can_keep_its_result_in_a_moved_workspace(
    project: Project, forge: Forge, change: str
) -> None:
    moved = project.workspace.with_name("moved")
    with (project.root / "steps.py").open("a") as steps:
        steps.write(
            "\n\ndef one() -> int:\n    return 1\n"
            "\n\ndef name(count: int, path: str) -> str:\n    return path * count\n"
        )
    inputs = {"count": "step://count/result", "path": str(moved / "data.csv")}
    project.pipeline(
        count={"operation": "one", "cache": "never"},
        fit=remote("name", inputs=inputs, cache="reuse"),
    )
    forge.run("one")
    project.workspace.rename(moved)
    project.workspace = moved
    forge.run("two")
    assert project.jobs() == 1
    with closing(sqlite3.connect(moved / "control.sqlite")) as db, db:
        db.execute(f"UPDATE results SET {change} WHERE step='fit'")
    assert "holds a path in the workspace" in forge.run("three", code=1)
    assert {run.run_id for run in Workspace(moved).runs()} == {"one", "two"}


def test_resume_follows_an_existing_job_before_checking_new_jobs(
    project: Project, forge: Forge
) -> None:
    moved = project.workspace.with_name("moved")
    moved.mkdir()
    project.pipeline(
        fit={
            "operation": "wait",
            "inputs": {"folder": str(moved)},
            "compute": {"max_duration": "1m"},
        },
    )
    with project.start(*project.command("one")) as controller:
        until(lambda: next(moved.glob("*.ran"), None) is not None)
        controller.kill()
        controller.communicate(timeout=10)
    for child in project.workspace.iterdir():
        child.rename(moved / child.name)
    project.workspace = moved

    (moved / "go").touch()
    assert "holds a path in the workspace" not in forge.resume()
    assert project.jobs() == 1


def test_resume_recovers_a_write_that_a_killed_forge_left(project: Project, forge: Forge) -> None:
    (project.shared / "ready").touch()
    project.pipeline(
        fit={
            "operation": "gate",
            "inputs": {"value": 2, "folder": str(project.shared)},
            "compute": {"max_duration": "1m"},
        },
    )
    forge.run()
    killed = (
        "import os, signal, sqlite3, sys\n"
        "db = sqlite3.connect(sys.argv[1])\n"
        "db.execute('PRAGMA cache_size=2')\n"
        "db.execute('BEGIN IMMEDIATE')\n"
        "db.execute('UPDATE runs SET plan_json=?', ('x' * 100_000,))\n"
        "os.kill(os.getpid(), signal.SIGKILL)\n"
    )
    control = project.workspace / "control.sqlite"
    subprocess.run([sys.executable, "-c", killed, str(control)], timeout=20, check=False)
    journal = control.with_name("control.sqlite-journal")
    assert journal.exists()

    forge.resume()
    assert not journal.exists()
    assert project.value("fit") == 2


def test_retry_checks_remote_paths_only_when_building_the_job(
    project: Project, forge: Forge
) -> None:
    moved = project.workspace.with_name("moved")
    project.pipeline(
        prepare={"operation": "gate", "inputs": {"value": 1, "folder": str(project.shared)}},
        fit={
            "operation": "gate",
            "inputs": {"value": 2, "folder": str(moved / "data")},
            "compute": {"max_duration": "1m"},
            "needs": ["prepare"],
        },
    )
    assert "The gate is closed" in forge.run(code=1)
    project.workspace.rename(moved)
    project.workspace = moved
    (project.shared / "ready").touch()
    report = forge.retry("--yes", step="prepare", code=1)
    assert f"holds a path in the workspace {moved}" in report
    assert len(project.attempts("prepare")) == 2
    assert project.value("prepare") == 1
    assert project.jobs() == 0


def test_workspace_path_in_upstream_each_value_fails_when_building_job(
    project: Project, forge: Forge
) -> None:
    project.pipeline(
        listing={"operation": "one_path", "inputs": {"path": str(project.workspace / "items")}},
        fit={
            "operation": "path_length",
            "each": {"path": "step://listing/result"},
            "compute": {"max_duration": "1m"},
            "replay_safe": True,
        },
    )
    (project.root / "steps.py").write_text(
        "def one_path(path: str) -> list[str]:\n    return [path]\n"
        "\n\ndef path_length(path: str) -> int:\n    return len(path)\n"
    )
    plan = forge(
        "plan",
        str(project.root / "x.yaml"),
        "--profile",
        str(project.root / "profile.yaml"),
        "--workspace",
        str(project.workspace),
    )
    assert "holds a path" not in plan
    report = forge.run(code=1)
    assert (
        f"fit:0.semantic_parameters.binding.path holds a path in the workspace {project.workspace}"
        in report
    )
    assert project.value("listing") == [str(project.workspace / "items")]
    assert "a path on this machine" not in report
    assert project.jobs() == 0


def test_g1_run_with_remote_and_local_steps(project: Project, forge: Forge) -> None:
    project.pipeline(
        data=NUMBERS,
        fit=remote("total", **VALUES),
        again=remote("double", inputs={"value": "step://fit/result"}),
        report={"operation": "double", "inputs": {"value": "step://again/result"}},
    )
    output = forge.run()
    assert output.index("fit     started   on fake") < output.index("fit     sent      on fake")
    assert [project.value(step) for step in ("fit", "again", "report")] == [3, 6, 12]
    assert project.jobs() == 2
    store = project.workspace / "artifacts"
    # Only the input of the local step came back, and only that of the local producer went out.
    (copy,) = (store / "copies").iterdir()
    assert copy.name == project.result("again").outputs["result"].artifact_id
    (sent,) = (project.provider.root / "volume/copies").iterdir()
    assert sent.name == project.result("data").outputs["result"].artifact_id
    assert project.result("report").location is None

    (attempt,) = project.attempts()
    assert attempt.adapter == "fake" and attempt.location is not None
    assert attempt.location == {"kind": "fake-volume", **project.provider.files.identity}
    assert [entry["kind"] for entry in attempt.provider_ids or ()] == [APP_KIND, CALL_KIND]
    assert attempt.start_by is not None and attempt.deadline is not None
    assert attempt.request is not None and attempt.request["settle_seconds"] == 0
    shown = forge("show", "one", "--workspace", str(project.workspace))
    assert f"runs at fake, files in fake-volume (id {attempt.location['id']}, volume data)" in shown
    assert f"{CALL_KIND}  fc-" in shown and "last seen " in shown

    # A saved result needs no job and no second download.
    forge.resume()
    assert project.jobs() == 2


def test_g1_success_without_a_receipt_is_unknown(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(delays={"receipt.json": None})
    assert "The provider said" in forge.run(code=1)
    (attempt,) = project.attempts()
    assert attempt.status == "unknown" and attempt.ended_at is not None
    assert "cannot use its files" in forge.resume(code=1)
    project.provider.change(delays={})
    forge.resume()
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


def test_g1_late_receipt_needs_no_second_job(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers", replay_safe=True))
    project.provider.change(delays={"receipt.json": 3}, settle_seconds=20)
    forge.run()
    assert project.jobs() == 1


def test_g1_unmeasured_wait_is_unknown(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("fail", replay_safe=True))
    project.provider.change(settle_seconds=None)
    assert "does not know how long an upload" in forge.run(code=1)
    assert project.causes() == [("first", "unknown")]
    # A later measurement settles the step without a new job.
    project.provider.change(settle_seconds=0)
    assert "The loss is not a number" in forge.resume(code=1)
    assert project.attempts()[0].outcome_class == "code-failure"
    assert project.jobs() == 1


def test_g1_missing_file_reads_as_unknown(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(delays={"payload/value.json": None})
    assert "missing or has the wrong size" in forge.run(code=1)
    assert project.causes() == [("first", "unknown")]
    project.provider.change(delays={})
    forge.resume()
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


def test_g1_receipt_of_a_replaced_attempt_is_ignored(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(delays={"receipt.json": None})
    forge.run(code=1)
    old = project.attempts()[0].attempt_id
    (receipt,) = (project.provider.root / "volume/attempts" / old).glob("gen-*/receipt.json")
    project.provider.change(delays={f"{receipt.parent.name}/receipt.json": None})
    forge.retry("--yes")
    project.provider.change(delays={})
    forge.resume()
    assert project.causes() == [("first", "failed"), ("approved", "succeeded")]
    assert project.result().attempt_id == project.attempts()[1].attempt_id
    assert project.jobs() == 2


def test_g1_finished_step_leaves_no_job(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(hold_end=True)  # The container stays alive after the receipt.
    forge.run()
    (call,) = (path.name for path in (project.provider.root / "jobs").glob("fc-*"))
    assert project.provider.wait(call).provider == "The app was stopped"
    # A provider that does not answer cannot take the result away.
    project.provider.change(silent=("cancel",))
    assert "could not stop its job" in forge.run("two")
    assert project.status("two") == "succeeded"
    project.provider.change(silent=(), hold_end=False)


def test_g1_silent_provider_is_no_failure(project: Project) -> None:
    project.pipeline(fit=waiting(project))
    with project.start(*project.command("one")) as forge:
        project.until_ran()
        project.provider.change(silent=("status", "list", "read"))
        project.go()
        until(lambda: bool(project.events("waiting")))
        time.sleep(3)
        project.provider.change(silent=())
        _, err = forge.communicate(timeout=60)
    assert forge.returncode == 0, err
    assert err.count("Forge cannot see the job of the step now") == 1
    assert project.jobs() == 1


# G2. One accepted result per run and result key.


def test_g2_one_accepted_result(project: Project) -> None:
    project.pipeline(fit=waiting(project, replay_safe=True))
    with project.start(*project.command("one")) as forge:
        project.until_ran()
        project.provider.start_again(project.call())
        project.until_ran(2)
        project.go()
        _, err = forge.communicate(timeout=60)
    assert forge.returncode == 0, err
    folder = project.provider.root / "volume/attempts" / project.attempts()[0].attempt_id
    # Forge stops the job after the first receipt, so the second one can be missing.
    assert list(folder.glob("gen-*/receipt.json"))
    with StateStore(project.workspace).connection() as db:
        assert db.execute("SELECT COUNT(*) FROM results").fetchone()[0] == 1


# G3. Verify before use, and reuse across runs.


def _gated(project: Project, consumer: dict[str, Any], **producer: Any) -> None:
    """Plan a consumer that fails until ``ready`` exists, so a test can change its input."""
    inputs = {"value": "step://fit/result", "folder": str(project.shared)}
    project.pipeline(
        data=NUMBERS,
        fit=remote("total", **VALUES, replay_safe=True, **producer),
        use={**consumer, "operation": "gate", "inputs": inputs},
    )


@pytest.mark.parametrize("consumer", [{"compute": {"max_duration": 60}}, {}])
def test_g3_changed_remote_file_is_not_used(
    project: Project, forge: Forge, consumer: dict[str, Any]
) -> None:
    _gated(project, {**consumer, "replay_safe": True})
    assert "The gate is closed" in forge.run(code=1)
    (project.shared / "ready").touch()
    payload = project.payload()
    payload.write_text("4")
    for copy in (project.workspace / "artifacts/copies").glob("*/payload/*"):
        copy.write_text("4")  # A bad copy is made again from the bad file.
    jobs = project.jobs()
    forge.resume(code=1)
    fit = Workspace(project.workspace).run("one").steps["fit"]
    assert fit.status == "invalid" or fit.result is None
    # Only a remote consumer needed a job to find the problem.
    assert project.jobs() == jobs + ("compute" in consumer)
    forge.resume()
    assert project.jobs() == jobs + (3 if "compute" in consumer else 1)
    assert project.value("use") == 3


def test_g3_missing_remote_file_is_a_miss(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers", cache="reuse"))
    forge.run("one")
    forge.run("two")
    assert project.jobs() == 1
    assert project.result(run_id="two").origin_id == project.result().result_id
    project.payload().unlink()
    forge.run("three")
    assert project.jobs() == 2
    assert project.result(run_id="one").invalid_reason == "missing"


def test_g3_deleted_volume_keeps_the_result(project: Project, forge: Forge) -> None:
    _gated(project, {"replay_safe": True})
    forge.run(code=1)
    (project.shared / "ready").touch()
    for copy in (project.workspace / "artifacts/copies").iterdir():
        copy.rename(project.shared / copy.name)
    volume = project.provider.root / "volume-id"
    saved = volume.read_text()
    volume.unlink()
    forge.resume(code=1)
    assert project.result().invalid_at is None
    volume.write_text(saved)
    forge.resume()
    assert project.value("use") == 3
    assert project.jobs() == 1


def test_g3_missing_input_starts_no_job(project: Project, forge: Forge) -> None:
    _gated(project, {"compute": {"max_duration": 60}, "replay_safe": True})
    forge.run(code=1)
    jobs = project.jobs()
    (project.shared / "ready").touch()
    project.payload().unlink()
    forge.resume()  # The producer runs again, because its file is gone.
    assert project.causes() == [("first", "succeeded"), ("resume", "succeeded")]
    assert project.jobs() == jobs + 2


def test_g3_corrupt_copy_is_written_again(project: Project, forge: Forge) -> None:
    inputs = {"value": "step://data/result", "folder": str(project.shared)}
    project.pipeline(
        first=NUMBERS,
        data={"operation": "total", "inputs": {"values": "step://first/result"}},
        fit=remote("gate", inputs=inputs),
    )
    forge.run(code=1)
    (project.shared / "ready").touch()
    (copy,) = (project.provider.root / "volume/copies").glob("*/payload/*")
    copy.write_text("4")
    assert "Unverified artifact at copies/" in forge.retry(code=1)
    assert project.attempts()[-1].outcome_class == "input-corrupt"
    assert copy.read_text() == "3"
    # The local result was good, so it stays.
    assert project.result("data").invalid_at is None
    forge.retry()
    assert project.value() == 3
    assert project.jobs() == 3


def test_g3_unfinished_copy_is_completed(project: Project, forge: Forge) -> None:
    project.pipeline(data=NUMBERS, fit=remote("total", **VALUES))
    project.provider.change(refuse="artifact.json")
    assert "refuses" in forge.run(code=1)
    assert project.jobs() == 0
    (payload,) = (project.provider.root / "volume/copies").glob("*/payload/*")
    payload.write_text("half")
    project.provider.change(refuse=None)
    forge.resume()
    assert project.value() == 3


# G4. Result identity excludes placement and execution.


def test_g4_resume_in_another_region_and_volume(project: Project, forge: Forge) -> None:
    _gated(project, {"compute": {"max_duration": 60}})
    project.profile(placement={"region": "us-east"})
    forge.run(code=1)
    (project.shared / "ready").touch()
    project.profile(placement={"region": "eu-west"}, volume="other")
    forge.retry(step="use")
    assert project.jobs() == 3
    assert project.causes("fit") == [("first", "succeeded")]
    location = project.result("use").location
    assert location is not None and location["volume"] == "other"
    request = project.attempts("use")[-1].request
    assert request is not None and request["placement"]["region"] == "eu-west"  # type: ignore[index,call-overload]  # JSON
    assert project.value("use") == 3


def test_g4_other_secrets_repeat_no_step(project: Project, forge: Forge) -> None:
    """A new attempt gets the Secrets that the profile names when it starts."""

    def names(run_id: str = "one", step: str = "fit") -> list[object]:
        attempts = project.attempts(step, run_id)
        return [(attempt.request or {}).get("secrets") for attempt in attempts]

    consumer = {"compute": {"max_duration": 60}, "cache": "reuse"}
    _gated(project, consumer, cache="reuse")
    project.profile(secrets=["wandb"])
    forge.run(code=1)
    (project.shared / "ready").touch()
    project.profile(secrets=["wandb", "huggingface"])
    forge.retry(step="use")
    assert names() == [["wandb"]]
    assert names(step="use") == [["wandb"], ["wandb", "huggingface"]]
    assert project.jobs() == 3

    project.profile()
    forge.run("two")
    assert project.status("two") == "succeeded" and project.jobs() == 3


@pytest.mark.parametrize("settings", [{}, {"secrets": []}])
def test_request_without_secrets_saves_no_field(
    project: Project, forge: Forge, settings: dict[str, object]
) -> None:
    project.pipeline(fit=remote("numbers"))
    project.profile(**settings)
    forge.run()
    (attempt,) = project.attempts()
    assert attempt.request is not None
    assert "max_duration" in attempt.request and "secrets" not in attempt.request


def test_g10_job_keeps_the_secrets_that_it_started_with(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.profile(secrets=["wandb"])
    project.die(CALL_KIND)
    project.profile(secrets=["other"])
    project.go()
    forge.resume()
    (attempt,) = project.attempts()
    assert attempt.status == "succeeded" and project.jobs() == 1
    assert attempt.request is not None and attempt.request["secrets"] == ["wandb"]


# G6. Job IDs are saved before Forge waits.


def test_g6_ids_saved_before_wait(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    assert project.causes() == [("first", "running")]
    assert project.status() == "interrupted"
    project.go()
    assert "fit  following  an earlier job on fake" in forge.run()
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


# G7. An ambiguous submit is found or reported unresolved.


def test_g7_lost_submit_response(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The job shows up only after its processes have started.
    monkeypatch.setattr(remote_follow, "LOOKUP_SECONDS", 30)
    project.pipeline(fit=remote("numbers", replay_safe=True))
    project.provider.change(drop_submit="after-call")
    assert re.search(r"did not confirm the start of the job \(.*execution key \w+\)", forge.run())
    assert project.jobs() == 1


@pytest.mark.parametrize("point", ["submit", APP_KIND])
def test_g7_death_before_the_submit_is_unresolved(
    project: Project, forge: Forge, point: str
) -> None:
    project.pipeline(fit=remote("numbers", replay_safe=True))
    project.die(point)
    until(lambda: _age(project) > 1)
    error = forge.resume(code=1)
    (attempt,) = project.attempts()
    assert attempt.status == "unresolved" and attempt.attempt_id in error
    assert "Forge found no job" in error and "forge retry one fit" in error
    for entry in attempt.provider_ids or ():
        assert str(entry["id"]) in error
    assert "Add --yes" in forge.retry(code=1)
    assert project.jobs() == 0
    forge.retry("--yes")
    assert project.causes() == [("first", "failed"), ("approved", "succeeded")]
    assert project.jobs() == 1


def test_g7_no_connection_and_no_job_is_tried_again(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(fit=remote("numbers", replay_safe=True))
    submit, calls = project.provider.submit, []

    def fail_once(job: RemoteJob, save_id: SaveId, note: Note) -> None:
        calls.append(job.execution_key)
        if len(calls) == 1:
            raise ConnectionError("No network, so no job started")
        submit(job, save_id, note)

    monkeypatch.setattr(project.provider, "submit", fail_once)
    forge.run()
    assert project.causes() == [("first", "failed"), ("automatic", "succeeded")]
    assert project.jobs() == 1


@pytest.mark.parametrize("again", [True, False])
def test_g7_a_provider_without_a_job_says_whether_to_try_again(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, again: bool
) -> None:
    """The provider saved an ID before it asked, so an ID alone does not mean that a job exists."""
    project.pipeline(fit=remote("numbers", replay_safe=True))
    submit = project.provider.submit
    saved: list[dict[str, str]] = []

    def refuse_once(job: RemoteJob, save_id: SaveId, note: Note) -> None:
        if saved:
            note("The provider chose a machine")
            submit(job, save_id, note)
            return
        save_id(APP_KIND, "ap-refused")
        (attempt,) = StateStore(project.workspace).open_attempts("remote")
        assert (attempt.start_by, attempt.deadline) == (job.limits.start_by, job.limits.deadline)
        saved.append(attempt.provider_ids)
        raise JobNotStarted("The machine is gone", again=again)

    monkeypatch.setattr(project.provider, "submit", refuse_once)
    output = forge.run(code=0 if again else 1)
    assert saved == [{APP_KIND: "ap-refused"}]
    assert "The machine is gone" in output
    assert project.causes()[0] == ("first", "failed")
    assert project.causes()[1:] == [("automatic", "succeeded")] * again
    assert project.jobs() == int(again)
    assert ("The provider chose a machine" in project.events("waiting")) is again


@pytest.mark.parametrize("concurrency", [1, 2])
def test_g7_retry_of_another_step_starts_nothing_after_it(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, concurrency: int
) -> None:
    steps: dict[str, Any] = {
        "fit": remote("numbers"),
        "lost": remote("total", inputs={"values": "step://fit/result"}, replay_safe=True),
        "other": remote("numbers", needs=["fit"]),
    }
    project.pipeline(**steps)
    submit = project.provider.submit

    def lose(job: RemoteJob, save_id: SaveId, note: Note) -> None:
        if json.loads(job.task)["attempt"]["step"] == "lost":
            save_id(APP_KIND, "ap-lost")
            raise ProviderUnavailable("No answer")
        submit(job, save_id, note)

    with monkeypatch.context() as patch:
        patch.setattr(project.provider, "submit", lose)
        forge.run(code=1)
    assert project.causes("lost") == [("first", "unresolved")]
    project.payload().unlink()  # The user has to approve another attempt of the producer.
    project.pipeline(concurrency=concurrency, **steps)
    jobs = project.jobs()
    assert "forge retry one lost" in forge.retry(code=1)
    assert project.causes() == [("first", "succeeded"), ("approved", "succeeded")]
    assert project.jobs() == jobs + 1
    assert project.causes("lost") == [("first", "unresolved")]
    assert project.causes("other") == []


def test_g7_silent_files_do_not_hide_a_finished_step(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(
        hidden_from_lookup=True, drop_submit="after-call", delays={"receipt.json": None}
    )
    forge.run(code=1)
    assert project.causes() == [("first", "unresolved")]
    project.provider.change(delays={}, silent=("list",))
    assert "The fake provider does not answer list" in forge.retry("--yes", code=1)
    with project.start(*project.command("one", "--resume")) as process:
        until(lambda: any("cannot see the job" in text for text in project.events("waiting")))
        project.provider.change(silent=())
        _, err = process.communicate(timeout=60)
    assert process.returncode == 0, err
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


def test_g7_approved_step_takes_the_result_of_another_run(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers", cache="reuse"))
    project.provider.change(drop_submit="before-call")
    forge.run(code=1)
    project.provider.change(drop_submit=None)
    forge.run("two")
    forge.retry("--yes")
    assert project.status() == "succeeded"
    assert project.causes() == [("first", "failed")]
    assert project.jobs() == 1


def _age(project: Project) -> float:
    created = datetime.fromisoformat(project.attempts()[0].created_at)
    return (datetime.now(UTC) - created).total_seconds()


def test_g7_hidden_job_is_found_later(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(
        drop_submit="after-call", hidden_from_lookup=True, delays={"receipt.json": None}
    )
    messages = [forge.run(code=1)]
    project.provider.change(silent=("lookup",))
    messages.append(forge.resume(code=1))
    project.provider.change(silent=(), extra_matches=("fc-1", "fc-2"))
    messages.append(forge.resume(code=1))
    for text, message in zip(
        ("Forge found no job", "could not look for the job", "has 2 jobs"), messages, strict=True
    ):
        assert text in message
    assert project.causes() == [("first", "unresolved")]
    project.provider.change(hidden_from_lookup=False, extra_matches=(), delays={})
    forge.resume()
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


# G8. Unaccepted work replays only when the rules allow.


@pytest.mark.parametrize("replay_safe", [True, False])
def test_g8_replay_rules(project: Project, forge: Forge, replay_safe: bool) -> None:
    project.pipeline(fit=remote("numbers", replay_safe=replay_safe))
    project.provider.change(clock_offset=5000)  # Every worker starts too late.
    forge.run(code=1)
    assert project.jobs() == (3 if replay_safe else 1)
    assert {item.outcome_class for item in project.attempts()} == {"infrastructure-failure"}
    # The limit counts for the whole run.
    if replay_safe:
        forge.resume(code=1)
        assert project.jobs() == 4
        return
    project.provider.change(clock_offset=0)
    assert "does not permit replay" in forge.resume(code=1)
    forge.retry()
    assert project.causes() == [("first", "failed"), ("approved", "succeeded")]


def test_g8_code_failure_is_not_repeated(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("fail", replay_safe=True))
    error = forge.run(code=1)
    assert "The loss is not a number" in error and "log.txt" in error
    assert project.attempts()[0].outcome_class == "code-failure"
    assert project.jobs() == 1


def test_g8_failure_while_forge_is_away_counts(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers", replay_safe=True))
    project.provider.change(clock_offset=5000)
    project.die(CALL_KIND)
    forge.run(code=1)
    assert [cause for cause, _ in project.causes()] == ["first", "automatic", "automatic"]
    assert project.jobs() == 3


def test_g8_retry_refuses_while_the_job_can_run(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    project.until_ran()
    assert "still runs" in forge.retry("--yes", code=1)
    project.provider.change(silent=("status",))
    assert "cannot see whether the earlier job still runs" in forge.retry("--yes", code=1)
    project.provider.change(silent=())
    call = project.call()
    project.go()
    project.provider.wait(call)
    forge.retry()  # The receipt is there now, so nothing starts.
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


@pytest.mark.parametrize("manifest", [True, False])
def test_g8_retry_replaces_a_changed_file_of_the_same_size(
    project: Project, forge: Forge, manifest: bool
) -> None:
    project.pipeline(data=NUMBERS, fit=remote("total", **VALUES))
    forge.run()
    assert "already has a result" in forge.retry(code=1)
    if manifest:
        path = project.payload().parents[1] / "artifact.json"
        path.write_bytes(b" " + path.read_bytes()[1:])
    else:
        project.payload().write_text("4")
    forge.retry()
    assert project.value() == 3
    assert project.jobs() == 2


def test_g8_confirmed_retry_does_not_ask_again(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(delays={"receipt.json": None})
    forge.run(code=1)
    message = forge.retry("--yes", code=1)
    assert "Add --yes" not in message and "Run the step again?" not in message
    assert project.jobs() == 2


def test_g8_retry_asks_only_before_it_starts_a_job(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("gate", inputs={"value": 1, "folder": str(project.shared)}))
    forge.run(code=1)
    (project.shared / "ready").touch()
    project.provider.change(delays={"receipt.json": None})
    message = forge.retry(code=1)
    assert "cannot use its files" in message and "Add --yes" not in message
    assert project.jobs() == 2
    assert "Add --yes" in forge.retry(code=1)
    assert project.jobs() == 2


def test_g8_retry_names_a_finished_job_that_it_cannot_stop(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.provider.change(hold_end=True, silent=("cancel",))
    project.die(CALL_KIND)
    call = project.call()
    project.go()
    until(lambda: bool(list((project.provider.root / "volume").rglob("receipt.json"))))
    message = forge.retry()
    assert "could not stop its job" in message and call in message
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1
    project.provider.change(hold_end=False)


def test_g8_no_retry_while_the_files_are_refused(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    call = project.call()
    project.go()
    project.provider.wait(call)
    project.provider.change(refused=("list",))
    assert "cannot see what the earlier job left" in forge.retry("--yes", code=1)
    (attempt,) = project.attempts()
    assert attempt.status == "unknown" and attempt.ended_at is not None
    assert "cannot read its files" in forge.resume(code=1)
    assert project.jobs() == 1
    project.provider.change(refused=())
    forge.resume()
    assert project.causes() == [("first", "succeeded")]


def test_g8_no_retry_while_the_outputs_are_refused(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    call = project.call()
    project.go()
    project.provider.wait(call)
    list_files = FakeFiles.list

    def refuse(files: FakeFiles, path: str) -> dict[str, int]:
        if "/gen-" in path:  # Only the folder with the receipt and the outputs.
            raise ProviderRefused("The fake provider refuses the outputs")
        return list_files(files, path)

    with monkeypatch.context() as patch:
        patch.setattr(FakeFiles, "list", refuse)
        assert "refuses the outputs" in forge.retry("--yes", code=1)
    assert project.jobs() == 1
    forge.resume()
    assert project.causes() == [("first", "succeeded")]


@pytest.mark.parametrize("problem", ["silent", "forgotten"])
def test_g8_retry_of_an_ended_job_needs_only_its_files(
    project: Project, forge: Forge, problem: str
) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(delays={"receipt.json": None})
    forge.run(code=1)
    project.provider.change(delays={})
    (receipt,) = (project.provider.root / "volume").rglob("receipt.json")
    receipt.unlink()
    if problem == "silent":
        project.provider.change(silent=("status",))
    else:
        (job,) = (project.provider.root / "jobs").glob("fc-*")
        job.rename(project.root / "forgotten")
    assert "Add --yes" in forge.retry(code=1)
    project.provider.change(silent=())
    forge.retry("--yes")
    assert project.causes() == [("first", "failed"), ("approved", "succeeded")]


def test_g8_refusal_does_not_open_an_ended_attempt(project: Project, forge: Forge) -> None:
    project.pipeline(fit=remote("numbers"))
    project.provider.change(delays={"receipt.json": None})
    forge.run(code=1)
    project.provider.change(refused=("status",))
    message = forge.resume(code=1)
    assert "refuses status" in message and "can still run" not in message
    (attempt,) = project.attempts()
    assert attempt.status == "unknown" and attempt.ended_at is not None
    project.provider.change(refused=(), silent=("status",))
    assert project.jobs() == 1
    project.provider.change(silent=(), delays={})
    forge.resume()
    assert project.causes() == [("first", "succeeded")]


def test_g8_new_volume_with_the_same_name(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    project.until_ran()
    call = project.call()
    (project.provider.root / "volume-id").write_text("vo-new")
    assert "created again" in forge.retry("--yes", code=1)
    project.go()
    project.provider.wait(call)
    assert "created again" in forge.resume(code=1)
    assert project.causes() == [("first", "unknown")]
    assert project.jobs() == 1


# G9. A provider restart of an attempt.


def test_g9_refused_restart_starts_no_new_attempt(project: Project) -> None:
    project.pipeline(fit=waiting(project))
    project.provider.change(restarts=1)
    with project.start(*project.command("one")) as forge:
        project.until_ran()
        project.provider.signal(project.call(), signal.SIGKILL)
        _, err = forge.communicate(timeout=60)
    assert forge.returncode == 1, err
    assert project.attempts()[0].outcome_class == "replay-refused"
    assert project.jobs() == 1 and project.ran() == 1


# G10. Ctrl-C and cancel.


@pytest.mark.parametrize("concurrency", [1, 2])
def test_g10_ctrl_c_leaves_the_job_running(
    project: Project, forge: Forge, concurrency: int
) -> None:
    project.pipeline(concurrency=concurrency, fit=waiting(project))
    with project.start(*project.command("one")) as process:
        project.until_ran()
        process.send_signal(signal.SIGINT)
        _, err = process.communicate(timeout=30)
    assert process.returncode == 130, err
    assert "These steps go on without Forge and cost money: fit" in err
    assert "--resume --profile" in err and "--allow-modal" in err
    assert f"forge cancel one --workspace {project.workspace}" in err
    assert "refuse to replay" not in err
    assert project.causes() == [("first", "running")]
    assert "fit  running" in forge("status", "one", "--workspace", str(project.workspace))
    call = project.call()  # The job still runs.
    project.go()
    project.provider.wait(call)
    forge.resume()
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


@pytest.mark.parametrize("queued", [True, False])
@pytest.mark.parametrize("away", [True, False])
def test_g10_cancel_ends_the_job(project: Project, forge: Forge, queued: bool, away: bool) -> None:
    project.pipeline(fit=waiting(project))
    project.provider.change(hold_start=queued)
    process = None
    if away:
        project.die(CALL_KIND)
    else:
        process = project.start(*project.command("one"))
    call = project.call()
    if not queued:
        project.until_ran()
    assert "one  cancelled" in forge.cancel()
    # The command waits until the provider has ended the job.
    assert (project.provider.root / "jobs" / call / "result.json").exists()
    if process is not None:
        with process:
            process.communicate(timeout=30)
        assert process.returncode == 3
    (attempt,) = project.attempts()
    assert (attempt.status, attempt.cancel_reason) == ("cancelled", "user")
    assert project.jobs() == 1


@pytest.mark.parametrize("point", ["submit", APP_KIND])
def test_g10_cancel_without_a_job_id(project: Project, forge: Forge, point: str) -> None:
    project.pipeline(fit=remote("numbers"))
    project.die(point)
    assert "one  cancelled" in forge.cancel()
    assert project.causes() == [("first", "cancelled")]


def test_g10_failed_step_cancels_the_other_job(project: Project, forge: Forge) -> None:
    project.pipeline(
        concurrency=2,
        fit=waiting(project),
        bad=remote("fail", inputs={"folder": str(project.shared)}),
    )
    assert "The loss is not a number" in forge.run(code=1)
    assert project.status() == "failed"
    (attempt,) = project.attempts()
    assert (attempt.status, attempt.cancel_reason) == ("cancelled", "run-failed")
    assert project.jobs() == 2


@pytest.mark.parametrize("call", ["upload", "submit"])
def test_g10_refused_step_does_not_cancel_the_other_job(project: Project, call: str) -> None:
    project.pipeline(
        concurrency=2,
        fit=waiting(project),
        data={"operation": "later", "inputs": {"folder": str(project.shared)}},
        sum=remote("total", **VALUES),
    )
    with project.start(*project.command("one")) as process:
        project.until_ran()
        project.provider.change(refused=(call,))
        (project.shared / "ready").touch()
        time.sleep(1)  # The refusal comes while the other job runs.
        project.go()
        _, err = process.communicate(timeout=60)
    assert process.returncode == 1 and f"refuses {call}" in err
    assert project.causes() == [("first", "succeeded")]
    assert project.attempts()[0].cancel_reason is None
    assert project.jobs() == 1


def test_g10_failed_step_cancels_the_jobs_of_an_earlier_process(
    project: Project, forge: Forge
) -> None:
    project.pipeline(
        concurrency=2,
        fit=waiting(project),
        bad=remote("fail_late", inputs={"folder": str(project.shared)}),
    )
    with project.start(*project.command("one")) as process:
        project.until_ran(2)
        process.kill()
        process.communicate()
    (project.shared / "stop").touch()
    assert "The loss is not a number" in forge.resume(code=1)
    (attempt,) = project.attempts()
    assert (attempt.status, attempt.cancel_reason) == ("cancelled", "run-failed")
    assert project.jobs() == 2


def test_g10_ctrl_c_shows_a_failure_of_an_earlier_process(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(
        concurrency=2,
        fit=waiting(project),
        bad=remote("fail_late", inputs={"folder": str(project.shared)}),
    )
    with project.start(*project.command("one")) as process:
        project.until_ran(2)
        process.kill()
        process.communicate()
    (project.shared / "stop").touch()

    def interrupt(error: Exception) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(runner, "_cancel_reason", interrupt)
    shown = forge.run("one", "--resume", code=130)
    assert "Step bad failed." in shown and "The loss is not a number" in shown
    assert "These steps go on without Forge and cost money: fit" in shown


def test_g10_resume_goes_on_after_an_old_cancel_request(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project, replay_safe=True))
    project.die(CALL_KIND)
    project.until_ran()
    StateStore(project.workspace).cancel("one")
    with project.start(*project.command("one", "--resume")) as process:
        project.until_ran(2)
        project.go()
        _, err = process.communicate(timeout=60)
    assert process.returncode == 0, err
    assert project.causes() == [("first", "cancelled"), ("resume", "succeeded")]
    assert project.jobs() == 2


@pytest.mark.parametrize("deleted", [True, False])
def test_g10_cancel_works_without_the_old_volume(
    project: Project, forge: Forge, deleted: bool
) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    call = project.call()
    (project.provider.root / "volume-id").unlink()
    if not deleted:
        (project.provider.root / "volume-id").write_text("vo-new")
    assert "one  cancelled" in forge.cancel()
    assert (project.provider.root / "jobs" / call / "result.json").exists()


def test_g10_cancel_works_while_the_files_are_refused(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    call = project.call()
    project.provider.change(refused=("list",))
    assert "one  cancelled" in forge.cancel()
    assert (project.provider.root / "jobs" / call / "result.json").exists()
    (attempt,) = project.attempts()
    assert attempt.status == "unknown" and attempt.ended_at is not None


def test_g10_cancel_needs_only_the_id_of_the_app(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.provider.change(hidden_from_lookup=True, drop_submit="after-call")
    forge.run(code=1)
    call = project.call()
    project.provider.change(refused=("lookup",))
    assert "one  cancelled" in forge.cancel()
    assert (project.provider.root / "jobs" / call / "result.json").exists()


def test_g10_cancel_gives_up_on_a_job_that_goes_on(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(remote_follow, "STOP_SECONDS", 1)
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    call = project.call()
    project.provider.change(ignore_cancel=True)
    message = forge("cancel", "one", "--workspace", str(project.workspace), code=1)
    assert "still shows as active" in message and call in message
    (attempt,) = project.attempts()
    assert attempt.status == "unknown" and attempt.ended_at is None
    project.provider.change(ignore_cancel=False)
    assert "one  cancelled" in forge.cancel()


def test_g10_cancel_of_a_finished_step_stops_its_job_once(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(fit=waiting(project))
    project.provider.change(hold_end=True)
    project.die(CALL_KIND)
    project.go()
    until(lambda: bool(list((project.provider.root / "volume").rglob("receipt.json"))))
    stops = []
    cancel = FakeProvider.cancel

    def count(provider: FakeProvider, ids: Mapping[str, str]) -> None:
        stops.append(ids)
        cancel(provider, ids)

    monkeypatch.setattr(FakeProvider, "cancel", count)
    assert "one  succeeded" in forge.cancel()
    assert len(stops) == 1


def test_g10_cancel_of_a_job_that_forge_cannot_name(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.die("submit")
    project.provider.change(extra_matches=("fc-1", "fc-2"))
    command = ("cancel", "one", "--workspace", str(project.workspace))
    assert "has 2 jobs" in forge(*command, code=1)
    assert project.status() != "cancelled"
    project.provider.change(extra_matches=())
    assert "one  cancelled" in forge.cancel()


def test_g10_plain_run_stops_the_jobs_of_a_failed_run(project: Project, forge: Forge) -> None:
    project.pipeline(
        concurrency=2,
        fit=waiting(project),
        bad=remote("fail_late", inputs={"folder": str(project.shared)}),
    )
    with project.start(*project.command("one")) as process:
        project.until_ran(2)
        process.kill()
        process.communicate()
    (bad,) = project.attempts("bad")
    with StateStore(project.workspace).connection(write=True) as db:
        ended = {"key": bad.attempt_id, "now": datetime.now(UTC).isoformat()}
        db.execute(
            "UPDATE attempts SET status='failed',outcome_class='code-failure',error='Bad loss',"
            "ended_at=:now WHERE attempt_id=:key",
            ended,
        )
        db.execute("UPDATE tasks SET status='failed' WHERE attempt_id=:key", ended)
    (project.shared / "stop").touch()
    assert "Bad loss" in forge.run(code=1)
    (attempt,) = project.attempts()
    assert (attempt.status, attempt.cancel_reason) == ("cancelled", "run-failed")
    assert project.status() == "failed"
    assert project.jobs() == 2


def test_g10_unresolved_step_does_not_cancel_the_other_job(project: Project) -> None:
    project.pipeline(
        concurrency=2,
        fit=waiting(project),
        lost=remote("numbers"),
        last=remote("numbers", needs=["fit"]),
    )
    project.provider.change(hidden_from_lookup=True, drop_submit="after-call")
    with project.start(*project.command("one")) as forge:
        until(lambda: bool(project.events("unresolved")))
        project.go()
        _, err = forge.communicate(timeout=60)
    assert forge.returncode == 1, err
    assert project.causes("last") == []
    assert project.jobs() == 2


# G11. Time limits.


def test_g11_deadline_passes_while_forge_is_away(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project, replay_safe=True))
    project.die(CALL_KIND)
    project.until_ran()
    _move_deadline(project)
    assert "reached its deadline" in forge.run(code=1)
    (attempt,) = project.attempts()
    assert (attempt.outcome_class, attempt.cancel_reason) == ("timed-out", "deadline")
    assert project.status() == "failed"
    assert project.jobs() == 1


@pytest.mark.parametrize("problem", ["silent", "refused"])
def test_g11_deadline_counts_without_the_files(
    project: Project, forge: Forge, problem: str
) -> None:
    project.pipeline(fit=waiting(project, replay_safe=True))
    project.die(CALL_KIND)
    call = project.call()
    project.until_ran()
    _move_deadline(project)
    project.provider.change(**{problem: ("list",)})
    with project.start(*project.command("one")) as process:
        project.provider.wait(call)
        if problem == "silent":
            project.provider.change(silent=())
        _, err = process.communicate(timeout=60)
    assert process.returncode == 1
    if problem == "refused":  # The files can hold a result from before the deadline.
        assert "cannot read its files" in err
        project.provider.change(refused=())
        forge.resume(code=1)
    assert project.attempts()[0].outcome_class == "timed-out"
    assert project.jobs() == 1


def test_g11_result_from_before_the_deadline_counts(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project), other=remote("fail"))
    project.die(CALL_KIND)
    call = project.call()
    project.go()
    project.provider.wait(call)
    _move_deadline(project)
    forge.run(code=1)
    assert project.causes() == [("first", "succeeded")]


def test_g11_provider_timeout_is_not_repeated(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project, replay_safe=True))
    project.provider.change(function_timeout=2)
    forge.run(code=1)
    assert project.attempts()[0].outcome_class == "timed-out"
    assert project.jobs() == 1


def test_g11_silence_after_the_deadline_ends_the_wait(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(remote_follow, "SILENCE_SECONDS", 1)
    project.pipeline(fit=waiting(project, replay_safe=True))
    project.die(CALL_KIND)
    call = project.call()
    _move_deadline(project)
    project.provider.change(silent=("status", "list"))
    assert "does not say how the job ended" in forge.resume(code=1)
    (attempt,) = project.attempts()
    assert attempt.status == "unknown" and attempt.ended_at is None
    project.go()
    project.provider.change(silent=())
    project.provider.wait(call)
    forge.resume()
    assert project.causes() == [("first", "succeeded")]
    assert project.jobs() == 1


def _move_deadline(project: Project) -> None:
    past = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    with StateStore(project.workspace).connection(write=True) as db:
        db.execute("UPDATE attempts SET deadline=?", (past,))


# Several runs, the Python API and the command line.


def test_open_job_does_not_stop_a_local_run(project: Project, forge: Forge) -> None:
    project.pipeline(fit=waiting(project))
    project.pipeline("local", data=NUMBERS, sum={"operation": "total", **VALUES})
    project.die(CALL_KIND)
    forge.run("two", name="local", remote=False)
    assert project.status("two") == "succeeded"
    assert project.causes() == [("first", "running")]
    # The run that holds the workspace also acts on the cancel request of the other one.
    StateStore(project.workspace).cancel("one")
    forge.run("three", name="local", remote=False)
    assert project.attempts()[0].cancel_reason == "user"
    forge.cancel()
    assert project.status() == "cancelled"
    assert project.jobs() == 1


def test_missing_provider_does_not_stop_a_local_run(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(fit=waiting(project))
    project.pipeline("local", data=NUMBERS)
    project.die(CALL_KIND)
    StateStore(project.workspace).cancel("one")

    def fail(_: ModalProfile) -> RemoteTarget:
        raise RuntimeError("The provider cannot be opened")

    monkeypatch.setattr(targets, "open_profile", fail)
    forge.run("two", name="local", remote=False)
    command = ("cancel", "one", "--workspace", str(project.workspace))
    assert "The provider cannot be opened" in forge(*command, code=1)
    assert project.status() != "cancelled"


def _save_remote_attempt(project: Project, location: Location) -> StateStore:
    state = StateStore(project.workspace)
    state.initialize()
    plan = {"steps": {"fit": {"operation": "earlier", "inputs": {}}}}
    state.register("one", "key", plan, ["fit"], pipeline="earlier")
    state.begin_run("one")
    state.start_attempt(
        "one",
        "fit",
        "result",
        "a" * 32,
        inputs={},
        store=Location("local", None),
        location=location,
        adapter="earlier",
        request={"reusable": False, "replaced": {}},
    )
    return state


def test_unknown_saved_kind_leaves_cancel_pending(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    place = Location("new-store", '{"volume":"data"}')
    state = _save_remote_attempt(project, place)

    def refuse(profile: ModalProfile) -> RemoteTarget:
        pytest.fail(f"Forge opened a provider for an unsupported location: {profile.provider}")

    monkeypatch.setattr(targets, "open_profile", refuse)
    workspace = ("--workspace", str(project.workspace))
    assert "new-store" in forge("show", "one", "--json", *workspace)
    problem = "This Forge cannot open saved location kind 'new-store'"
    logs = forge("logs", "one", "--step", "fit", "--output", *workspace, code=1)
    assert problem in logs and "Use the Forge version that wrote it" in logs
    cancel = forge("cancel", "one", *workspace, code=1)
    assert problem in cancel and "Use the Forge version that wrote it" in cancel
    assert "Forge did not stop the job of step fit, which can still cost money." in cancel
    assert state.pending_cancels() == ["one"]

    project.pipeline("local", data=NUMBERS)
    forge.run("two", name="local", remote=False)
    assert project.status("two") == "succeeded"
    assert state.pending_cancels() == ["one"]
    assert project.attempts()[0].ended_at is None


def test_cancel_finishes_known_jobs_before_reporting_unknown_jobs(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(
        fit=waiting(project),
        first={**NUMBERS, "needs": ["fit"]},
        second={**NUMBERS, "needs": ["fit"]},
    )
    project.die(CALL_KIND)
    state = StateStore(project.workspace)
    for step, key in (("first", "a" * 32), ("second", "b" * 32)):
        state.start_attempt(
            "one",
            step,
            "result",
            key,
            inputs={},
            store=Location("local", None),
            location=Location(f"new-{step}", "{}"),
            adapter="earlier",
            request={"reusable": False, "replaced": {}},
        )
    cancel = project.provider.cancel
    calls = 0

    def lose_first_answer(ids: Mapping[str, str]) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ProviderUnavailable("The first cancel got no answer")
        cancel(ids)

    monkeypatch.setattr(project.provider, "cancel", lose_first_answer)
    shown = forge("cancel", "one", "--workspace", str(project.workspace), code=1)
    assert calls == 2
    assert project.attempts("fit")[0].status == "cancelled"
    for step in ("first", "second"):
        assert f"did not stop the job of step {step}, which can still cost money" in shown
        assert project.attempts(step)[0].ended_at is None
    assert state.pending_cancels() == ["one"]

    shown = forge.run(code=1)
    assert "This Forge cannot open saved location kind 'new-first'" in shown
    assert "Use the Forge version that wrote it" in shown
    assert "None" not in shown and "forge retry" not in shown


def test_another_run_repeats_a_refused_cancel(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(fit=waiting(project))
    project.die(CALL_KIND)
    StateStore(project.workspace).cancel("one")
    cancel = project.provider.cancel
    calls = 0

    def refuse_once(ids: Mapping[str, str]) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ProviderRefused("The login has expired")
        cancel(ids)
        project.go()  # Run two can end now.

    monkeypatch.setattr(project.provider, "cancel", refuse_once)
    forge.run("two")
    assert (project.status("one"), project.status("two")) == ("cancelled", "succeeded")


def test_unknown_result_keeps_a_finished_run_and_blocks_shared_reuse(
    project: Project, forge: Forge
) -> None:
    project.pipeline(fit=remote("numbers", cache="reuse"))
    forge.run()
    state = StateStore(project.workspace)
    made = project.result()
    with state.connection(write=True) as db:
        location = db.execute(
            "INSERT INTO locations (kind, identity_json) VALUES (?, ?)", ("new-store", "{}")
        ).lastrowid
        db.execute("UPDATE results SET location_id=? WHERE result_id=?", (location, made.result_id))

    problem = "This Forge cannot open saved location kind 'new-store'"
    assert problem in forge.run(code=1)
    assert project.status() == "succeeded"
    assert project.result().result_id == made.result_id
    assert len(project.attempts()) == 1

    shown = forge.run("two", code=1)
    assert f"Step fit: {problem}" in shown
    assert "Use the Forge version that wrote it" in shown and "cache: never" in shown
    assert project.attempts(run_id="two") == ()
    assert project.status() == "succeeded"
    assert project.jobs() == 1

    project.pipeline(fit=remote("numbers", cache="never"))
    forge.run("three")
    assert project.value(run_id="three") == [1, 2]


def test_saved_files_and_logs_use_their_location_entry(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    class BucketFiles(FakeFiles):
        kind = "test-bucket"

        @property
        def identity(self) -> Mapping[str, JsonValue]:
            volume = super().identity
            return {"bucket": volume["volume"], "id": volume["id"]}

    class BucketProfile(ModalProfile):
        provider: Literal["test-bucket"]  # type: ignore[assignment]  # A test provider's discriminator.

    def open_saved(fields: Mapping[str, JsonValue]) -> RemoteTarget:
        assert fields["bucket"] == "data"
        return RemoteTarget(project.provider, files, FINISH_MARGIN_SECONDS)

    opened: list[ModalProfile] = []

    def open_target(profile: ModalProfile) -> RemoteTarget:
        assert isinstance(profile, BucketProfile)
        opened.append(profile)
        return open_saved({"bucket": profile.volume})

    def storage_fields(profile: ModalProfile) -> dict[str, JsonValue]:
        assert isinstance(profile, BucketProfile)
        return {"bucket": profile.volume}

    checked: list[ComputeRequest] = []

    def check(request: ComputeRequest, profile: ModalProfile) -> RequestCheck:
        assert isinstance(profile, BucketProfile)
        checked.append(request)
        return provider_rules.MODAL_RULES.check_request(request, profile)

    def read_log(
        view: LogView,
        target: RemoteTarget,
        write: Callable[[bytes], None],
        note: Callable[[str], None],
        *,
        follow: bool,
    ) -> list[str]:
        assert target.location == location
        assert view.attempt.step == "fit"
        write(b"log from the saved bucket\n")
        return []

    files = BucketFiles(project.provider.root)
    project.provider.files = files
    location = Location(files.kind, json.dumps(dict(files.identity), sort_keys=True))
    rules = provider_rules.require_location_rules(FakeFiles.kind)
    provider = replace(
        provider_rules.MODAL_RULES,
        profile_type=BucketProfile,
        label="Test Compute",
        approval_flag="--allow-test-compute",
        check_request=check,
        placement_label=lambda _, devices: f"on Test Compute ({devices})",
        open_target=open_target,
        storage_fields=storage_fields,
    )
    monkeypatch.setitem(provider_rules._PROVIDERS, files.kind, provider)
    monkeypatch.setitem(
        provider_rules._LOCATIONS,
        files.kind,
        replace(
            rules,
            provider=provider,
            open_saved=open_saved,
            read_log=read_log,
            missing_storage=lambda fields, label: (
                f"The test bucket {fields['bucket']} lost the {label}"
            ),
            display_label=lambda fields: f"Test bucket {fields['bucket']}",
        ),
    )
    monkeypatch.setattr(targets, "open_profile", dispatch_profile)
    bucket_profile = project.root / "bucket.yaml"
    bucket_profile.write_text(
        yaml.safe_dump({"provider": files.kind, "volume": "data", "image": IMAGE})
    )
    project.pipeline(fit=remote("numbers"))
    planned = forge("plan", str(project.root / "x.yaml"), "--profile", str(bucket_profile))
    assert "fit runs on Test Compute (CPU only)" in planned
    assert len(checked) == 1 and not opened

    _save_remote_attempt(project, location)
    assert targets.Targets().saved(location).location == location
    command = (
        "logs",
        "one",
        "--step",
        "fit",
        "--output",
        "--workspace",
        str(project.workspace),
    )
    denial = forge(*command, code=1)
    assert "allow_test_compute" in denial and "--allow-test-compute" in denial
    wrong = forge(
        *command, "--profile", str(project.root / "profile.yaml"), "--allow-modal", code=1
    )
    assert (
        "output of step 'fit' in run 'one' is on Test Compute, and the profile is for Modal"
        in wrong
    )
    assert not opened
    refused = forge(*command, "--profile", str(bucket_profile), "--allow-modal", code=1)
    assert "Add --allow-test-compute to allow that" in refused and not opened
    logs = COMMANDS["logs"]
    option = Argument("--allow-test-compute", "Allow it", action="store_true")
    monkeypatch.setitem(COMMANDS, "logs", logs._replace(modal=(*logs.modal, option)))
    args = (*command, "--profile", str(bucket_profile), "--allow-test-compute")
    assert "log from the saved bucket" in forge(*args)
    assert len(opened) == 1
    (project.provider.root / "volume-id").write_text("vo-replaced")
    assert "The test bucket data lost the output of step" in forge(*args, code=1)


def test_python_result_downloads_on_request(project: Project) -> None:
    project.pipeline(fit=remote("numbers"))
    pipeline = load_pipeline(project.root / "x.yaml")
    profile = ModalProfile(provider="modal", volume="data", image=IMAGE, max_queue_time=60)
    result = pipeline.run(project.workspace, run_id="one", profile=profile)
    copies = project.workspace / "artifacts/copies"
    assert not copies.exists()
    assert result["fit"].value == [1, 2]
    assert result["fit"].path.is_relative_to(copies)
    (copy,) = copies.glob("*/payload/*")
    copy.write_text("[3]")
    assert result["fit"].value == [1, 2]

    copy.write_text("[3]")
    payload = project.payload()
    good = payload.read_text()
    payload.write_text("[4,4]")
    with pytest.raises(ValueError, match="Unverified artifact"):
        _ = result["fit"].value
    assert project.result().invalid_reason == "corrupt"
    with pytest.raises(ValueError, match="does not permit replay"):
        pipeline.run(project.workspace, run_id="one", resume=True, profile=profile)
    pipeline.retry("fit", project.workspace, run_id="one", profile=profile)
    assert project.jobs() == 2
    # The first result still names its own files, and not those of the new attempt.
    payload.write_text(good)
    assert result["fit"].value == [1, 2]


def test_runner_uses_the_settings_of_each_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    opened: list[ModalProfile] = []

    def open_profile(profile: ModalProfile) -> RemoteTarget:
        opened.append(profile)
        return RemoteTarget(None, None, FINISH_MARGIN_SECONDS)  # type: ignore[arg-type]  # Only the profile counts here.

    monkeypatch.setattr(targets, "open_profile", open_profile)
    known = targets.Targets()
    first = ModalProfile(provider="modal", volume="data", image=IMAGE)
    second = first.model_copy(update={"registry_secret": "registry"})
    for profile in (first, second, first):
        known.open(profile)
    assert opened == [first, second]


def test_plan_shows_targets_without_a_provider(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(
        data=NUMBERS,
        fit=remote("total", **VALUES, cache="reuse"),
        report={"operation": "double", "inputs": {"value": "step://fit/result"}},
    )

    def fail(_: ModalProfile) -> RemoteTarget:
        raise AssertionError("A plan must not open the provider")

    plan = ("plan", str(project.root / "x.yaml"), "--profile", str(project.root / "profile.yaml"))
    with monkeypatch.context() as patch:
        patch.setattr(targets, "open_profile", fail)
        output = forge(*plan)
    assert "fit runs on Modal, with its files in Volume data (CPU only)" in output
    assert "Forge uploads input values of fit" in output
    assert "Forge downloads input value of report" in output
    assert "Note for step fit" in output
    assert "Add --allow-modal" in forge(*project.command("one", remote=False), *plan[2:], code=1)
    assert not project.workspace.exists()

    forge.run()
    with monkeypatch.context() as patch:
        patch.setattr(targets, "open_profile", fail)
        found = main([*plan, "--workspace", str(project.workspace)])
    assert found == 0


def test_unchecked_remote_result_in_a_preview(
    project: Project, capsys: pytest.CaptureFixture[str], forge: Forge
) -> None:
    project.pipeline(fit=remote("numbers", cache="reuse"))
    forge.run()
    profile = str(project.root / "profile.yaml")
    capsys.readouterr()
    main(
        [
            *("plan", str(project.root / "x.yaml"), "--profile", profile),
            *("--workspace", str(project.workspace)),
        ]
    )
    preview = json.loads(capsys.readouterr().out)["reuse_preview"]["fit"]
    assert (preview["status"], preview["reason"]) == ("reuses", "unchecked_remote_result")


def test_profile_without_the_modal_package(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.undo()
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(project.root.parent / "modal.toml"))
    monkeypatch.setitem(sys.modules, "modal", None)
    project.pipeline(fit=remote("numbers"))
    assert "Install mivern-forge[modal]" in forge.run(code=1)
    assert not (project.workspace / "control.sqlite").exists()
