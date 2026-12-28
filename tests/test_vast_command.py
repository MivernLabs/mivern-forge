"""The forge command with a Vast.ai profile, against loopback servers for Vast.ai and R2."""

from __future__ import annotations

import io
import json
import os
import re
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from threading import Event, Thread
from typing import Any

import pytest
import yaml
from r2_standin import KEY_ID, SECRET, R2StandIn
from test_r2_worker import LOCATION, PARENT, r2  # noqa: F401 - a fixture
from test_vast_supervisor import CONTAINER_KEY, Machine, machine  # noqa: F401 - a fixture
from vast_standin import KEY, PRIVATE, Fault, VastStandIn, offer

from mivern_forge import Workspace, cli
from mivern_forge.cli import main
from mivern_forge.cli_progress import show_run_result
from mivern_forge.compute import provider_rules, vast_logs
from mivern_forge.compute.profile import ComputeProfile, load_profile
from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.r2_credentials import ACCESS_KEY_ID_ENV, SECRET_ACCESS_KEY_ENV
from mivern_forge.compute.remote import ProviderUnavailable
from mivern_forge.compute.remote_follow import JobFollower, follow_jobs
from mivern_forge.compute.targets import Targets
from mivern_forge.compute.vast_cleanup import end_old_machines
from mivern_forge.compute.vast_client import VastClient, VastKey
from mivern_forge.compute.vast_job import WorkerError, error_path
from mivern_forge.compute.vast_worker import live_folder
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline import runner
from mivern_forge.pipeline.state import StateStore
from mivern_forge.terminal import Terminal
from mivern_forge.workspace import AttemptRecord

pytest.importorskip("boto3")

IMAGE = "registry.example/worker@sha256:" + "a" * 64
_STEPS = """
def numbers(count: int = 2) -> list[int]:
    print("step output")
    return list(range(count))


def total(values: list[int]) -> int:
    return sum(values)
"""
COST = "fit can cost at most $0.15 on one machine"


class Account:
    """A project of a user with accounts at Vast.ai and Cloudflare."""

    def __init__(self, folder: Path, vast: VastStandIn, capsys: pytest.CaptureFixture[str]) -> None:
        self.root = folder / "account"
        self.workspace = self.root / "runs"
        self.vast = vast
        self.files = R2Location(LOCATION, PARENT)
        self._capsys = capsys
        self.root.mkdir()
        (self.root / "steps.py").write_text(_STEPS)
        self.profile = self.root / "vast.yaml"
        self.profile.write_text(
            yaml.safe_dump(
                {
                    "provider": "vast",
                    "max_price_per_hour": 0.15,
                    "max_price_per_gb": 0.02,
                    "storage": {"kind": "r2", **LOCATION.model_dump()},
                    "image": IMAGE,
                }
            )
        )
        self.pipeline = self.root / "x.yaml"
        self.plan()

    def plan(self, **settings: object) -> None:
        compute = {"gpus": 1, "device_type": "t4", "max_duration": "30m"}
        steps = {
            "fit": {"operation": {"python": "./steps.py:numbers"}, "compute": compute, **settings},
            "sum": {
                "operation": {"python": "./steps.py:total"},
                "inputs": {"values": "step://fit/result"},
            },
        }
        document = {"apiVersion": "mivern.forge/v1", "kind": "Pipeline", "name": "x"}
        self.pipeline.write_text(yaml.safe_dump({**document, "steps": steps}))

    def forge(self, *arguments: str, code: int = 0) -> tuple[str, str]:
        self._capsys.readouterr()
        found = main([*arguments, "--workspace", str(self.workspace)])
        out, err = self._capsys.readouterr()
        assert found == code, f"exit code {found}\n{out}\n{err}"
        return out, err

    def run(self, *options: str, code: int = 0) -> tuple[str, str]:
        profile = ("--profile", str(self.profile))
        return self.forge(
            "run", str(self.pipeline), "--run-id", "one", *profile, *options, code=code
        )

    def logs(self, *options: str, code: int = 0) -> tuple[str, str]:
        read = ("--output", "--profile", str(self.profile), "--allow-vast")
        return self.forge("logs", "one", "--step", "fit", *read, *options, code=code)

    @property
    def attempt(self) -> AttemptRecord:
        return Workspace(self.workspace).run("one").steps["fit"].attempts[-1]

    def instance(self) -> int | None:
        ids = {entry["kind"]: entry["id"] for entry in self.attempt.provider_ids or ()}
        found = ids.get("vast-instance")
        return None if found is None else int(str(found))

    def saved_text(self) -> bytes:
        """Return every byte that Forge saved in the workspace, also in the state database."""
        return b"".join(path.read_bytes() for path in self.workspace.rglob("*") if path.is_file())


@pytest.fixture
def account(
    tmp_path: Path,
    machine: Machine,  # noqa: F811 - a fixture
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> Iterator[Account]:
    vast = machine.vast
    vast.key, vast.offers = KEY, [offer(1234567)]
    foreign = [vast.add_instance(label) for label in ("train", None)]
    client = partial(VastClient, endpoint=vast.endpoint)
    monkeypatch.setattr(provider_rules, "VastClient", client)
    monkeypatch.setattr(vast_logs, "_POLL_SECONDS", 0.05)
    # How long a last upload can take.
    monkeypatch.setattr(R2Location, "settle_seconds", 0.5)
    monkeypatch.setenv("VAST_API_KEY", KEY)
    monkeypatch.setenv(ACCESS_KEY_ID_ENV, KEY_ID)
    monkeypatch.setenv(SECRET_ACCESS_KEY_ENV, SECRET)
    yield Account(tmp_path, vast, capsys)
    assert set(foreign) <= vast.instances.keys()


@contextmanager
def background(account: Account, work: Callable[[], None]) -> Iterator[None]:
    """Do this beside the command. Its error ends the run and fails the test."""
    errors: list[BaseException] = []

    def run() -> None:
        try:
            work()
        except BaseException as error:  # noqa: BLE001 - raised again below
            errors.append(error)
            StateStore(account.workspace).cancel("one")

    thread = Thread(target=run, daemon=True)
    thread.start()
    try:
        yield
    finally:
        thread.join(30)
        for error in errors:
            raise error
    assert not thread.is_alive()


def until(
    condition: Callable[[], object], seconds: float = 20, *, why: Callable[[], object] = str
) -> None:
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, why()
        time.sleep(0.05)


def rented(vast: VastStandIn) -> list[int]:
    return [
        number
        for number, item in vast.instances.items()
        if str(item["label"]).startswith("forge-") and item["label"] != "forge-label"
    ]


# The permission and the cost.


def test_a_plan_says_the_cost_without_a_key(
    account: Account, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("VAST_API_KEY", ACCESS_KEY_ID_ENV, SECRET_ACCESS_KEY_ENV):
        monkeypatch.delenv(name)
    account.plan(replay_safe=True)
    out, err = account.forge("plan", str(account.pipeline), "--profile", str(account.profile))
    assert "fit runs on Vast.ai, with its files in R2 bucket forge-files/training (1 t4 GPU)" in err
    assert COST in err and "up to 2 one after the other for fit, for at most $0.30" in err
    assert "Forge downloads input values of sum from the bucket" in err
    assert "Transfer can cost up to $0.02 more for each GB" in err
    assert "cost" not in out and account.vast.requests == []


@pytest.mark.parametrize("options", [(), ("--allow-modal",)])
def test_a_run_says_the_cost_before_it_needs_the_permission(
    account: Account, monkeypatch: pytest.MonkeyPatch, options: tuple[str, ...]
) -> None:
    monkeypatch.delenv("VAST_API_KEY")
    out, err = account.run(*options, code=1)
    refusal = (
        f"With the profile {account.profile}, steps run on Vast.ai and cost money. Add --allow"
    )
    assert out == "" and err.count(COST) == 1
    assert err.index(COST) < err.index(f"{refusal}-vast to allow that")
    assert account.vast.requests == [] and not account.workspace.exists()


@pytest.mark.parametrize("known", [True, False])
def test_the_cost_leaves_out_carried_parts(
    account: Account, monkeypatch: pytest.MonkeyPatch, known: bool
) -> None:
    """Parts that ran on this machine come along to a run on rented machines."""
    tools = account.root / "bin"
    tools.mkdir()
    (tools / "nvidia-smi").write_text("#!/bin/sh\necho '0, GPU-0, Tesla T4'\n")
    (tools / "nvidia-smi").chmod(0o755)
    monkeypatch.setenv("PATH", os.pathsep.join((str(tools), os.environ["PATH"])))

    def plan(count: int) -> None:
        account.plan(each={"count": [*range(count)]}, replay_safe=True)
        document = yaml.safe_load(account.pipeline.read_text())
        document["steps"]["sum"] = {
            "operation": {"python": "./steps.py:numbers"},
            "inputs": {"count": count},
        }
        if not known:
            document["steps"]["fit"]["each"] = {"count": "step://sum/result"}
        account.pipeline.write_text(yaml.safe_dump(document))

    plan(2)
    account.forge("run", str(account.pipeline), "--run-id", "one")
    plan(5)
    options = (str(account.pipeline), "--profile", str(account.profile), "--carry", "fit=one")
    _, planned = account.forge("plan", *options)
    if known:
        assert "fit runs for 3 parts. The others take a carried result" in planned
        count = "each of its 3 values without a carried result, for at most $0.45 together"
    else:
        assert "each value of count in the result of sum that takes no carried result" in planned
        count = "each value of its list without a carried result"
    assert f"fit rents a machine for {count}" in planned
    code = planned.split("--confirm ")[1].split()[0]
    confirm = ("--run-id", "two", "--confirm", code, "--reason", "The machine does not matter")
    _, asked = account.forge("run", *options, *confirm, code=1)
    assert f"fit rents a machine for {count}" in asked and "Add --allow-vast" in asked
    assert account.vast.requests == []
    # A resume reads the choice from the saved plan, and the list from the run if it has one.
    account.vast.offers = []
    account.forge("run", *options, *confirm, "--allow-vast", code=1)
    resume = (*options[:3], "--run-id", "two", "--resume")
    _, asked = account.forge("run", *resume, code=1)
    count = "each of its 3 values without a carried result, for at most $0.45 together"
    assert f"fit rents a machine for {count}" in asked


def test_an_empty_carried_list_costs_nothing(
    account: Account, monkeypatch: pytest.MonkeyPatch
) -> None:
    tools = account.root / "bin"
    tools.mkdir()
    (tools / "nvidia-smi").write_text("#!/bin/sh\necho '0, GPU-0, Tesla T4'\n")
    (tools / "nvidia-smi").chmod(0o755)
    monkeypatch.setenv("PATH", os.pathsep.join((str(tools), os.environ["PATH"])))
    account.plan(each={"count": "step://sum/result"}, replay_safe=True)
    document = yaml.safe_load(account.pipeline.read_text())
    for run_id, count in (("one", 2), ("empty", 0)):
        document["steps"]["sum"] = {
            "operation": {"python": "./steps.py:numbers"},
            "inputs": {"count": count},
        }
        account.pipeline.write_text(yaml.safe_dump(document))
        account.forge("run", str(account.pipeline), "--run-id", run_id)
    carry = ("--carry", "fit=one", "--carry", "sum=empty")
    options = (str(account.pipeline), "--profile", str(account.profile), *carry)
    _, planned = account.forge("plan", *options)
    assert "rents a machine" not in planned
    code = planned.split("--confirm ")[1].split()[0]
    confirm = ("--run-id", "two", "--confirm", code, "--reason", "The list is empty now")
    _, asked = account.forge("run", *options, *confirm, code=1)
    assert "Add --allow-vast" in asked and "rents a machine" not in asked


@pytest.mark.parametrize("options", [(), ("--allow-modal",)])
def test_a_retry_needs_the_permission(account: Account, options: tuple[str, ...]) -> None:
    account.vast.offers = []
    account.run("--allow-vast", code=1)
    account.vast.requests.clear()
    profile = ("--profile", str(account.profile))
    _, err = account.forge("retry", "one", "fit", *profile, "--yes", *options, code=1)
    assert "steps run on Vast.ai and cost money. Add --allow-vast to allow that" in err
    assert account.vast.requests == []


def test_a_retry_uses_the_profile_that_the_user_allowed(
    account: Account, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The file names another provider a moment after Forge checked the permission."""
    account.vast.offers = []
    account.run("--allow-vast", code=1)
    vast_profile = account.profile.read_text()
    account.profile.write_text(f"provider: modal\nvolume: files\nimage: {IMAGE}\n")
    account.vast.requests.clear()
    load, opened = cli._load, list[str]()

    def change_then_load(*arguments: Any) -> Any:
        account.profile.write_text(vast_profile)
        return load(*arguments)

    def refuse(self: object, profile: ComputeProfile) -> None:
        opened.append(profile.provider)
        raise ValueError("The test ends here")

    monkeypatch.setattr(cli, "_load", change_then_load)
    monkeypatch.setattr(Targets, "open", refuse)
    allowed = ("--profile", str(account.profile), "--allow-modal", "--yes")
    _, err = account.forge("retry", "one", "fit", *allowed, code=1)
    assert "The test ends here" in err and opened == ["modal"] and account.vast.requests == []


def test_a_run_needs_the_keys_before_it_starts(
    account: Account, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VAST_API_KEY")
    monkeypatch.setenv("HOME", str(account.root))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(account.root))
    _, err = account.run("--allow-vast", code=1)
    assert err.index(COST) < err.index("Vast.ai needs an API key. Set VAST_API_KEY")
    monkeypatch.setenv("VAST_API_KEY", KEY)
    monkeypatch.delenv(SECRET_ACCESS_KEY_ENV)
    _, err = account.run("--allow-vast", code=1)
    assert f"{SECRET_ACCESS_KEY_ENV} is not set" in err
    assert account.vast.requests == []


def test_a_modal_run_asks_for_its_permission_first(account: Account) -> None:
    modal = account.root / "modal.yaml"
    modal.write_text(f"provider: modal\nvolume: files\nimage: {IMAGE}\n")
    run = ("run", str(account.root / "gone.yaml"), "--profile", str(modal))
    _, err = account.forge(*run, "--allow-vast", code=1)
    assert err == (
        f"forge: With the profile {modal}, steps run on Modal and cost money. "
        "Add --allow-modal to allow that\n"
    )
    _, err = account.forge("run", str(account.pipeline), "--allow-vast", code=1)
    assert err == "forge: --allow-vast requires --profile FILE\n"


def test_no_offer_ends_the_run_without_a_machine(account: Account) -> None:
    account.vast.offers = [offer(1, dph_total=0.16)]
    _, err = account.run("--allow-vast", code=1)
    assert "No Vast.ai offer fits: 1 t4 GPU, at most $0.15/h with 32 GiB disk" in err
    assert "Nothing was rented" in err and account.vast.count("create") == 0


# A whole run.


def test_a_run_rents_a_machine_and_destroys_it(
    account: Account,
    machine: Machine,  # noqa: F811 - a fixture
    r2: R2StandIn,  # noqa: F811 - a fixture
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vast = account.vast
    account.plan(cache="reuse")
    tools = account.root / "bin"
    tools.mkdir()
    (tools / "nvidia-smi").write_text("#!/bin/sh\necho '0, GPU-0, Tesla T4'\n")
    (tools / "nvidia-smi").chmod(0o755)

    def start() -> None:
        """Start the container with what Forge sent, as Vast.ai does."""
        until(lambda: vast.count("schedule"))
        (create,) = [item for item in vast.requests if item.action == "create"]
        (instance,) = rented(vast)
        machine.environment.update(create.body["env"])
        machine.environment.update(
            CONTAINER_API_KEY=KEY,
            CONTAINER_ID=str(instance),
            PATH=os.pathsep.join((str(tools), machine.environment["PATH"])),
        )
        vast.instances[instance]["actual_status"] = "running"
        machine.start()
        until(lambda: not rented(vast), 12, why=lambda: (machine.output, vast.instances))

    with background(account, start):
        out, err = account.run("--allow-vast", "--json")
    result = json.loads(out)
    assert result["status"] == "succeeded", err + machine.output
    assert err.count(COST) == 1 and err.index(COST) < err.index("Run one of pipeline x")
    assert "fit  started   on Vast.ai, 1 t4 GPU, at most 30m. A new image can take minutes" in err
    assert "forge: Step fit: Offer 1234567, 1 Tesla T4, $0.096/h, rental ends " in err
    assert "forge logs one --step fit --output --follow" in err
    assert f"--profile {account.profile} --allow-vast" in err
    assert "fit  sent      on Vast.ai" in err and "fit  done" in err and "sum  done" in err
    assert rented(vast) == []

    done = load_pipeline(account.pipeline).run(
        workspace=account.workspace, run_id="one", profile=load_profile(account.profile)
    )
    text = io.StringIO()
    show_run_result(Terminal(text), done, last_steps=["fit"], workspace=str(account.workspace))
    assert (
        f"  fit  result  R2 bucket {LOCATION.bucket}/{LOCATION.root}, attempts/" in text.getvalue()
    )

    shown, _ = account.forge("show", "one")
    label, instance = (
        entry["id"]
        for entry in account.attempt.provider_ids or ()
        if entry["kind"] in ("vast-label", "vast-instance")
    )
    assert f"vast-label  {label}" in shown and f"vast-instance  {instance}" in shown
    assert "bucket forge-files" in shown

    logs, notes = account.logs()
    assert "step output" in logs and notes == ""
    refused = account.forge(
        *("logs", "one", "--step", "fit", "--output"),
        *("--profile", str(account.profile), "--allow-modal"),
        code=1,
    )
    assert "forge logs reads from Vast.ai. Add --allow-vast to allow that" in refused[1]

    # The second run takes the result from R2 and rents nothing.
    _, err = account.forge(
        *("run", str(account.pipeline), "--run-id", "two"),
        *("--profile", str(account.profile), "--allow-vast"),
    )
    assert "fit  reused    from run one" in err and vast.count("create") == 1

    saved = account.saved_text() + (out + err + shown + logs).encode()
    (create,) = [item for item in vast.requests if item.action == "create"]
    secrets = [KEY, SECRET, PRIVATE, CONTAINER_KEY, "X-Amz-", create.body["env"]["FORGE_JOB"][:40]]
    assert [secret for secret in secrets if secret.encode() in saved] == []

    shown = json.loads(account.forge("prune", "--json")[0])
    assert shown["unseen"] == [{"location": account.attempt.location, "runs": ["one"]}]
    read = ("--profile", str(account.profile), "--allow-vast")
    shown = json.loads(account.forge("prune", *read, "--json")[0])
    # The local steps left their working copies, and the machine left the pieces of its live log.
    found = {item["kind"]: item for item in shown["items"]}
    assert found.keys() == {"work", "temporary"}
    assert found["temporary"]["path"] == f"attempts/{account.attempt.attempt_id}/live"
    assert shown["kept"] == shown["unseen"] == []
    before = set(r2.objects)
    account.forge("prune", *read, "--confirm", shown["code"])
    assert before - r2.objects.keys() == {key for key in before if "/live/" in key} != set()
    assert account.logs() == (logs, "")  # They come from the complete log.


@contextmanager
def broken_machines(vast: VastStandIn) -> Iterator[None]:
    """End the container of each machine that Forge rents."""
    stop = Event()

    def end_all() -> None:
        while not stop.wait(0.05):
            for number in rented(vast):
                if (instance := vast.instances.get(number)) is not None:
                    instance["actual_status"] = "exited"

    thread = Thread(target=end_all, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


def test_a_machine_that_fails_gets_one_successor(account: Account) -> None:
    vast = account.vast
    account.plan(replay_safe=True)
    with broken_machines(vast):
        _, err = account.run("--allow-vast", code=1)
        assert "up to 2 one after the other" in err
        assert err.count("retrying") == 1
        assert re.search(r"Retry 1 of 1\. .* Instance \d+ is gone\. Its container ended", err)
        assert vast.count("create") == 2
        # The limit counts for the whole run, so a resume rents only the machine it was asked for.
        _, err = account.run("--allow-vast", "--resume", code=1)
        assert "retrying" not in err
    assert vast.count("create") == 3 and rented(vast) == []


def test_a_value_without_retries_stays_failed_after_a_stop(
    account: Account, monkeypatch: pytest.MonkeyPatch
) -> None:
    vast = account.vast
    account.plan(replay_safe=True, each={"count": [1, 2]})

    def stop_at_third(followers: Sequence[JobFollower], **options: Any) -> Exception | None:
        if followers and vast.count("create") == 3:
            raise KeyboardInterrupt
        return follow_jobs(followers, **options)

    with broken_machines(vast):
        with monkeypatch.context() as patch:
            patch.setattr(runner, "follow_jobs", stop_at_third)
            account.run("--allow-vast", code=130)
        account.run("--allow-vast", code=1)
    # The second value got its one retry. The first one had used its own before the stop.
    assert vast.count("create") == 4 and rented(vast) == []


def test_offers_that_are_gone_count_as_one_try(account: Account) -> None:
    account.plan(replay_safe=True)
    account.vast.faults = [Fault("create", status=410)] * 50
    _, err = account.run("--allow-vast", code=1)
    assert "Retry 1 of 1. " in err
    attempts = Workspace(account.workspace).run("one").steps["fit"].attempts
    assert len(attempts) == 2 and rented(account.vast) == []


def test_a_cancel_destroys_the_machine_of_the_run(account: Account) -> None:
    vast = account.vast

    def cancel() -> None:
        until(lambda: vast.count("schedule"))
        StateStore(account.workspace).cancel("one")

    with background(account, cancel):
        out, err = account.run("--allow-vast", "--json", code=3)
    assert json.loads(out)["status"] == "cancelled"
    assert rented(vast) == [] and account.attempt.status == "cancelled"
    account.forge("cancel", "one")


def test_ctrl_c_leaves_the_machine_to_a_later_cancel(account: Account) -> None:
    vast = account.vast

    def interrupt(followers: Sequence[object], **_: object) -> None:
        if followers:
            raise KeyboardInterrupt

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("mivern_forge.pipeline.runner.follow_jobs", interrupt)
        _, err = account.run("--allow-vast", code=130)
    (number,) = rented(vast)
    assert account.instance() == number and account.attempt.status == "running"
    assert "These steps go on without Forge and cost money: fit" in err
    assert account.logs() == ("", "forge: The step has not saved any output yet.\n")
    assert account.forge("cancel", "one") == ("one  cancelled\n", "")
    assert rented(vast) == [] and account.attempt.status == "cancelled"


# Machines that nobody follows.


def label(key: str, late: timedelta) -> str:
    return f"forge-{key}-{int((datetime.now(UTC) - late).timestamp())}"


HOUR = timedelta(hours=1)


def clean(vast: VastStandIn, ended: dict[str, bool]) -> list[str]:
    return list(end_old_machines(VastClient(VastKey(KEY), endpoint=vast.endpoint), ended.get))


def test_only_old_machines_of_the_workspace_are_destroyed(account: Account) -> None:
    vast = account.vast
    ended, late, runs, foreign, fresh = (uuid.uuid4().hex for _ in range(5))
    known = {ended: True, late: False, runs: False}
    gone = [vast.add_instance(label(ended, -HOUR)), vast.add_instance(label(late, HOUR * 2))]
    stay = [
        vast.add_instance(label(runs, timedelta(minutes=9))),
        vast.add_instance(label(foreign, timedelta(minutes=125))),
        vast.add_instance(label(fresh, timedelta(minutes=9))),
        # These only look like labels of Forge.
        vast.add_instance(f"forge-{ended}"),
        vast.add_instance(f"my-{label(ended, HOUR)}"),
        vast.add_instance(f"{label(ended, HOUR)}-copy"),
        vast.add_instance(label(ended.upper(), HOUR)),
    ]
    assert clean(vast, known) == [
        f"Vast.ai destroys instance {gone[0]}. Its attempt {ended} has ended",
        f"Vast.ai destroys instance {gone[1]}. Its attempt {late} passed its end time 2h 1m ago",
        f"Instance {stay[1]} of another Forge workspace passed its end time 2h 6m ago and can cost "
        f"money. To destroy it: vastai destroy instance {stay[1]}",
    ]
    assert not set(gone) & vast.instances.keys()
    assert set(stay) <= vast.instances.keys()
    assert vast.count("destroy") == 2


def test_a_clean_up_without_an_answer_says_so(account: Account) -> None:
    vast, key = account.vast, uuid.uuid4().hex
    number = vast.add_instance(label(key, HOUR))
    vast.faults = [Fault("list", status=500)]
    (message,) = clean(vast, {key: True})
    assert message.startswith("Forge could not look for old machines at Vast.ai. Vast.ai did not")
    vast.faults = [Fault("destroy", status=403)]
    (message,) = clean(vast, {key: True})
    assert message.startswith(f"Forge could not destroy instance {number}, which can cost money.")
    assert message.endswith(f"To destroy it: vastai destroy instance {number}")
    assert PRIVATE not in message and number in vast.instances


@pytest.mark.parametrize("command", ["run", "retry"])
def test_a_start_ends_the_old_machines_first(account: Account, command: str) -> None:
    vast = account.vast
    vast.offers = []
    account.run("--allow-vast", code=1)
    foreign, key = uuid.uuid4().hex, account.attempt.attempt_id
    old = vast.add_instance(label(key, timedelta()))
    other = vast.add_instance(label(foreign, HOUR))
    vast.requests.clear()
    vast.offers = []
    allowed = ("--profile", str(account.profile), "--allow-vast")
    if command == "run":
        _, err = account.forge("run", str(account.pipeline), "--run-id", "two", *allowed, code=1)
    else:
        _, err = account.forge("retry", "one", "fit", *allowed, code=1)
    assert f"forge: Vast.ai destroys instance {old}. Its attempt {key} has ended" in err
    assert f"forge: Instance {other} of another Forge workspace passed" in err
    assert old not in vast.instances and other in vast.instances
    assert [item.action for item in vast.requests] == ["list", "destroy", "search"]
    vast.instances.pop(other)


def test_a_run_without_a_remote_step_asks_nobody(account: Account) -> None:
    document = yaml.safe_load(account.pipeline.read_text())
    del document["steps"]["fit"]["compute"]
    account.pipeline.write_text(yaml.safe_dump(document))
    _, err = account.run("--allow-vast")
    assert account.vast.requests == [] and "cost" not in err


# The output of a step.


class View:
    """An attempt that a test moves on after each look."""

    def __init__(self, attempt: AttemptRecord, states: Sequence[tuple[str, str]]) -> None:
        self.attempt = attempt
        self.receipt = None
        self.states = list(states)
        self.looks: dict[int, Callable[[], None]] = {}
        self._look = 0
        self.move()

    def move(self) -> None:
        status, seen = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        self.attempt = self.attempt.model_copy(
            update={"status": status, "observed": {"status": seen, "time": ""}}
        )

    def refresh(self) -> None:
        self._look += 1
        self.looks.get(self._look, lambda: None)()
        self.move()

    @property
    def open(self) -> bool:
        return self.attempt.status == "running"

    @property
    def live(self) -> bool:
        return self.open

    def provider_id(self, kind: str) -> str | None:
        raise AssertionError(kind)


KEY_OF_ATTEMPT = "57892799d2f74a1c941f6213011a87d2"


class Reader:
    def __init__(self, account: Account, *states: tuple[str, str]) -> None:
        self.files = account.files
        self.target = provider_rules.require_provider_rules("vast").open_target(
            provider_rules.VAST_RULES.profile_type.model_validate(
                yaml.safe_load(account.profile.read_text())
            )
        )
        attempt = AttemptRecord(
            attempt_id=KEY_OF_ATTEMPT,
            run_id="one",
            step="fit",
            task_key="t",
            status="running",
            error=None,
            created_at="",
            updated_at="",
            location={"kind": "r2-bucket", **LOCATION.model_dump()},
        )
        self.view = View(attempt, states)
        self.lines: list[str] = []

    def piece(self, start: str, number: int, text: str) -> None:
        path = f"{live_folder(KEY_OF_ATTEMPT)}/{start}/{number:06}.txt"
        self.files.upload({path: text.encode()})

    def read(self, *, follow: bool) -> list[str]:
        return vast_logs.read_vast_output(
            self.view,
            self.target,
            lambda content: self.lines.append(content.decode()),
            lambda message: self.lines.append(f"<{message}>"),
            follow=follow,
        )


RUNNING, FAILED = ("running", "running"), ("failed", "exited")


def test_the_live_output_comes_in_order_with_each_new_status(account: Account) -> None:
    def two_pieces() -> None:
        reader.piece("20270101T0", 2, "b")
        reader.piece("20270101T0", 3, "c")

    states = [("running", "queued")] * 2 + [RUNNING] * 30 + [("running", "cancelling"), FAILED]
    reader = Reader(account, *states)
    reader.view.looks = {
        3: lambda: reader.piece("20270101T0", 1, "a"),
        4: two_pieces,
        # The container started again.
        6: lambda: reader.piece("20270102T0", 1, "d"),
    }
    notes = reader.read(follow=True)
    assert "".join(reader.lines) == (
        "<Vast.ai is loading the image><The job is running>abcd<Vast.ai is destroying the machine>"
    )
    assert notes == ["The saved log.txt is gone or was never saved for this attempt"]


def test_the_last_look_finds_a_new_start(account: Account) -> None:
    reader = Reader(account, RUNNING, RUNNING, RUNNING, FAILED)
    reader.piece("20270101T0", 1, "a")
    reader.view.looks = {2: lambda: reader.piece("20270102T0", 1, "b")}
    reader.read(follow=True)
    assert reader.lines == ["<The job is running>", "a", "b"]


def test_starts_that_one_list_shows_need_no_other_list(account: Account) -> None:
    reader = Reader(account, *[RUNNING] * 5, FAILED)
    for day, text in enumerate("abc", 1):
        reader.piece(f"2027010{day}T0", 1, text)
    seen: list[str] = []
    reader.view.looks = {2: lambda: seen.extend(reader.lines)}
    reader.read(follow=True)
    assert seen == ["<The job is running>", "a", "b", "c"] == reader.lines


def test_a_new_start_needs_few_lists(account: Account, r2: R2StandIn) -> None:  # noqa: F811
    reader = Reader(account, *[RUNNING] * 25, FAILED)
    reader.piece("20270101T0", 1, "a")
    r2.requests.clear()
    reader.read(follow=True)
    lists = [action for action, _ in r2.requests if action == "ListObjectsV2"]
    assert len(lists) <= 5


def test_an_answer_that_is_missing_is_one_note(account: Account) -> None:
    reader = Reader(account, *[RUNNING] * 5, FAILED)
    reader.piece("20270101T0", 1, "a")
    list_files, calls = reader.files.list, 0

    def fail_twice(path: str) -> dict[str, int]:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ProviderUnavailable("R2 did not answer")
        return list_files(path)

    reader.target.files.list = fail_twice  # type: ignore[method-assign]  # Only for this target.
    reader.read(follow=True)
    assert reader.lines == [
        "<The job is running>",
        "<Forge cannot read the output now and tries again. R2 did not answer>",
        "a",
    ]


def test_a_missing_answer_after_the_end_is_a_note(account: Account) -> None:
    def fail(path: str) -> dict[str, int]:
        raise ProviderUnavailable("R2 did not answer")

    reader = Reader(account, RUNNING, FAILED)
    reader.piece("20270101T0", 1, "a")
    reader.view.looks = {1: lambda: setattr(reader.target.files, "list", fail)}
    notes = reader.read(follow=True)
    assert notes == ["Forge could not read the rest of the output. R2 did not answer"]
    assert reader.lines[-1] == "a"


def test_a_look_at_a_running_step_shows_what_there_is(account: Account) -> None:
    reader = Reader(account, RUNNING)
    assert reader.read(follow=False) == ["The step has not saved any output yet"]
    reader.piece("20270101T0", 1, "a")
    assert reader.read(follow=False) == [] and reader.lines == ["a"]
    assert account.vast.requests == []  # A question about the machine could destroy it.


@pytest.mark.parametrize("follow", [False, True])
def test_a_machine_without_a_log_shows_its_error_file(account: Account, follow: bool) -> None:
    reader = Reader(account, *([RUNNING] if follow else []), FAILED)
    if not follow:
        with pytest.raises(ValueError, match="saved log.txt is gone or was never saved"):
            reader.read(follow=False)
    error = WorkerError(instance="7", message="The worker ended with status 1", output="No boto3\n")
    reader.files.upload({error_path(KEY_OF_ATTEMPT): error.model_dump_json().encode()})
    notes = reader.read(follow=follow)
    assert reader.lines[-1] == "No boto3\n"
    assert notes[1:] == ["The worker ended with status 1"]


def test_an_error_file_shows_although_no_forge_process_follows_the_job(
    account: Account, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After Ctrl-C the attempt stays open until a later command settles it."""
    reader = Reader(account, RUNNING)
    error = WorkerError(instance="7", message="The worker ended with status 1", output="No boto3\n")
    reader.files.upload({error_path(KEY_OF_ATTEMPT): error.model_dump_json().encode()})
    monkeypatch.setattr(View, "live", False)
    for follow in (False, True):
        assert reader.read(follow=follow) == ["The worker ended with status 1"]
        assert reader.lines.pop() == "No boto3\n"


def test_the_end_names_the_complete_log(account: Account) -> None:
    log = f"attempts/{KEY_OF_ATTEMPT}/gen-g1/log.txt"
    reader = Reader(account, RUNNING, FAILED)
    reader.files.upload({log: b"all of it\n"})
    assert reader.read(follow=True) == [
        f"The complete log is in the R2 bucket forge-files/training at {log}"
    ]
    assert reader.read(follow=False) == [] and reader.lines[-1] == "all of it\n"
