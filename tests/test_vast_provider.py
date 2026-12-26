"""Rent a machine for one attempt and make sure that it ends, on loopback servers.

The servers follow the documentation of Vast.ai and R2. The clock is one that a test moves, so an
attempt of half an hour passes at once.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import time
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

import pytest
from r2_standin import SECRET, R2StandIn
from r2_standin import Fault as R2Fault
from test_r2_worker import LOCATION, PARENT, R2Project, project, r2  # noqa: F401 - two fixtures
from test_vast_supervisor import Machine, machine  # noqa: F401 - a fixture
from vast_standin import KEY, NO_SUCH_ASK, PRIVATE, Fault, VastStandIn, offer, serve_vast

from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.records import StartMarker, encode_record
from mivern_forge.compute.remote import (
    AttemptLimits,
    JobNotStarted,
    ProviderRefused,
    RemoteTarget,
)
from mivern_forge.compute.remote_follow import JobFollower, LostJob, follow_jobs
from mivern_forge.compute.remote_job import build_remote_job
from mivern_forge.compute.steps import AttemptEnd, StepLaunch
from mivern_forge.compute.vast import (
    FINISH_MARGIN_SECONDS,
    INSTANCE_KIND,
    LABEL_KIND,
    SCHEDULE_KIND,
    VastProvider,
)
from mivern_forge.compute.vast_client import VastClient, VastKey, VastRefused
from mivern_forge.compute.vast_job import (
    SupervisorJob,
    WorkerError,
    bundle_path,
    error_path,
    supervisor_arguments,
)
from mivern_forge.compute.vast_offers import RentalTerms
from mivern_forge.pipeline.state import CancelReason, Location, OpenAttempt

pytest.importorskip("boto3")

TERMS = RentalTerms(max_price_per_hour=0.15, max_price_per_gb=0.02)
QUEUE, DURATION = 600.0, 1200.0
DEADLINE = QUEUE + DURATION
# The longest time between two looks, and one step of the clock.
LOOK = 16.0
REFUSED = Fault("destroy", status=500)
LOST = Fault("destroy")
LOST_ANSWER = Fault("destroy", "after")
# What goes wrong with a request to destroy, and how many looks it then takes.
DESTROY: list[tuple[tuple[Fault, ...], int]] = [
    ((), 1),
    ((REFUSED,), 2),
    ((LOST, LOST), 3),
    ((LOST_ANSWER,), 1),
]


class Clock:
    """The time of an attempt. Only a test moves it."""

    def __init__(self) -> None:
        self._start = datetime.now(UTC)
        self.seconds = 0.0

    def clock(self) -> float:
        return self.seconds

    def now(self) -> datetime:
        return self._start + timedelta(seconds=self.seconds)

    def wait(self, seconds: float) -> None:
        self.seconds += seconds


class RealClock(Clock):
    def clock(self) -> float:
        return time.monotonic()

    def now(self) -> datetime:
        return datetime.now(UTC)

    def wait(self, seconds: float) -> None:
        time.sleep(seconds)


class Rental:
    """One attempt at Vast.ai, with what its row in the state database would hold."""

    def __init__(self, project: R2Project, vast: VastStandIn, launch: StepLaunch) -> None:  # noqa: F811
        self.vast, self.launch, self._project = vast, launch, project
        self.key = launch.attempt.execution_key
        self.files = R2Location(LOCATION, PARENT)
        self.time = Clock()
        self.ids: dict[str, str] = {}
        self.reason: CancelReason | None = None
        self.notes: list[str] = []
        self.observed: list[str] = []
        # A kind of ID that cannot be saved.
        self.unsaved = ""
        self.plan()

    def plan(self) -> None:
        self.limits = AttemptLimits.at_submit(
            self.time.now(), self.launch.request, finish_margin=FINISH_MARGIN_SECONDS
        )
        self.job = build_remote_job(self.launch, self.limits, workspace=self._project.workspace)
        self.created_at = self.time.now()
        self.open()

    def open(self, terms: RentalTerms | None = TERMS) -> None:
        """Follow the attempt as a new Forge process does, which has only the row."""
        client = VastClient(
            VastKey(KEY),
            endpoint=self.vast.endpoint,
            clock=self.time.clock,
            wait=self.time.wait,
        )
        self.provider = VastProvider(
            client, self.files, terms, clock=self.time.clock, now=self.time.now
        )
        target = RemoteTarget(
            self.provider, self.files, FINISH_MARGIN_SECONDS, provider_ends_jobs=False
        )
        producer = self.launch.producer
        outputs = self.launch.step.operation.outputs
        attempt = OpenAttempt(
            attempt_id=self.key,
            run_id=self.launch.attempt.run_id,
            step=self.launch.attempt.step,
            location=Location(
                self.files.kind, json.dumps(dict(self.files.identity), sort_keys=True)
            ),
            group=None,
            error=None,
            task_key=self.launch.attempt.result_key,
            operation={
                "operation": producer.operation,
                "code_sha256": producer.code_sha256,
                "environment_sha256": producer.environment_sha256,
                "outputs": {name: port.model_dump() for name, port in outputs.items()},
            },
            references={},
            request_json=self.launch.request.model_dump_json(),
            reusable=True,
            replaced={},
            cancel_reason=self.reason,
            ended_at=None,
            created_at=self.created_at,
            adapter="vast",
            start_by=self.limits.start_by,
            deadline=self.limits.deadline,
            provider_ids=dict(self.ids),
            settle_seconds=self.files.settle_seconds,
            inputs={},
        )
        self.follower = JobFollower(
            target,
            attempt,
            save_id=self._save_id,
            save_cancel_reason=self._save_reason,
            observe=self.observed.append,
            notify=self.notes.append,
            clock=self.time.clock,
            now=self.time.now,
        )

    def _save_id(self, kind: str, value: str) -> None:
        if kind == self.unsaved:
            self.unsaved = ""
            raise OSError("The disk is full")
        assert self.ids.setdefault(kind, value) == value

    def _save_reason(self, reason: CancelReason) -> None:
        self.reason = reason

    def submit(self) -> None:
        self.follower.submit(self.job)

    def follow(self, seconds: float) -> AttemptEnd | None:
        """Follow the attempt for this long, or until it ends."""
        until = self.time.seconds + seconds
        while self.time.seconds < until:
            try:
                end = self.follower.advance()
            except LostJob as lost:
                self.notes.append(str(lost))
                raise
            if end is not None:
                self.notes.append(end.message)
                return end
            self.time.wait(1)
        return None

    def end(self) -> AttemptEnd:
        end = self.follow(120)
        assert end is not None, self.notes
        assert self.instance not in self.vast.instances
        return end

    @property
    def instance(self) -> int:
        return int(self.ids[INSTANCE_KIND])

    def says(self, status: str | None) -> None:
        """Let Vast.ai show a status of the instance."""
        self.vast.instances[self.instance]["actual_status"] = status

    def destroyed_within(self, seconds: float) -> None:
        """Follow until the instance is gone, which must not take longer than this."""
        start = self.time.seconds
        while self.instance in self.vast.instances:
            assert self.follow(1) is None
            assert self.time.seconds - start <= seconds

    def starts(self, instance: str | None = None) -> None:
        """Save the start marker, as the wrapper does first."""
        attempt = self.launch.attempt
        marker = StartMarker(
            run_id=attempt.run_id,
            step=attempt.step,
            result_key=attempt.result_key,
            generation="g1",
            started_at=self.time.now(),
            provider_job_id=instance or str(self.instance),
        )
        self.files.upload({f"attempts/{self.key}/start.json": encode_record(marker)})

    def reports(self, message: str, output: str = "", instance: str | None = None) -> None:
        """Save the error file, as the supervisor does."""
        error = WorkerError(
            instance=instance or self.ids.get(INSTANCE_KIND, ""), message=message, output=output
        )
        self.files.upload({error_path(self.key): error.model_dump_json().encode()})

    def works(self) -> None:
        """Run the real wrapper to its end, which saves a receipt or an outcome."""
        self._project.start(self._project.prepare(self.launch))

    def stored(self, path: str) -> bool:
        return self.files.read(path) is not None


@pytest.fixture
def vast() -> Iterator[VastStandIn]:
    """An account that also holds what other tools and another workspace made."""
    with serve_vast() as server:
        server.offers = [offer(1), offer(2, dph_total=0.1)]
        foreign = [
            server.add_instance(label) for label in ("train", None, "forge-other-1798326022")
        ]
        schedules = [server.add_schedule(instance) for instance in foreign]
        yield server
        assert set(foreign) <= server.instances.keys()
        assert set(schedules) <= server.schedules.keys()


@pytest.fixture
def gpu(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the wrapper the GPU of the plan."""
    tools = tmp_path / "bin"
    tools.mkdir()
    (tools / "nvidia-smi").write_text("#!/bin/sh\necho '0, GPU-0, Tesla T4'\n")
    (tools / "nvidia-smi").chmod(0o755)
    monkeypatch.setenv("PATH", f"{tools}{os.pathsep}{os.environ['PATH']}")


def launch(project: R2Project, step: str = "numbers") -> StepLaunch:  # noqa: F811 - a fixture
    return project.launch(
        project.step(step),
        gpus_per_node=1,
        device_type="t4",
        max_queue_time=QUEUE,
        max_duration=DURATION,
    )


@pytest.fixture
def rental(
    project: R2Project,  # noqa: F811 - a fixture
    vast: VastStandIn,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Rental]:
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    rental = Rental(project, vast, launch(project))
    yield rental
    assert_no_secret(rental)


def assert_no_secret(rental: Rental) -> None:
    """Check all that Forge printed or saved about the attempt."""
    texts = "\n".join((*rental.notes, *rental.ids.values(), rental.follower.names))
    secrets = [KEY, SECRET, PRIVATE, "X-Amz-", "http://"]
    for request in rental.vast.requests:
        if request.action == "create":
            secrets.append(request.body["env"]["FORGE_JOB"][:40])
    assert not [secret for secret in secrets if secret in texts], texts


def supervised(vast: VastStandIn) -> SupervisorJob:
    """Return what the newest machine got."""
    (*_, request) = [item for item in vast.requests if item.action == "create"]
    encoded = base64.b64decode(request.body["env"]["FORGE_JOB"])
    return SupervisorJob.model_validate_json(encoded)


def own_schedules(rental: Rental) -> list[dict[str, object]]:
    return [
        item for item in rental.vast.schedules.values() if item["instance_id"] == rental.instance
    ]


# The start.


def test_a_machine_gets_all_it_needs_to_end_without_forge(rental: Rental) -> None:
    rental.submit()
    vast, limits = rental.vast, rental.limits
    deadline = int(limits.deadline.timestamp())
    label = f"forge-{rental.key}-{deadline}"
    assert rental.ids.keys() == {LABEL_KIND, INSTANCE_KIND, SCHEDULE_KIND}
    assert rental.ids[LABEL_KIND] == vast.instances[rental.instance]["label"] == label

    (create,) = [item for item in vast.requests if item.action == "create"]
    assert create.number == 1
    assert create.body["image"] == rental.launch.request.image
    assert create.body["disk"] == 32
    assert create.body["onstart"] == "env"
    assert create.body["args"] == list(supervisor_arguments())
    assert create.body["env"].keys() == {"FORGE_JOB"}
    job = supervised(vast)
    assert job.start_by == limits.start_by.timestamp()
    assert job.deadline == limits.deadline.timestamp()
    assert job.max_duration == DURATION

    with urlopen(job.bundle_url) as answer:
        assert hashlib.sha256(answer.read()).hexdigest() == job.bundle_sha256
    lifetimes = {
        urlsplit(url).path.rpartition("/")[2]: parse_qs(urlsplit(url).query)["X-Amz-Expires"]
        for url in (job.bundle_url, job.error_url)
    }
    assert lifetimes == {"job.zip": ["600"], "error.json": ["2400"]}

    # With this alone, Vast.ai ends the machine if Forge and the supervisor are gone.
    (schedule,) = own_schedules(rental)
    assert str(schedule["id"]) == rental.ids[SCHEDULE_KIND]
    assert schedule["request_method"] == "DELETE" and schedule["frequency"] == "HOURLY"
    assert schedule["start_time"] == deadline + 600
    assert schedule["end_time"] == deadline + 600 + 24 * 3600
    ends = rental.time.now() + timedelta(seconds=1234567)
    assert rental.notes == [f"Offer 1, 1 Tesla T4, $0.096/h, rental ends {ends:%Y-%m-%d}"]
    assert rental.follow(60) is None
    assert set(rental.observed) == {"queued"}


def test_the_inputs_count_for_the_price(rental: Rental) -> None:
    rental.vast.offers = [offer(1, inet_down_cost=0.02), offer(2, dph_total=0.1)]
    rental.files.upload({"artifacts/aa/part": b"x" * 1000, "artifacts/ab/part": b"x"})
    task = json.loads(rental.job.task)
    ref = {"artifact_id": "a" * 64, "manifest_sha256": "a" * 64, "kind": "json", "contract": "x/v1"}
    task["inputs"] = {name: {**ref, "path": "artifacts/aa"} for name in ("values", "again")}
    rental.job = replace(rental.job, task=json.dumps(task))
    listed = "mivern_forge.compute.vast.find_offers"
    with pytest.MonkeyPatch.context() as patch:
        seen: list[int] = []

        def find(*arguments: object, input_bytes: int, **options: object) -> None:
            seen.append(input_bytes)
            raise ValueError("enough")

        patch.setattr(listed, find)
        with pytest.raises(ValueError, match="enough"):
            rental.submit()
    assert seen == [1000]


@pytest.mark.parametrize("gone", [1, 5])
def test_the_next_offer_replaces_one_that_is_gone(rental: Rental, gone: int) -> None:
    vast = rental.vast
    vast.offers = [offer(number) for number in range(1, 8)]
    answer = json.dumps({"error": "invalid_args", "msg": NO_SUCH_ASK}).encode()
    vast.faults = [Fault("create", status=400, body=answer)] * gone
    if gone == 1:
        rental.submit()
        assert rental.ids[INSTANCE_KIND] and rental.notes[0].startswith("Offer 2,")
        assert vast.count("create") == 2
        return
    with pytest.raises(
        JobNotStarted, match="Each Vast.ai offer that Forge tried was gone"
    ) as error:
        rental.submit()
    assert error.value.again
    assert vast.count("create") == 5 and rental.ids.keys() == {LABEL_KIND}
    assert not rental.stored(bundle_path(rental.key))


@pytest.mark.parametrize(("status", "again"), [(401, False), (403, False), (400, False)])
def test_a_refused_rent_is_no_job(rental: Rental, status: int, again: bool) -> None:
    rental.vast.faults = [Fault("create", status=status)]
    with pytest.raises(
        JobNotStarted, match="Vast.ai refused to rent an offer.*Nothing was"
    ) as error:
        rental.submit()
    assert error.value.again is again
    assert rental.vast.count("create") == 1
    assert not rental.stored(bundle_path(rental.key))


def test_a_busy_vast_is_no_job_and_can_be_asked_again(rental: Rental) -> None:
    rental.vast.faults = [Fault("create", status=429)] * 4
    with pytest.raises(JobNotStarted, match="too many requests.*Nothing was rented") as error:
        rental.submit()
    assert error.value.again


@pytest.mark.parametrize(
    ("fault", "kind"),
    [
        (Fault("search"), OSError),
        (Fault("search", status=500), OSError),
        (Fault("search", status=403), VastRefused),
    ],
)
def test_a_failed_search_rents_nothing(rental: Rental, fault: Fault, kind: type[Exception]) -> None:
    rental.vast.faults = [fault]
    with pytest.raises(kind):
        rental.submit()
    assert not rental.ids and rental.vast.count("create") == 0


@pytest.mark.parametrize(
    ("fault", "kind"),
    [
        (R2Fault("CreateMultipartUpload", status=403, code="AccessDenied"), ProviderRefused),
        (R2Fault("UploadPart"), OSError),
    ],
)
def test_a_job_that_was_not_saved_rents_nothing(
    rental: Rental,
    r2: R2StandIn,  # noqa: F811 - a fixture
    fault: R2Fault,
    kind: type[Exception],
) -> None:
    r2.faults = [fault] * 40
    with pytest.raises(kind):
        rental.submit()
    assert not rental.ids and rental.vast.count("create") == 0


def test_no_offer_stops_the_step(rental: Rental) -> None:
    rental.vast.offers = [offer(1, dph_total=0.2)]
    with pytest.raises(ValueError, match="No Vast.ai offer fits: .*free for 40m"):
        rental.submit()
    assert not rental.ids and not rental.stored(bundle_path(rental.key))


@pytest.mark.parametrize("tried", [False, True])
def test_a_start_that_comes_too_late_is_not_paid(rental: Rental, tried: bool) -> None:
    """The client waits 5 seconds after each answer that says that it asked too often."""
    rental.time.wait(QUEUE - 12 if tried else QUEUE)
    rental.vast.faults = [
        *([Fault("create", status=429)] * 3),
        Fault("create", status=404),
    ] * tried
    with pytest.raises(JobNotStarted, match="took longer than max_queue_time") as error:
        rental.submit()
    assert error.value.again and rental.vast.count("create") == 4 * tried
    assert not rental.stored(bundle_path(rental.key))


def test_only_a_profile_can_rent(rental: Rental) -> None:
    rental.open(terms=None)
    with pytest.raises(ValueError, match="needs the price limits of a profile"):
        rental.submit()
    assert not rental.vast.requests


# Each row of the table of failures that can cost money.


@pytest.mark.parametrize(("faults", "looks"), DESTROY)
def test_a_step_that_hangs_ends_at_its_deadline(
    rental: Rental, faults: tuple[Fault, ...], looks: int
) -> None:
    rental.submit()
    rental.says("running")
    rental.starts()
    assert rental.follow(DEADLINE - rental.time.seconds) is None
    assert rental.vast.count("destroy") == 0 and rental.observed[-1] == "running"
    rental.vast.faults = list(faults)
    # One more look finds that the deadline has passed.
    rental.destroyed_within(LOOK * (looks + 1))
    end = rental.end()
    assert end.failure == "timed-out" and rental.reason == "deadline"
    assert end.message == "The step reached its deadline, and Forge stopped the job"
    assert not own_schedules(rental) and not rental.stored(bundle_path(rental.key))


@pytest.mark.parametrize(("faults", "looks"), DESTROY)
@pytest.mark.parametrize("status", ["exited", "stopped"])
def test_a_container_that_ended_is_destroyed(
    rental: Rental, status: str, faults: tuple[Fault, ...], looks: int
) -> None:
    rental.submit()
    assert rental.follow(300) is None
    rental.says(status)
    rental.vast.faults = list(faults)
    rental.destroyed_within(LOOK * looks)
    end = rental.end()
    assert end.failure == "infrastructure-failure" and rental.reason is None
    assert "is gone. Its container ended" in end.message
    assert not own_schedules(rental)


@pytest.mark.parametrize(
    "said",
    [
        "manifest unknown \n",
        "no matching manifest for linux/amd64 in the manifest list entries",
        "pull access denied for some/image, repository does not exist",
        'Head "https://registry.example/v2/some/image/manifests/1": unauthorized',
        "error from registry: denied\ndenied",
    ],
)
def test_an_image_that_docker_cannot_get_ends_the_machine(rental: Rental, said: str) -> None:
    rental.submit()
    shown = rental.vast.instances[rental.instance]
    # An image can have such a word in its name, and other problems can pass.
    for other in (
        'Error response from daemon: Get "https://x/v2/denied/manifests/1": request canceled',
        "Error response from daemon: denied/image is not here",
        "sha256: access denied",
    ):
        shown.update(actual_status="loading", status_msg=other)
        assert rental.follow(60) is None
    shown["status_msg"] = f"Error response from daemon: {said}"
    rental.destroyed_within(2 * LOOK)
    end = rental.end()
    assert end.failure == "infrastructure-failure"
    assert "cannot load the image, which does not exist, is private" in end.message


def test_an_old_message_about_an_image_does_not_end_a_job(rental: Rental) -> None:
    rental.submit()
    rental.starts()
    rental.says("running")
    shown = rental.vast.instances[rental.instance]
    shown["status_msg"] = "Error response from daemon: manifest unknown"
    assert rental.follow(300) is None


@pytest.mark.parametrize("why", ["ended", "late"])
def test_a_machine_that_does_not_go_is_reported(rental: Rental, why: str) -> None:
    rental.submit()
    rental.vast.keep = {rental.instance}
    if why == "ended":
        rental.says("exited")
    else:
        assert rental.follow(QUEUE + 59 - rental.time.seconds) is None
    with pytest.raises(LostJob, match="10 minutes later the job still shows as active") as lost:
        rental.follow(600 + 2 * LOOK)
    assert lost.value.status == "unknown" and rental.reason is None


def test_the_deadline_does_not_replace_an_earlier_reason(rental: Rental) -> None:
    rental.submit()
    rental.starts()
    rental.says("running")
    assert rental.follow(DEADLINE - 60 - rental.time.seconds) is None
    rental.vast.keep = {rental.instance}
    rental.says("exited")
    assert rental.follow(120) is None
    rental.vast.keep = set()
    end = rental.end()
    assert end.failure == "infrastructure-failure" and rental.reason is None


@pytest.mark.parametrize(("faults", "looks"), DESTROY)
@pytest.mark.parametrize("status", [None, "created", "loading", "running"])
def test_a_worker_that_never_starts_is_stopped(
    rental: Rental, status: str | None, faults: tuple[Fault, ...], looks: int
) -> None:
    """An image can also run a program of its own, which Vast.ai shows as running."""
    rental.submit()
    rental.says(status)
    assert rental.follow(QUEUE + 59 - rental.time.seconds) is None
    assert rental.vast.count("destroy") == 0 and set(rental.observed) == {"queued"}
    rental.vast.faults = list(faults)
    rental.destroyed_within(1 + LOOK * looks)
    end = rental.end()
    assert end.failure == "infrastructure-failure" and rental.reason is None
    assert end.message.startswith("The worker did not start within max_queue_time")


def test_a_late_marker_keeps_the_job(rental: Rental) -> None:
    rental.submit()
    assert rental.follow(QUEUE + 50 - rental.time.seconds) is None
    rental.starts()
    assert rental.follow(300) is None
    assert rental.vast.count("destroy") == 0 and rental.observed[-1] == "running"


@pytest.mark.parametrize("later", [False, True])
def test_a_broken_bundle_leaves_its_reason(rental: Rental, later: bool) -> None:
    """The supervisor saves why there is no record, and destroys the machine itself."""
    rental.submit()
    rental.reports(
        "The worker ended with status 1", "Traceback\nModuleNotFoundError: No module named boto3\n"
    )
    del rental.vast.instances[rental.instance]
    if later:
        rental.time.wait(24 * 3600)
        rental.open(terms=None)
    end = rental.end()
    assert end.failure == "infrastructure-failure"
    assert end.message == (
        "The job ended without a receipt. The provider said: Instance "
        f"{rental.instance} is gone. The worker ended with status 1. Its last line was: "
        "ModuleNotFoundError: No module named boto3"
    )
    assert not own_schedules(rental) and not rental.stored(bundle_path(rental.key))


@pytest.mark.parametrize("killed", [False, True])
def test_a_lost_create_answer_is_found_by_its_label(rental: Rental, killed: bool) -> None:
    vast = rental.vast
    vast.faults = [Fault("create", "after")]
    rental.time.wait(300)  # The search and the upload can take longer than the time to look.
    rental.submit()
    assert rental.ids.keys() == {LABEL_KIND}
    (number,) = [n for n, item in vast.instances.items() if item["label"] == rental.ids[LABEL_KIND]]
    if killed:
        rental.time.wait(300)
        rental.open()
    vast.unlisted.add(number)
    assert rental.follow(50) is None and INSTANCE_KIND not in rental.ids
    vast.unlisted.clear()
    assert rental.follow(LOOK) is None
    assert rental.ids[INSTANCE_KIND] == str(number)
    assert vast.count("create") == 1
    assert len(own_schedules(rental)) == 1


def test_a_failed_look_is_no_missing_job(rental: Rental) -> None:
    rental.vast.faults = [Fault("create", "after")]
    rental.submit()
    rental.vast.faults = [Fault("list", status=500)] * 60
    assert rental.follow(120) is None
    assert INSTANCE_KIND not in rental.ids
    assert "Forge cannot see the job of the step now" in rental.notes[-1]
    rental.vast.faults = []
    assert rental.follow(LOOK) is None
    assert rental.instance in rental.vast.instances


@pytest.mark.parametrize("fault", [Fault("create"), Fault("create", status=500)])
def test_a_create_request_is_never_repeated(rental: Rental, fault: Fault) -> None:
    rental.vast.faults = [fault]
    rental.submit()
    assert "did not confirm the start of the job (vast-label forge-" in rental.notes[0]
    assert rental.follow(59) is None
    with pytest.raises(LostJob, match="Forge found no job") as lost:
        rental.follow(LOOK)
    assert lost.value.status == "unresolved" and rental.vast.count("create") == 1


@pytest.mark.parametrize("unsaved", [INSTANCE_KIND, SCHEDULE_KIND])
def test_an_id_that_was_not_saved_is_found_again(rental: Rental, unsaved: str) -> None:
    rental.unsaved = unsaved
    rental.submit()
    assert "The disk is full" in rental.notes[-1]
    rental.open(terms=None)
    assert rental.follow(60) is None
    assert rental.instance in rental.vast.instances
    assert len(own_schedules(rental)) == 1 and rental.vast.count("create") == 1


@pytest.mark.parametrize("stuck", [False, True])
def test_a_host_without_a_network_is_destroyed_at_the_deadline(rental: Rental, stuck: bool) -> None:
    rental.submit()
    rental.says("running")
    rental.starts()
    assert rental.follow(DEADLINE - 900 - rental.time.seconds) is None
    rental.says("offline")
    assert rental.follow(890) is None
    assert rental.vast.count("destroy") == 0
    assert "Forge cannot see the job of the step now" in rental.notes[-1]
    if stuck:
        rental.vast.keep = {rental.instance}
        with pytest.raises(LostJob, match="10 minutes later the job still shows as active") as lost:
            rental.follow(900)
        assert lost.value.status == "unknown" and rental.vast.count("destroy") > 10
        return
    rental.destroyed_within(10 + 2 * LOOK)
    assert rental.end().failure == "timed-out"


@pytest.mark.parametrize("later", [False, True])
@pytest.mark.parametrize(
    "fault",
    [
        Fault("schedule", status=500),
        Fault("schedule"),
        Fault("schedule", "after"),
        Fault("schedule", status=403),
        Fault("schedules", status=500),
    ],
)
def test_the_schedule_has_three_tries(rental: Rental, fault: Fault, later: bool) -> None:
    rental.vast.faults = [fault, fault]
    rental.submit()
    assert rental.ids.keys() == {LABEL_KIND, INSTANCE_KIND}
    if later:
        rental.open(terms=None)
    assert rental.follow(120) is None
    assert not rental.vast.faults and len(own_schedules(rental)) == 1
    assert rental.vast.count("destroy") == 0


@pytest.mark.parametrize(
    "fault", [Fault("schedule", status=500), Fault("schedule"), Fault("schedule", status=403)]
)
def test_no_job_runs_without_a_schedule(rental: Rental, fault: Fault) -> None:
    rental.vast.faults = [fault] * 3
    rental.submit()
    rental.says("running")
    rental.starts()
    rental.destroyed_within(60)
    assert rental.time.seconds >= 30  # Three tries at once would meet the same short failure.
    end = rental.end()
    assert end.failure == "infrastructure-failure"
    assert "Forge could not schedule its end at Vast.ai" in end.message
    assert rental.vast.count("schedule") == 3


@pytest.mark.parametrize("lost", [False, True])
@pytest.mark.parametrize(
    ("price", "stays"), [(0.15, True), (0.15005, True), (0.1502, False), (0.3, False)]
)
def test_a_machine_that_costs_more_than_allowed_goes(
    rental: Rental, price: float, stays: bool, lost: bool
) -> None:
    rental.vast.new_instance = {"dph_total": price}
    rental.vast.faults = [Fault("create", "after")] * lost
    rental.submit()
    if stays:
        assert rental.follow(300) is None and rental.vast.count("destroy") == 0
        return
    assert rental.follow(1) is None
    rental.destroyed_within(LOOK)
    end = rental.end()
    assert end.failure == "infrastructure-failure"
    assert f"It costs ${price:g}/h, and max_price_per_hour allows $0.15/h" in end.message


@pytest.mark.parametrize("price", [0.1, 0.3])
def test_the_price_can_show_up_later_and_counts_once(rental: Rental, price: float) -> None:
    rental.vast.new_instance = {"dph_total": None}
    rental.submit()
    assert rental.follow(60) is None
    shown = rental.vast.instances[rental.instance]
    shown["dph_total"] = price
    if price > TERMS.max_price_per_hour:
        rental.destroyed_within(2 * LOOK)
        assert "It costs $0.3/h" in rental.end().message
        return
    assert rental.follow(60) is None
    shown["dph_total"] = 0.2  # Forge accepts no new price, and a running job is not lost for it.
    assert rental.follow(60) is None and rental.vast.count("destroy") == 0


# What shows that a machine is gone.


def test_not_found_alone_does_not_end_a_job(rental: Rental) -> None:
    rental.submit()
    rental.says("running")
    rental.starts()
    vast = rental.vast
    vast.unshown = {rental.instance}
    assert rental.follow(300) is None
    assert vast.count("destroy") == 0 and rental.observed[-1] == "running"

    # Neither shows it, but Vast.ai still accepts the request to destroy it.
    vast.unlisted = {rental.instance}
    rental.destroyed_within(LOOK)
    assert rental.observed[-1] == "cancelling"
    assert rental.end().failure == "infrastructure-failure"


@pytest.mark.parametrize("action", ["show", "list", "destroy"])
@pytest.mark.parametrize("status", [401, 403, 500])
def test_an_error_is_not_the_end_of_a_job(rental: Rental, action: str, status: int) -> None:
    rental.submit()
    assert rental.follow(1) is None
    del rental.vast.instances[rental.instance]
    rental.vast.faults = [Fault(action, status=status)]
    if status == 500:
        assert rental.end().failure == "infrastructure-failure"
        assert any("Forge cannot see the job" in note for note in rental.notes)
        return
    # follow_jobs reports it as a job that Forge cannot follow.
    with pytest.raises(VastRefused):
        rental.follow(LOOK)


# Whose machine it is.


def test_a_machine_with_another_label_is_not_touched(rental: Rental) -> None:
    rental.submit()
    vast, number = rental.vast, rental.instance
    vast.instances[number]["label"] = "mine now"
    rental.says("exited")
    assert rental.follow(60) is None
    rental.follower.cancel("user")
    assert rental.follow(60) is None
    assert vast.count("destroy") == 0 and number in vast.instances
    assert f"To destroy it: vastai destroy instance {number}" in rental.notes[-1]
    assert "mine now" not in "".join(rental.notes)


def test_a_label_has_to_match_to_its_end(rental: Rental) -> None:
    rental.vast.faults = [Fault("create")]
    rental.submit()
    other = rental.vast.add_instance(f"forge-{rental.key}-other-1798326022")
    assert rental.follow(30) is None
    assert INSTANCE_KIND not in rental.ids and other in rental.vast.instances


@pytest.mark.parametrize("unshown", [False, True])
@pytest.mark.parametrize("place", ["starts", "reports"])
def test_a_file_can_name_only_a_machine_of_the_attempt(
    rental: Rental, place: str, unshown: bool
) -> None:
    vast = rental.vast
    vast.faults = [Fault("create", "after")]
    rental.submit()
    own = max(vast.instances)
    foreign = str(min(vast.instances))

    def name(instance: str) -> None:
        if place == "starts":
            rental.starts(instance)
        else:
            rental.reports("It did not get the job", instance=instance)

    name(foreign)
    vast.unlisted.add(own)
    vast.unshown = {int(foreign)} if unshown else set()
    assert rental.follow(40) is None and INSTANCE_KIND not in rental.ids

    # The machine is gone before Forge looks, so only the file has its ID.
    rental.files.remove(f"attempts/{rental.key}", recursive=True)
    del vast.instances[own]
    name(str(own))
    assert rental.follow(LOOK) is None
    assert rental.instance == own
    assert rental.end().failure == "infrastructure-failure"


@pytest.mark.parametrize("name", ["instance-1", "0", "-5", "1/../2", "９", ""])
def test_a_file_without_a_usable_id_names_nothing(rental: Rental, name: str) -> None:
    rental.vast.faults = [Fault("create")]
    rental.submit()
    rental.reports("It did not get the job", instance=name or " ")
    assert rental.follow(30) is None
    assert INSTANCE_KIND not in rental.ids and rental.vast.count("show") == 0


# Cancel.


@pytest.mark.parametrize(("faults", "looks"), DESTROY)
def test_a_cancel_destroys_the_machine(
    rental: Rental, faults: tuple[Fault, ...], looks: int
) -> None:
    rental.submit()
    assert rental.follow(100) is None
    rental.vast.faults = list(faults)
    rental.follower.cancel("user")
    rental.destroyed_within(LOOK * looks)
    end = rental.end()
    assert end.failure == "cancelled"
    assert not own_schedules(rental) and not rental.stored(bundle_path(rental.key))


@pytest.mark.parametrize("shows_up", [False, True])
def test_a_cancel_looks_for_a_machine_without_an_id(rental: Rental, shows_up: bool) -> None:
    """Forge was killed after it sent the request, so nobody knows whether a machine exists."""
    vast = rental.vast
    vast.faults = [Fault("create", "after" if shows_up else "before")]
    rental.submit()
    newest = max(vast.instances)
    vast.unlisted.add(newest)
    rental.open(terms=None)
    rental.follower.cancel("user")
    assert rental.follow(40) is None
    if shows_up:
        assert newest in vast.instances
        vast.unlisted.clear()
        assert rental.follow(LOOK) is None
        assert newest not in vast.instances
    end = rental.follow(90)
    assert end is not None and end.failure == "cancelled"
    assert rental.time.seconds >= 60


def test_a_cancel_before_anything_was_sent_does_not_wait(rental: Rental) -> None:
    rental.follower.cancel("user")
    end = rental.follow(35)
    assert end is not None and end.failure == "cancelled"


# The result.


@pytest.mark.parametrize(("faults", "looks"), DESTROY)
@pytest.mark.usefixtures("gpu")
def test_a_receipt_counts_once_the_machine_is_gone(
    rental: Rental, faults: tuple[Fault, ...], looks: int
) -> None:
    rental.submit()
    rental.says("running")
    rental.works()
    rental.vast.faults = list(faults)
    start = rental.time.seconds
    end = rental.end()
    assert end.receipt is not None and end.failure is None
    assert rental.time.seconds - start <= 5
    assert not own_schedules(rental) and not rental.stored(bundle_path(rental.key))
    assert not rental.reason


@pytest.mark.usefixtures("gpu")
def test_a_receipt_leaves_no_reason_for_a_later_cancel(rental: Rental) -> None:
    rental.submit()
    rental.vast.keep = {rental.instance}
    rental.works()
    assert rental.follow(LOOK) is None
    rental.follower.cancel("run-failed")
    rental.vast.keep = set()
    end = rental.end()
    assert end.receipt is not None and rental.reason is None


@pytest.mark.usefixtures("gpu")
def test_a_receipt_counts_after_a_minute_anyway(rental: Rental) -> None:
    rental.submit()
    rental.works()
    rental.vast.keep = {rental.instance}
    assert rental.follow(59) is None
    end = rental.follow(LOOK)
    assert end is not None and end.receipt is not None
    assert "The step finished, but Forge could not stop its job" in rental.notes[-2]
    assert f"vast-instance {rental.instance}" in rental.notes[-2]


@pytest.mark.usefixtures("gpu")
def test_an_error_file_beside_an_outcome_changes_nothing(
    project: R2Project,  # noqa: F811 - a fixture
    rental: Rental,
) -> None:
    failing = Rental(project, rental.vast, launch(project, "fail"))
    failing.submit()
    failing.works()
    failing.reports("The worker did not end in time, so the supervisor stopped it")
    del rental.vast.instances[failing.instance]
    end = failing.end()
    assert end.failure == "code-failure" and end.outcome is not None
    assert end.message == end.outcome.message and "The loss is not a number" in end.message
    assert_no_secret(failing)


@pytest.mark.usefixtures("gpu")
def test_a_receipt_beside_an_error_file_and_a_cancel_counts(rental: Rental) -> None:
    rental.submit()
    rental.works()
    rental.reports("The supervisor got a signal")
    rental.follower.cancel("user")
    assert rental.end().receipt is not None


def test_a_storage_that_does_not_answer_is_no_missing_worker(rental: Rental) -> None:
    rental.submit()
    rental.says("running")
    rental.time.wait(QUEUE + 60)
    rental._project.server.faults = [R2Fault("GetObject")] * 200
    assert rental.follow(30) is None
    assert rental.vast.count("destroy") == 0


# The keys of the user.


@pytest.mark.parametrize("place", ["variable", "variable beside an unreadable file", "file"])
def test_a_job_with_the_key_of_the_user_is_refused(
    project: R2Project,  # noqa: F811 - a fixture
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    place: str,
) -> None:
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    monkeypatch.delenv("VAST_API_KEY", raising=False)
    path = tmp_path / "config" / "vastai" / "vast_api_key"
    project.write(
        "helper.py", f"KEY = '{KEY}'\n\n\ndef add(a: int, b: int) -> int:\n    return a\n"
    )
    step = project.launch(project.step("numbers"))
    project.build(step)  # Without a key of the user, this is only a text.
    if place != "file":
        monkeypatch.setenv("VAST_API_KEY", KEY)
        if place != "variable":
            path.mkdir(parents=True)
    else:
        path.parent.mkdir(parents=True)
        path.write_text(f"{KEY}\n")
        monkeypatch.setenv("VAST_API_KEY", "another-key")
    with pytest.raises(ValueError, match="helper.py holds the value of ") as error:
        project.build(step)
    assert (str(path) if place == "file" else "VAST_API_KEY") in str(error.value)
    assert KEY not in str(error.value)


# All parts together.


@pytest.mark.usefixtures("gpu")
def test_a_rented_machine_runs_the_step(
    project: R2Project,  # noqa: F811 - a fixture
    rental: Rental,
    machine: Machine,  # noqa: F811 - a fixture
) -> None:
    """The process that Vast.ai would start runs with exactly what Forge sent."""
    vast = rental.vast
    rental.time = RealClock()
    rental.plan()
    rental.submit()
    (create,) = [item for item in vast.requests if item.action == "create"]
    assert create.body["args"] == list(supervisor_arguments())
    machine.environment.update(create.body["env"])
    machine.environment.update(
        {
            "CONTAINER_API_KEY": KEY,
            "CONTAINER_ID": str(rental.instance),
            "FORGE_VAST_URL": vast.endpoint,
            "PATH": os.pathsep.join((machine.environment["PATH"], os.environ["PATH"])),
        }
    )
    rental.says("running")
    ends: list[AttemptEnd | LostJob] = []

    def finish(_: OpenAttempt, end: AttemptEnd | LostJob) -> None:
        ends.append(end)

    machine.start()
    stopped = follow_jobs(
        [rental.follower], check=lambda: None, reason=lambda _: "user", finish=finish
    )
    (end,) = ends
    assert stopped is None and isinstance(end, AttemptEnd), machine.output
    assert end.receipt is not None, (end, machine.output)
    assert project.value(rental.launch) == [1, 2]
    assert rental.instance not in vast.instances and not own_schedules(rental)
    assert not rental.stored(bundle_path(rental.key)) and not rental.stored(error_path(rental.key))
    texts = machine.texts() + "".join(rental.notes)
    assert KEY not in texts and not re.search("X-Amz-Signature", texts)
