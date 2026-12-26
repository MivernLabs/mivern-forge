"""Run a remote step on a machine that Forge rents at Vast.ai for this one attempt.

Vast.ai does not end an instance at a time that its user chooses. Three parts can do it: the
supervisor on the machine, a schedule at Vast.ai, and this provider while a Forge process runs.
"""

from __future__ import annotations

import hashlib
import re
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime, timedelta

from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.records import StartMarker, decode_record
from mivern_forge.compute.remote import (
    JobNotStarted,
    JobStatus,
    Note,
    ProviderRefused,
    ProviderStatus,
    ProviderUnavailable,
    RemoteJob,
    RemoteTask,
    SaveId,
)
from mivern_forge.compute.vast_client import (
    InstanceRequest,
    NothingRented,
    OfferGone,
    VastClient,
    VastInstance,
    VastOffer,
    VastRefused,
)
from mivern_forge.compute.vast_job import (
    JOB_ENV,
    SupervisorJob,
    WorkerError,
    bundle_path,
    error_path,
    pack_bundle,
    supervisor_arguments,
)
from mivern_forge.compute.vast_offers import RentalTerms, find_offers, rented_disk

LABEL_KIND = "vast-label"
INSTANCE_KIND = "vast-instance"
SCHEDULE_KIND = "vast-schedule"
# Left for the end of the wrapper, which comes this long before the deadline.
FINISH_MARGIN_SECONDS = 300

# The supervisor needs up to about 3 minutes from the stop time to its first request to destroy the
# machine. After this, the schedule of Vast.ai does it. The address of the error file ends here too.
_AFTER_DEADLINE = timedelta(minutes=10)
_SCHEDULE_LENGTH = timedelta(hours=24)
_SCHEDULE_TRIES = 3
_SCHEDULE_WAIT_SECONDS = 15.0
_OFFER_TRIES = 5
# Only for rounding. Over the longest attempt of 7 days it is less than 2 cents.
_PRICE_TOLERANCE = 0.0001
_WAITING = (None, "created", "loading", "running", "rebooting", "frozen")
_ENDED = ("exited", "stopped")
# Vast.ai goes on loading an image that Docker cannot get, until somebody destroys the instance.
# The reason follows a colon and a space, which the address of an image cannot hold.
_NO_IMAGE = re.compile(
    r"Error response from daemon: (.*: )?"
    r"(manifest unknown|no matching manifest|pull access denied|denied|unauthorized)([:\s]|$)"
)
_REPORT_LENGTH = 500


class VastProvider:
    """The jobs of a user at Vast.ai. ``files`` holds the job of each attempt and its records.

    Without ``terms`` this follows jobs and cannot start one. ``clock`` measures waits in seconds,
    and ``now`` is the time that the limits of an attempt refer to.

    Forge owns an instance if its label is the one of the attempt. It touches no other.
    """

    name = "vast"
    job_kind = INSTANCE_KIND

    def __init__(
        self,
        client: VastClient,
        files: R2Location,
        terms: RentalTerms | None,
        *,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._client = client
        self._files = files
        self._terms = terms
        self._clock = clock
        self._now = now
        # What this process knows of an instance. A later process finds it out again.
        self._ending: dict[str, str] = {}
        self._price_checked: set[str] = set()
        self._schedules: dict[str, str] = {}
        self._schedule_tries: dict[str, tuple[int, float]] = {}
        self._started: set[str] = set()
        self._gone: dict[str, str] = {}

    def submit(self, job: RemoteJob, save_id: SaveId, note: Note) -> None:
        if self._terms is None:
            raise ValueError("Forge needs the price limits of a profile to rent a machine")
        key, limits = job.execution_key, job.limits
        task = RemoteTask.model_validate_json(job.task)
        try:
            offers = find_offers(
                self._client,
                job.request,
                self._terms,
                lifetime=limits.deadline + _AFTER_DEADLINE - self._now(),
                input_bytes=self._input_bytes(task),
            )
            request = self._instance_request(job, task)
        except ProviderUnavailable as error:
            raise OSError(f"{error}. Nothing was rented") from error

        save_id(LABEL_KIND, request.label)
        try:
            offer, number = self._rent(offers, request, limits.start_by)
        except JobNotStarted:
            self._remove_bundle(key)
            raise
        save_id(INSTANCE_KIND, number)
        ends = self._now() + timedelta(seconds=offer.duration)
        note(
            f"Offer {offer.id}, {offer.num_gpus} {offer.gpu_name}, ${offer.dph_total:.3g}/h, "
            f"rental ends {ends:%Y-%m-%d}"
        )
        self._schedule_end(number, request.label)
        if schedule := self._schedules.get(number):
            save_id(SCHEDULE_KIND, schedule)

    def lookup(self, execution_key: str) -> tuple[str, ...]:
        listed = self._client.list_instances()
        found = tuple(
            str(instance.id) for instance in listed if _is_label_of(instance.label, execution_key)
        )
        if found:
            return found
        # A job that is over has destroyed its instance, and only its files name it.
        others = {str(instance.id) for instance in listed}
        for number in self._reported_instances(execution_key):
            if number in others:
                continue
            shown = self._client.show_instance(int(number))
            if shown is None or _is_label_of(shown.label, execution_key):
                return (number,)
        return ()

    def status(self, ids: Mapping[str, str], cancel_requested: bool) -> JobStatus:
        number, label = ids.get(INSTANCE_KIND), ids.get(LABEL_KIND)
        ended: ProviderStatus = "cancelled" if cancel_requested else "exited"
        if number is not None and (description := self._gone.get(number)) is not None:
            return JobStatus(ended, description)
        alive = self._alive(ids)
        if alive is None:
            message = (
                f"Instance {number} does not have the label that Forge gave it, so Forge does not "
                f"touch it. It can cost money. To destroy it: vastai destroy instance {number}"
            )
            return JobStatus("unknown", message)
        if number is None:
            if not cancel_requested:
                return JobStatus("unknown", "Forge has no instance ID")
            if not alive:
                if label is not None:
                    self._remove_bundle(_key(label))
                return JobStatus("cancelled", f"Vast.ai has no instance with the label {label}")
        elif not alive:
            # The list and the instance itself agree. This answer settles it.
            if self._client.destroy_instance(int(number)):
                return JobStatus("cancelling", f"Vast.ai destroys instance {number}")
            self._gone[number] = self._describe_end(number, ids)
            return JobStatus(ended, self._gone[number])
        instance = alive[0]
        reason = "Forge cancelled the job" if cancel_requested else self._reason_to_end(instance)
        if reason is not None:
            self._destroy(alive)
            return JobStatus("cancelling", f"Vast.ai destroys instance {instance.id}. {reason}")
        if label is not None and SCHEDULE_KIND not in ids:
            self._schedule_end(str(instance.id), label)
        return self._progress(instance, label)

    def cancel(self, ids: Mapping[str, str]) -> None:
        self._destroy(self._alive(ids) or ())

    # Before the machine runs.

    def _input_bytes(self, task: RemoteTask) -> int:
        folders = {ref.path for ref in task.inputs.values()}
        return sum(sum(self._files.list(folder).values()) for folder in folders)

    def _instance_request(self, job: RemoteJob, task: RemoteTask) -> InstanceRequest:
        """Upload the job, and describe the machine that runs it.

        Whoever can read the environment of the instance can fetch the job until ``start_by``.
        """
        key, limits, now = job.execution_key, job.limits, self._now()
        if job.request.image is None:
            raise ValueError("Write a digest-pinned image in the step or profile")
        if now >= limits.start_by:
            raise _too_late()
        bundle = pack_bundle(job, self._files.sign_worker_access(task, now))
        error_url = self._files.sign_url(
            "PUT", error_path(key), limits.deadline + _AFTER_DEADLINE - now
        )
        settings = SupervisorJob(
            bundle_url=self._files.sign_url("GET", bundle_path(key), limits.start_by - now),
            bundle_sha256=hashlib.sha256(bundle).hexdigest(),
            error_url=error_url,
            start_by=limits.start_by.timestamp(),
            deadline=limits.deadline.timestamp(),
            max_duration=limits.max_duration,
        )
        self._files.upload({bundle_path(key): bundle})
        return InstanceRequest(
            image=job.request.image,
            label=f"{_label_start(key)}{int(limits.deadline.timestamp())}",
            disk_gb=rented_disk(job.request),
            args=supervisor_arguments(),
            # Replaces the entrypoint of the image, or is one more argument that it runs.
            onstart="env",
            environment={JOB_ENV: settings.encoded()},
        )

    def _rent(
        self, offers: Sequence[VastOffer], request: InstanceRequest, start_by: datetime
    ) -> tuple[VastOffer, str]:
        """Rent the first offer that is still there. Return it with the ID of the instance.

        Raise JobNotStarted if certainly no instance exists. With ProviderUnavailable one can exist.
        """
        for offer in offers[:_OFFER_TRIES]:
            if self._now() >= start_by:
                raise _too_late()
            try:
                return offer, str(self._client.create_instance(offer.id, request))
            except OfferGone:
                continue
            except (VastRefused, NothingRented) as error:
                again = isinstance(error, NothingRented)
                raise JobNotStarted(f"{error}. Nothing was rented", again=again) from error
        raise JobNotStarted(
            "Each Vast.ai offer that Forge tried was gone before it could rent it. Nothing was rented",
            again=True,
        )

    def _schedule_end(self, number: str, label: str) -> None:
        """Let Vast.ai destroy the instance if Forge and the supervisor do not.

        After the third failure Forge ends the job, so that no job runs without this protection.
        """
        tries, wait_until = self._schedule_tries.get(number, (0, 0.0))
        deadline = _deadline(label)
        if number in self._schedules or self._now() >= deadline:
            return
        if tries and self._clock() < wait_until:
            return
        start = deadline + _AFTER_DEADLINE
        try:
            schedule = self._client.schedule_destroy(
                int(number), start=start, end=start + _SCHEDULE_LENGTH
            )
        except (ProviderUnavailable, ProviderRefused) as error:
            tries += 1
            self._schedule_tries[number] = tries, self._clock() + _SCHEDULE_WAIT_SECONDS
            if tries >= _SCHEDULE_TRIES:
                self._ending[number] = (
                    "Forge could not schedule its end at Vast.ai, so it does not let the job run "
                    f"without that protection. {error}"
                )
            return
        self._schedules[number] = str(schedule)

    # While the machine runs.

    def _alive(self, ids: Mapping[str, str]) -> tuple[VastInstance, ...] | None:
        """Return the instances of an attempt that Vast.ai still has, or None if one is not ours.

        That Vast.ai does not find an instance does not show alone that it is gone, so an instance
        counts as long as the list has it.
        """
        number, label = ids.get(INSTANCE_KIND), ids.get(LABEL_KIND)
        if number is not None:
            shown = self._client.show_instance(int(number))
            if shown is not None:
                # Without a label, the ID is the one from the answer that made the instance.
                return (shown,) if shown.label in (None, label) else None
        return () if label is None else self._client.list_instances(label)

    def _reason_to_end(self, instance: VastInstance) -> str | None:
        """Return why an instance has to go now, if it has to."""
        number = str(instance.id)
        if instance.actual_status in _ENDED:
            self._ending.setdefault(number, "Its container ended")
        if instance.actual_status == "loading" and _NO_IMAGE.match(instance.status_msg or ""):
            self._ending.setdefault(
                number,
                "It cannot load the image, which does not exist, is private or is not for amd64",
            )
        price = instance.dph_total
        if self._terms is not None and price is not None and number not in self._price_checked:
            limit = self._terms.max_price_per_hour
            if price > limit + _PRICE_TOLERANCE:
                self._ending.setdefault(
                    number,
                    f"It costs ${price:.4g}/h, and max_price_per_hour allows ${limit:g}/h",
                )
            self._price_checked.add(number)
        return self._ending.get(number)

    def _progress(self, instance: VastInstance, label: str | None) -> JobStatus:
        said = f"Vast.ai says {instance.actual_status or 'nothing yet'}"
        if instance.actual_status not in _WAITING:
            return JobStatus("unknown", f"{said} for instance {instance.id}")
        number = str(instance.id)
        if number not in self._started and label is not None:
            path = _start_path(_key(label))
            try:
                marker = self._files.read(path)
            except (ProviderUnavailable, ProviderRefused) as error:
                return JobStatus("unknown", f"Forge cannot see whether the job started. {error}")
            if marker is None:
                # An image can also run a program of its own, so "running" does not say enough.
                return JobStatus("queued", said)
            self._started.add(number)
        return JobStatus("running", said)

    def _destroy(self, instances: Sequence[VastInstance]) -> None:
        """Ask Vast.ai to destroy instances. Later looks see whether they are gone."""
        for instance in instances:
            self._client.destroy_instance(instance.id)

    # When the machine is gone.

    def _describe_end(self, number: str, ids: Mapping[str, str]) -> str:
        """Remove what the attempt does not need any more, and say why its machine ended."""
        parts = [f"Instance {number} is gone", self._ending.get(number)]
        if (label := ids.get(LABEL_KIND)) is not None:
            key = _key(label)
            try:
                parts.append(self._reported_problem(key))
            except ProviderRefused as error:
                parts.append(f"Forge cannot read its error file. {error}")
            self._remove_bundle(key)
        schedule = ids.get(SCHEDULE_KIND, self._schedules.get(number))
        if schedule is not None:
            # One that stays finds no instance, and ends a day after the attempt.
            with suppress(ProviderUnavailable, ProviderRefused):
                self._client.delete_schedule(int(schedule))
        return ". ".join(part.strip().rstrip(".") for part in parts if part)

    def _remove_bundle(self, key: str) -> None:
        """Remove the job with its keys. If that fails, the keys still end after the deadline."""
        with suppress(ProviderUnavailable, ProviderRefused):
            self._files.remove(bundle_path(key))

    def _reported_error(self, key: str) -> WorkerError | None:
        content = self._files.read(error_path(key))
        try:
            return None if content is None else WorkerError.model_validate_json(content)
        except ValueError:
            return None

    def _reported_problem(self, key: str) -> str | None:
        """Return what the supervisor said about a machine that left no record of the attempt."""
        report = self._reported_error(key)
        if report is None:
            return None
        lines = report.output.strip().splitlines()
        last = f". Its last line was: {lines[-1].strip()}" if lines else ""
        return f"{report.message}{last}"[:_REPORT_LENGTH]

    def _reported_instances(self, key: str) -> list[str]:
        """Return the instance IDs that the files of an attempt name."""
        found = []
        content = self._files.read(_start_path(key))
        if content is not None:
            marker = decode_record(content, StartMarker).record
            if marker is not None:
                found.append(marker.provider_job_id)
        if (report := self._reported_error(key)) is not None:
            found.append(report.instance)
        return [number for number in found if re.fullmatch("[1-9][0-9]{0,18}", number)]


def _too_late() -> JobNotStarted:
    return JobNotStarted(
        "The search for a machine took longer than max_queue_time. Nothing was rented", again=True
    )


def _label_start(key: str) -> str:
    return f"forge-{key}-"


def _is_label_of(label: str | None, key: str) -> bool:
    return re.fullmatch(f"{re.escape(_label_start(key))}[0-9]+", label or "") is not None


def _key(label: str) -> str:
    return label.removeprefix("forge-").rpartition("-")[0]


def _deadline(label: str) -> datetime:
    """Return the deadline in a label, with which every Forge can see that a machine is overdue."""
    return datetime.fromtimestamp(int(label.rpartition("-")[2]), UTC)


def _start_path(key: str) -> str:
    return f"attempts/{key}/start.json"
