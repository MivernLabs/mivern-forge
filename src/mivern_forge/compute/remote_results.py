"""Read what remote attempts and results left in their file locations."""

from __future__ import annotations

from collections.abc import Callable, Mapping

from pydantic import ValidationError

from mivern_forge.compute.copies import Check, answered, check_files
from mivern_forge.compute.records import Receipt
from mivern_forge.compute.remote import FileLocation
from mivern_forge.compute.remote_follow import AttemptRecords, read_records, same_storage
from mivern_forge.compute.steps import UnreadableReceipt, new_attempt
from mivern_forge.compute.targets import Targets
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef
from mivern_forge.pipeline.planning import PlannedStep
from mivern_forge.pipeline.state import Location, SavedAttempt, SavedResult


class RemoteResults:
    """Check remote files without a change to the state.

    ``read_receipt`` returns the saved JSON receipt of a result. Every method can raise ValueError for
    files that are not usable and OSError if the provider does not answer.
    """

    def __init__(self, targets: Targets, read_receipt: Callable[[int], str]) -> None:
        self._targets = targets
        self._read_receipt = read_receipt

    def same_storage(self, location: Location, check: Check) -> bool:
        """Say whether the saved storage still exists and was not created again."""
        target = self._targets.saved(location)
        return answered(lambda: same_storage(target, location), check)

    def is_away(self, location: Location, check: Check) -> bool:
        """Say whether files that are missing can still exist.

        Only a location with a known wait shows that a file is gone.
        """
        if not self.same_storage(location, check):
            return True
        return self._targets.saved(location).files.settle_seconds is None

    def manifest(self, result_id: int, ref: ArtifactRef) -> ArtifactManifest:
        """Return the manifest of a remote output, which its receipt holds."""
        try:
            receipt = Receipt.model_validate_json(self._read_receipt(result_id))
        except ValidationError as error:  # A ValueError would say that the files are corrupt.
            raise RuntimeError(
                f"This Forge version cannot read the receipt of {ref.path}. Use a newer one"
            ) from error
        return next(output.manifest for output in receipt.outputs.values() if output.ref == ref)

    def check_files(
        self, location: Location, result_id: int, ref: ArtifactRef, check: Check
    ) -> FileLocation:
        """Raise ValueError if a file of a result is missing. Its digest is not checked."""
        try:
            if not self.same_storage(location, check):
                raise FileNotFoundError(f"The storage {location} is not there any more")
        except OSError as error:
            raise ValueError(f"Unverified artifact at {ref.path}: {error}") from error
        files = self._targets.saved(location).files
        check_files(files, ref, self.manifest(result_id, ref), check)
        return files

    def check_outputs(self, result: SavedResult, check: Check) -> dict[str, ArtifactRef]:
        refs = {name: ArtifactRef.model_validate(value) for name, value in result.outputs.items()}
        for ref in refs.values():
            self.check_files(result.location, result.result_id, ref, check)
        return refs

    def receipt(
        self,
        attempt: SavedAttempt,
        step: PlannedStep,
        *,
        run_id: str,
        task_key: str,
        inputs: Mapping[str, ArtifactRef],
        check: Check,
    ) -> Receipt | None:
        """Return the receipt of an ended attempt, if it left a valid one.

        Raise UnreadableReceipt if the job finished and its files cannot be used.
        """
        assert step.compute is not None  # The same result key means the same kind of step.
        if not self.same_storage(attempt.location, check):
            return None
        files = self._targets.saved(attempt.location).files
        identity = new_attempt(run_id, attempt.step, task_key, attempt.attempt_id)
        request = step.compute.request.model_copy(update={"inputs": dict(inputs)})

        def read() -> AttemptRecords:
            return read_records(
                files,
                identity,
                request,
                outputs=step.operation.outputs,
                producer=step.operation.producer(task_key),
            )

        records = answered(read, check)
        if records.accepted is not None:
            return records.accepted.receipt
        unknown = next((item for item in records.receipts if item.state == "unknown"), None)
        if unknown is not None:
            raise UnreadableReceipt(f"The job finished, but Forge cannot use it. {unknown.reason}")
        return None
