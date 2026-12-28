from __future__ import annotations

import re
import uuid
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import Field, JsonValue, PrivateAttr, field_validator

from mivern_forge.compute.images import LockedImage
from mivern_forge.compute.inventory import RequestCheck, check_request, probe_machine
from mivern_forge.compute.locked_image import LockedBuild, resolve_locked_image
from mivern_forge.compute.profile import ComputeProfile, ModalProfile
from mivern_forge.compute.provider_rules import ProviderRules, require_provider_rules
from mivern_forge.compute.records import ComputeRequest, Device, StepSource
from mivern_forge.pipeline.artifacts import NAME, SHA256, ArtifactRef, Record, digest
from mivern_forge.pipeline.entry_order import ORDER, entry_order
from mivern_forge.pipeline.identity_environment import SourceInventory, _git_root
from mivern_forge.pipeline.identity_keys import compute_identity
from mivern_forge.pipeline.operations import BoundParameters, Operation, OperationRegistry
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.tasks import OperationIdentity, semantic_task_key


@dataclass(frozen=True)
class ComputeSource:
    request: ComputeRequest
    step: StepSource
    # Whether the step calls a training adapter, with any of its methods.
    training_adapter: bool = False
    locked_image: LockedImage | None = None


class StepSpec(Record):
    operation: str
    params: dict[str, Any] = Field(default_factory=dict)
    inputs: dict[str, str | ArtifactRef] = Field(default_factory=dict)
    needs: tuple[str, ...] = ()
    cache: Literal["reuse", "never"] | None = None
    executor: Literal["local"] = "local"
    # The parameter that gets one value for each part, with the reference to the list or the list.
    each: dict[str, str | list[JsonValue]] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class PipelineSpec(Record):
    apiVersion: Literal["mivern.pipeline/v1"]
    kind: Literal["Pipeline"]
    name: str = Field(min_length=1)
    steps: dict[str, StepSpec] = Field(min_length=1)
    _source: Mapping[str, str] | None = PrivateAttr(default=None)
    _compute: Mapping[str, ComputeSource] = PrivateAttr(default_factory=dict)
    _max_failed_parts: Mapping[str, int] = PrivateAttr(default_factory=dict)

    @field_validator("steps")
    @classmethod
    def safe_step_names(cls, steps: dict[str, StepSpec]) -> dict[str, StepSpec]:
        if any(not re.fullmatch(NAME, name) for name in steps):
            raise ValueError("Invalid pipeline step name")
        return steps


def step_reference(value: str) -> tuple[str, str]:
    """Split a reference into its step and output.

    The runner also refers to one part of a step, such as ``step://clean:0/result``. No plan has a
    step with that name, so a pipeline that refers to a part fails as for any missing step.
    """
    name = r"[A-Za-z][A-Za-z0-9_.-]*"
    match = re.fullmatch(rf"step://({name}(?::[0-9]+)?)/({name})", value)
    if match is None:
        raise ValueError(f"Invalid step artifact reference: {value}")
    return match.group(1), match.group(2)


NoReuse = Literal["cache_never", "equal_cache_never", "code_uncertain"]


def steps_without_reuse(steps: Mapping[str, Any]) -> dict[str, NoReuse]:
    """Say why steps of a plan snapshot do not look for results of other runs.

    A step that never reuses can share a result key with a step that does, and equal keys share
    one result in a run. Such a step must not get files of another run that way.
    """
    operations = {
        name: digest([entry["operation"], entry["params"], entry.get("compute")])
        for name, entry in steps.items()
    }
    never = {operations[name] for name, entry in steps.items() if entry["cache"] == "never"}
    return {
        name: "cache_never" if entry["cache"] == "never" else "equal_cache_never"
        for name, entry in steps.items()
        if operations[name] in never
    }


@dataclass(frozen=True)
class PlannedCompute:
    """A resolved compute request and the target checked for it."""

    request: ComputeRequest
    check: RequestCheck
    source: StepSource
    base_dir: Path
    target: Literal["local", "modal", "vast"] = "local"
    locked_image: LockedBuild | None = None

    @property
    def device(self) -> Device:
        assert self.check.device is not None
        return self.check.device


class CarriedResult(Record):
    """The user's choice to take a finished result instead of a run of the step.

    It names the attempt that made the files, with its run, step and result key.
    """

    run_id: str
    step: str
    attempt_id: str
    task_key: str = Field(pattern=SHA256)
    reason: str = Field(min_length=1)


class EarlierResults(Record):
    """Results of parts that the same earlier code and environment made.

    ``results`` has the attempt of each result under its key. A part takes the result whose key it
    would have with that code and environment.
    """

    code_sha256: str = Field(pattern=SHA256)
    environment_sha256: str = Field(pattern=SHA256)
    # Keys of Forge 0.1 do not cover the order of dictionary entries.
    keeps_order: bool
    results: dict[str, str]


class CarriedParts(EarlierResults):
    """The user's choice to take finished parts of a step with ``each`` from the run ``run_id``.

    Every other part of the step runs.
    """

    run_id: str
    reason: str = Field(min_length=1)


@dataclass(frozen=True)
class PlannedStep:
    name: str
    spec: StepSpec
    operation: Operation
    parameters: BoundParameters
    dependencies: tuple[str, ...]
    # Why the step does not look for saved results of other runs. Empty if it does.
    no_reuse: NoReuse | None = None
    # Without a compute request the step runs in the process that runs Forge.
    compute: PlannedCompute | None = None
    notes: tuple[str, ...] = ()
    carried: CarriedResult | None = None
    carried_parts: tuple[CarriedParts, ...] = ()
    # How many parts run beside the carried ones, if Forge knows the list before the run.
    parts_to_run: int | None = None
    remote_warnings: tuple[str, ...] = ()
    # How many parts of a step with ``each`` may fail. Like the limits, it is in no key.
    max_failed_parts: int | None = None

    def task_key(
        self, inputs: Mapping[str, ArtifactRef], earlier: EarlierResults | None = None
    ) -> str:
        """Return the result key, or the one that the step had with ``earlier`` code."""
        operation = OperationIdentity.from_operation(self.operation)
        semantic = self.parameters.semantic
        if earlier is not None:
            changed = {
                "code_sha256": earlier.code_sha256,
                "environment_sha256": earlier.environment_sha256,
            }
            operation = operation.model_copy(update=changed)
            if not earlier.keeps_order:
                semantic = {name: value for name, value in semantic.items() if name != ORDER}
        return semantic_task_key(
            operation,
            semantic,
            inputs,
            None if self.compute is None else compute_identity(self.compute.request),
        )

    def result_key(self, inputs: Mapping[str, ArtifactRef]) -> str:
        """Return the key of the result that the step gets. A carried one keeps its own key."""
        return self.task_key(inputs) if self.carried is None else self.carried.task_key

    @property
    def cache(self) -> Literal["reuse", "never"]:
        return self.spec.cache or self.operation.default_cache

    @property
    def problems(self) -> tuple[str, ...]:
        """Say why Forge cannot know the code of a step with ``cache="reuse"``."""
        trace = self.operation.trace
        return trace.no_reuse if trace is not None and self.cache == "reuse" else ()

    @property
    def warnings(self) -> tuple[str, ...]:
        """Name code and file inputs Forge cannot fully track for reuse."""
        trace = self.operation.trace
        if self.cache != "reuse":
            return self.remote_warnings
        return (
            *(() if trace is None else trace.warnings),
            *self.parameters.warnings,
            *self.remote_warnings,
        )

    @property
    def reusable(self) -> bool:
        """Say whether other runs may take the results of this step."""
        return self.cache == "reuse" and not self.problems


@dataclass(frozen=True)
class CompiledPlan:
    steps: tuple[PlannedStep, ...]
    snapshot: dict[str, Any]
    pipeline: str | None = field(default=None, compare=False, repr=False)
    profile: ComputeProfile | None = field(default=None, repr=False)
    _suffix: str = field(
        init=False, compare=False, repr=False, default_factory=lambda: uuid.uuid4().hex[:8]
    )

    @property
    def key(self) -> str:
        return digest(self.snapshot)

    @property
    def default_run_id(self) -> str:
        run_id = "run-" + self.key[:24]
        if any(step.operation.trace and step.operation.trace.outdated for step in self.steps):
            # The key covers the files, and this process can hold older code. Without the suffix,
            # the same command would find the older values after a reload or in a later process.
            return f"{run_id}-{self._suffix}"
        return run_id


def _has_digest(values: Collection[object]) -> bool:
    return any(isinstance(value, str) and re.fullmatch(SHA256, value) for value in values)


def _path_literals(
    value: object, *, beside_digest: bool, track_digest: bool
) -> Iterator[str | Path]:
    if isinstance(value, (str, Path)):
        if not beside_digest:
            yield value
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _path_literals(item, beside_digest=beside_digest, track_digest=track_digest)
    elif isinstance(value, dict):
        has_digest = track_digest and _has_digest(value.values())
        for item in value.values():
            yield from _path_literals(item, beside_digest=has_digest, track_digest=track_digest)


def existing_path_literals(
    value: object, *, cwd: Path, beside_digest: bool = False, track_digest: bool = True
) -> Iterator[tuple[str, Path]]:
    literals = _path_literals(value, beside_digest=beside_digest, track_digest=track_digest)
    for literal in dict.fromkeys(literals):
        text = str(literal)
        if text.strip() and "\n" not in text:
            yield text, cwd / literal


def untracked_file_warnings(
    arguments: Mapping[str, object], *, cwd: Path, dependencies: Collection[Path]
) -> tuple[str, ...]:
    warnings: dict[str, None] = {}
    has_digest = _has_digest(arguments.values())
    for name, value in arguments.items():
        for literal, path in existing_path_literals(value, cwd=cwd, beside_digest=has_digest):
            try:
                if not path.is_file() or path.resolve() in dependencies:
                    continue
            except (OSError, ValueError):
                # An arbitrary string need not be a valid path on this system.
                continue
            warning = (
                f"Input {name} names the file {literal!r}. Forge does not see changes "
                "to this file. Read it with FilesAdapter, pass a file digest from a listing "
                "step, use PandasAdapter for CSV or Parquet, or list it in code_dependencies."
            )
            warnings[warning] = None
    return tuple(warnings)


def compile_pipeline(
    path: str | Path,
    registry: OperationRegistry,
    store: FileArtifactStore | None = None,
) -> CompiledPlan:
    path = Path(path).resolve()
    try:
        spec = PipelineSpec.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid pipeline YAML: {error}") from error
    return compile_pipeline_spec(spec, path.parent, registry, store)


def _one_node_reason(source: ComputeSource, operation: Operation) -> str | None:
    """Say why a kind of step runs on one node only, whatever the target is."""
    if source.training_adapter:
        # An adapter does not know of the other nodes, so each node would train a model of its own.
        return (
            "A training adapter runs on one node. Remove nodes, or start the training on every "
            "node from a Python function"
        )
    if operation.trace is None:
        return (
            "A registered operation runs on one node. Remove nodes, or write the step as a "
            "Python function"
        )
    return None


def _plan_compute(
    sources: Mapping[str, ComputeSource],
    operations: Mapping[str, Operation],
    base_dir: Path,
    store: FileArtifactStore | None,
    profile: ComputeProfile | None,
    *,
    rules: ProviderRules[Any] | None,
) -> dict[str, PlannedCompute]:
    """Check every request against the selected target and collect every rejection."""
    if not sources:
        return {}
    target = "local" if profile is None else profile.provider
    if profile is None:
        folder = base_dir if store is None else store.root
        while not folder.exists():
            folder = folder.parent
        machine = probe_machine(folder)

    planned: dict[str, PlannedCompute] = {}
    problems: list[str] = []
    locked_builds: dict[LockedImage, LockedBuild | ValueError] = {}
    for name, source in sources.items():
        request = source.request
        locked = source.locked_image
        profile_image = locked is None and request.image is None
        if (
            profile_image
            and isinstance(profile, ModalProfile)
            and isinstance(profile.image, LockedImage)
        ):
            locked = profile.image
        build = None
        if locked is not None:
            label = "profile.image" if profile_image else f"{name}  image"
            if not isinstance(profile, ModalProfile):
                advice = (
                    "remove the step image for local compute"
                    if profile is None
                    else ("use a digest-pinned registry image for Vast.ai")
                )
                problems.append(f"  {label}: Use a Modal profile or {advice}")
                continue
            if locked not in locked_builds:
                try:
                    locked_builds[locked] = resolve_locked_image(
                        locked, base_dir, repository=_git_root(base_dir)
                    )
                except ValueError as error:
                    locked_builds[locked] = error
            outcome = locked_builds[locked]
            if isinstance(outcome, ValueError):
                problems.append(f"  {label}: {outcome}")
                continue
            build = outcome
            request = request.model_copy(update={"image": build.identity.key})
        if profile is None:
            check = check_request(request, folder, probe=lambda _: machine)
        else:
            assert rules is not None
            check = rules.check_request(request, profile)
        reasons = check.reasons
        if source.request.nodes > 1 and (reason := _one_node_reason(source, operations[name])):
            others = (item for item in reasons if item[0] != "nodes")
            reasons = (("nodes", reason), *others)
        if check.request is None or reasons:
            for setting, reason in reasons:
                # A setting of the profile is one problem, however many steps it stops.
                step = "" if setting.startswith("profile.") else f"{name}  "
                shown = "gpus" if setting == "gpus_per_node" else setting
                problems.append(f"  {step}{shown}: {reason}")
        else:
            planned[name] = PlannedCompute(
                check.request, check, source.step, base_dir, target, build
            )
    if problems:
        label = "This machine" if rules is None else rules.label
        raise ValueError(
            f"{label} cannot meet the compute request of each step:\n"
            + "\n".join(dict.fromkeys(problems))
        )
    return planned


def _linked_inputs(spec: PipelineSpec, step: StepSpec) -> dict[str, str]:
    """Return the parameter of ``each`` whose values are the results of other parts."""
    return {
        name: value
        for name, value in (step.each or {}).items()
        if isinstance(value, str)
        and (producer := spec.steps.get(step_reference(value)[0])) is not None
        and producer.each is not None
    }


def compile_pipeline_spec(
    spec: PipelineSpec,
    base_dir: str | Path,
    registry: OperationRegistry,
    store: FileArtifactStore | None = None,
    *,
    profile: ComputeProfile | None = None,
) -> CompiledPlan:
    """Compile an in-memory specification, resolving parameters against its declaring base."""
    sources = spec._compute
    max_failed_parts = spec._max_failed_parts
    spec = PipelineSpec.model_validate(spec.model_dump(mode="python"))
    base_dir = Path(base_dir).resolve()
    operations = {name: registry.require(step.operation) for name, step in spec.steps.items()}
    dependencies: dict[str, set[str]] = {}
    for name, step in spec.steps.items():
        operation = operations[name]
        if operation.funded:
            raise ValueError(
                "Funded operations require I3/I4; the local runner admits only $0 work"
            )
        inputs = {**step.inputs, **_linked_inputs(spec, step)}
        if set(inputs) != set(operation.inputs):
            raise ValueError(f"Input ports do not match the operation: {name}")
        dependencies[name] = set(step.needs)
        for port_name, value in inputs.items():
            expected = operation.inputs[port_name]
            if isinstance(value, str):
                producer, output = step_reference(value)
                if producer not in operations or output not in operations[producer].outputs:
                    raise ValueError(f"Missing artifact producer/output: {value}")
                actual_kind = operations[producer].outputs[output].kind
                actual_contract = operations[producer].outputs[output].contract
                dependencies[name].add(producer)
            else:
                actual_kind, actual_contract = value.kind, value.contract
                if store is None:
                    raise ValueError("An artifact store is required to verify existing inputs")
                store.read(value)
            if (actual_kind, actual_contract) != (expected.kind, expected.contract):
                raise ValueError(f"Incompatible artifact contract at {name}/{port_name}")
        if step.each is not None:
            if operation.bind_each is None:
                raise ValueError(
                    f"Step {name} has each, which only a Python function step can have"
                )
            for reference in step.each.values():
                if isinstance(reference, str):
                    producer, output = step_reference(reference)
                    if producer not in operations or output not in operations[producer].outputs:
                        raise ValueError(f"Missing artifact producer/output: {reference}")
                    dependencies[name].add(producer)
        if not dependencies[name] <= spec.steps.keys():
            raise ValueError(f"Missing ordering dependency at {name}")

    ordered: list[str] = []
    remaining = dict(dependencies)
    while remaining:
        ready = sorted(name for name, needs in remaining.items() if needs <= set(ordered))
        if not ready:
            raise ValueError("Pipeline has a dependency cycle")
        ordered.extend(ready)
        remaining = {name: needs for name, needs in remaining.items() if name not in ready}

    rules = None if profile is None else require_provider_rules(profile.provider)
    planned_compute = _plan_compute(sources, operations, base_dir, store, profile, rules=rules)
    inventory = SourceInventory(base_dir) if planned_compute and profile is not None else None
    steps: list[PlannedStep] = []
    snapshots: dict[str, dict[str, Any]] = {}
    for name in ordered:
        step, operation = spec.steps[name], operations[name]
        raw = operation.parameters.model_validate(step.params)
        bound = operation.bind(raw, base_dir)
        compute = planned_compute.get(name)
        notes: tuple[str, ...] = ()
        if compute is not None and (image := compute.request.image) is not None:
            assert inventory is not None
            operation = replace(
                operation,
                environment_sha256=inventory.image_environment(
                    image,
                    operation_sha256=operation.environment_sha256
                    if operation.trace is None
                    else None,
                ),
            )
            assert rules is not None
            notes = rules.plan_notes(compute.request, operation.replay_safe)
            if compute.locked_image is not None:
                notes = (*notes, *compute.locked_image.notes)
            if bound.placement:
                notes = (
                    *notes,
                    "It reads files of this machine, and Forge does not send them. "
                    "The image must have them at the same path.",
                )
        needs = tuple(sorted(dependencies[name]))
        steps.append(
            PlannedStep(
                name,
                step,
                operation,
                bound,
                needs,
                compute=compute,
                notes=notes,
                max_failed_parts=max_failed_parts.get(name),
            )
        )
        snapshots[name] = {
            "operation": operation.identity(),
            "params": bound.semantic,
            "inputs": {
                port: value if isinstance(value, str) else value.identity().model_dump(mode="json")
                for port, value in sorted(step.inputs.items())
            },
            "needs": sorted(dependencies[name]),
            "cache": step.cache or operation.default_cache,
        }
        if step.each is not None:
            snapshots[name]["each"] = step.each
        if compute is not None:
            snapshots[name]["compute"] = compute_identity(compute.request)
        if operation.trace is not None:
            snapshots[name][ORDER] = entry_order(step.each or {})
        if operation.trace is not None or compute is not None:
            snapshots[name]["replay_safe"] = operation.replay_safe
    no_reuse = steps_without_reuse(snapshots)
    no_reuse.update({step.name: "code_uncertain" for step in steps if step.problems})
    steps = [replace(step, no_reuse=no_reuse.get(step.name)) for step in steps]
    snapshot = {"apiVersion": spec.apiVersion, "steps": snapshots}
    digest(snapshot)  # Reject non-JSON/nonfinite semantic parameters during planning.
    return CompiledPlan(tuple(steps), snapshot, pipeline=spec.name, profile=profile)
