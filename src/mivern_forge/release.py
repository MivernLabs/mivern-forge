"""Build and verify on-disk release bundles from accepted pipeline results."""

from __future__ import annotations

import hashlib
import os
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from fnmatch import fnmatchcase
from importlib.metadata import version
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Annotated, Literal

from pydantic import Field, JsonValue, field_validator

from mivern_forge.adapters.hub import _valid_pattern
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.saved_artifacts import SavedVolumeMissing
from mivern_forge.compute.targets import Targets
from mivern_forge.evaluation import Score
from mivern_forge.pipeline.artifacts import (
    SHA256,
    ArtifactManifest,
    Payload,
    Record,
    canonical_bytes,
    digest,
    relative_path,
)
from mivern_forge.pipeline.evaluation import EVALUATION_PORT, read_evaluation, validate_evaluation
from mivern_forge.pipeline.state import StateStore, controller_lock, now
from mivern_forge.pipeline.storage import _sync_directory
from mivern_forge.pipeline.tasks import OperationIdentity
from mivern_forge.release_card import (
    CARD_GENERATOR_VERSION,
    LICENCE_RULES_VERSION,
    CardLicence,
    Finding,
    ReleaseSource,
    ReleaseType,
    card_metadata,
    licence_findings,
    make_finding,
    read_user_card,
    render_card,
)
from mivern_forge.release_inputs import (
    AcceptedOutput,
    release_lineage,
    selected_output,
    verify_output,
)
from mivern_forge.secret_rules import RULES_VERSION, scan_files, shown_paths
from mivern_forge.workspace import RunRecord, Workspace
from mivern_forge.workspace_paths import RELEASES as RELEASES

CARD_PATH = "README.md"
MAX_FOLDER_ENTRIES = 10_000
_DATASET_KINDS = frozenset({"dataset", "directory", "file"})
_Sha256 = Annotated[str, Field(pattern=SHA256)]


class ReleaseSelection(Record):
    mode: Literal["all", "include", "card"]
    patterns: tuple[str, ...]


class ReleaseOrigin(Record):
    run_id: str
    step: str
    output: str
    artifact_id: _Sha256
    contract: str
    result_key: _Sha256
    code_sha256: _Sha256
    environment_sha256: _Sha256
    git_commit: str | None
    git_dirty: bool | None


class ReleaseCarried(Record):
    """A result that the user carried into the released run from the run that made it.

    ``source`` has the code and packages that made a released file. The planned digests are those
    that the step has in the released run.
    """

    step: str
    run_id: str
    made_by_step: str
    planned_code_sha256: _Sha256
    planned_environment_sha256: _Sha256
    reason: str


class ReleaseFile(Record):
    path: str
    size_bytes: int = Field(ge=0)
    sha256: _Sha256
    git_blob_id: str = Field(pattern=r"^[0-9a-f]{40}$")

    _path = field_validator("path")(relative_path)


class LeftOut(Record):
    path: str
    reason: str

    _path = field_validator("path")(relative_path)


class ReleaseCard(Record):
    input_sha256: _Sha256
    generator_version: int
    forge_version: str


class ReleaseEvaluation(Record):
    artifact_id: _Sha256
    benchmark_sha256: _Sha256
    settings: dict[str, JsonValue]
    scores: tuple[Score, ...]


class ReleaseBody(Record):
    api_version: Literal["mivern.release/v1"]
    type: ReleaseType
    selection: ReleaseSelection
    source: ReleaseOrigin
    payload: tuple[ReleaseFile, ...]
    left_out: tuple[LeftOut, ...]
    card: ReleaseCard
    licence: CardLicence
    sources: tuple[ReleaseSource, ...]
    evaluation: ReleaseEvaluation | None
    findings: tuple[Finding, ...]
    licence_rules_version: str
    secret_rules_version: str
    # The released step and the evaluation step, if they were carried. Without one the field is
    # left out, so that it does not change the ID of a release.
    carried: tuple[ReleaseCarried, ...] = Field(default=(), exclude_if=lambda value: not value)


class ReleaseBundle(Record):
    """A checked release record. Its full digest is its ID."""

    body: ReleaseBody
    sha256: _Sha256
    readme_sha256: _Sha256
    created_at: str

    @property
    def id(self) -> str:
        return self.sha256


def _selection(include: Sequence[str], *, card_only: bool) -> ReleaseSelection:
    if isinstance(include, str) or any(not _valid_pattern(pattern) for pattern in include):
        raise ValueError("Include patterns must be nonempty repository-relative globs")
    if card_only and include:
        raise ValueError("Choose either --include or --card-only")
    if card_only:
        return ReleaseSelection(mode="card", patterns=())
    patterns = tuple(sorted(set(include)))
    return ReleaseSelection(mode="include" if patterns else "all", patterns=patterns)


def _selected_files(
    manifest: ArtifactManifest, selection: ReleaseSelection
) -> tuple[list[Payload], tuple[LeftOut, ...]]:
    files = []
    left_out = []
    unmatched = set(selection.patterns)
    globs = {
        pattern: pattern + "*" if pattern.endswith("/") else pattern
        for pattern in selection.patterns
    }
    for file in sorted(manifest.payloads, key=lambda item: item.path):
        if file.path == CARD_PATH:
            reason = "Replaced by the release card"
        elif PurePosixPath(file.path).name in {".gitattributes", ".gitignore"}:
            reason = (
                "Managed by the Hub"
                if file.path.endswith(".gitattributes")
                else "Can exclude files on upload"
            )
        elif selection.mode == "card":
            reason = "Card-only selection"
        else:
            matches = {pattern for pattern, glob in globs.items() if fnmatchcase(file.path, glob)}
            unmatched.difference_update(matches)
            if selection.mode == "all" or matches:
                files.append(file)
                continue
            reason = "Did not match an include pattern"
        left_out.append(LeftOut(path=file.path, reason=reason))
    if unmatched:
        raise ValueError(f"No release payload matched include pattern {min(unmatched)!r}")
    if not files and selection.mode != "card":
        raise ValueError("No release payload remains. Use --card-only to release just the card")
    return files, tuple(left_out)


def check_folder_entries(paths: Iterable[str]) -> None:
    """Check the Hub entry limit and reject a file and folder with the same path."""
    entries: dict[PurePosixPath, set[str]] = defaultdict(set)
    files = {PurePosixPath(relative_path(path)) for path in paths}
    for path in sorted(files):
        for node in (path, *path.parents[:-1]):
            if node != path and node in files:
                raise ValueError(f"Release path {node.as_posix()!r} is both a file and a folder")
            folder = entries[node.parent]
            folder.add(node.name)
            if len(folder) > MAX_FOLDER_ENTRIES:
                raise ValueError(
                    f"Folder {node.parent.as_posix()!r} exceeds the Hub limit of "
                    f"{MAX_FOLDER_ENTRIES:,} entries"
                )


def _release_file(root: Path, file: Payload) -> ReleaseFile:
    checksum = hashlib.sha1(f"blob {file.size_bytes}\0".encode(), usedforsecurity=False)
    with (root / file.path).open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            checksum.update(chunk)
    return ReleaseFile(
        path=file.path,
        size_bytes=file.size_bytes,
        sha256=file.sha256,
        git_blob_id=checksum.hexdigest(),
    )


def _evaluation(
    state: StateStore,
    run: RunRecord,
    step: str,
    released: AcceptedOutput,
    *,
    profile: ModalProfile | None,
    targets: Targets,
) -> ReleaseEvaluation:
    output = selected_output(run, step, kinds=frozenset({EVALUATION_PORT.kind}), label="evaluation")
    try:
        root, manifest = verify_output(state, output, profile=profile, targets=targets)
    except SavedVolumeMissing as error:
        raise ValueError(
            f"{error}. Release without --evaluation, or run the evaluation again"
        ) from error
    models = [item for item in manifest.lineage if item.kind == "model"]
    if models != [released.ref.identity()]:
        raise ValueError(
            f"Evaluation step {step!r} must have exactly one model input, the released artifact"
        )
    validate_evaluation(root, manifest)
    stored = read_evaluation(root)
    return ReleaseEvaluation(
        artifact_id=output.ref.artifact_id,
        benchmark_sha256=stored.benchmark_sha256,
        settings=dict(stored.evaluation.settings),
        scores=tuple(stored.evaluation.scores),
    )


def _carried(run: RunRecord, steps: Sequence[str]) -> tuple[ReleaseCarried, ...]:
    found = []
    for step in steps:
        carried = run.carried(step)
        if carried is None:
            continue
        entry = run.plan_entry(step) or {}
        planned = OperationIdentity.model_validate(entry.get("operation"))
        found.append(
            ReleaseCarried(
                step=step,
                run_id=carried.run_id,
                made_by_step=carried.step,
                planned_code_sha256=planned.code_sha256,
                planned_environment_sha256=planned.environment_sha256,
                reason=carried.reason,
            )
        )
    return tuple(found)


def scan_release(root: Path, payload: tuple[ReleaseFile, ...], card: bytes) -> tuple[Finding, ...]:
    files: dict[str, Path | bytes] = {file.path: root / file.path for file in payload}
    files[CARD_PATH] = card
    digests = {file.path: file.sha256 for file in payload}
    digests[CARD_PATH] = hashlib.sha256(card).hexdigest()
    real_paths = {shown: real for real, shown in shown_paths(files).items()}
    scan = scan_files(files)
    findings = []
    for match in scan.matches:
        path = real_paths[match.path]
        checksum = digests[path]
        findings.append(
            make_finding(
                match.rule,
                rules_version=str(RULES_VERSION),
                message=f"{match.path}, {match.position}, {match.label}",
                position=match.position,
                paths={match.path: checksum},
                identity_paths={path: checksum},
            )
        )
    for group in scan.not_scanned:
        findings.append(
            make_finding(
                "not-scanned",
                rules_version=str(RULES_VERSION),
                message=f"Could not scan {group.kind}: {', '.join(group.paths)}",
                paths={shown: digests[real_paths[shown]] for shown in group.paths},
                identity_paths={
                    real_paths[shown]: digests[real_paths[shown]] for shown in group.paths
                },
                evidence=group.kind,
            )
        )
    return tuple(findings)


def show_release_value(value: JsonValue) -> JsonValue:
    """Redact recognized secrets in strings and keys before displaying a release."""
    if isinstance(value, str):
        return shown_paths((value,))[value]
    if isinstance(value, list):
        return [show_release_value(item) for item in value]
    if isinstance(value, dict):
        shown = shown_paths(value)
        return {shown[key]: show_release_value(item) for key, item in value.items()}
    return value


def build_release(
    workspace: Workspace,
    state: StateStore,
    run_id: str,
    *,
    model: str | None,
    dataset: str | None,
    evaluation: str | None,
    card: Path,
    include: Sequence[str],
    card_only: bool,
    profile: ModalProfile | None,
) -> ReleaseBundle:
    if (model is None) == (dataset is None):
        raise ValueError("Choose exactly one of model or dataset")
    release_type: ReleaseType = "model" if model is not None else "dataset"
    step = model if model is not None else dataset
    assert step is not None
    if dataset is not None and evaluation is not None:
        raise ValueError("An evaluation requires a model release")
    selection = _selection(include, card_only=card_only)
    user_card = read_user_card(card)
    with controller_lock(state.workspace):
        run = workspace.run(run_id)
        # An "invalid" run succeeded, and the files of one of its results are gone since then.
        if run.status not in {"succeeded", "invalid"}:
            raise ValueError(f"Run {run_id!r} must have succeeded before creating a release")
        kinds = frozenset({"model"}) if model is not None else _DATASET_KINDS
        output = selected_output(run, step, kinds=kinds, label=release_type)
        targets = Targets()
        root, manifest = verify_output(state, output, profile=profile, targets=targets)
        selected, left_out = _selected_files(manifest, selection)
        check_folder_entries([CARD_PATH, *(file.path for file in selected)])
        scores = (
            None
            if evaluation is None
            else _evaluation(state, run, evaluation, output, profile=profile, targets=targets)
        )
        sources, git = release_lineage(workspace, state, run, output, manifest)
        front, bases = card_metadata(user_card, sources, release_type=release_type)
        origin = ReleaseOrigin(
            run_id=run_id,
            step=step,
            output=output.name,
            artifact_id=output.ref.artifact_id,
            contract=manifest.contract,
            result_key=manifest.producer.task_key,
            code_sha256=manifest.producer.code_sha256,
            environment_sha256=manifest.producer.environment_sha256,
            git_commit=None if git is None else git.commit,
            git_dirty=None if git is None else git.dirty,
        )
        carried = _carried(run, (step,) if evaluation is None else (step, evaluation))
        made_with = (manifest.producer.code_sha256, manifest.producer.environment_sha256)
        planned = {
            item.step: (item.planned_code_sha256, item.planned_environment_sha256)
            for item in carried
        }
        earlier_version = planned.get(step, made_with) != made_with
        payload = tuple(_release_file(root, file) for file in selected)
        forge_version = version("mivern-forge")

        def render(release_id: str | None) -> bytes:
            return render_card(
                user_card,
                front,
                release_type=release_type,
                release_id=release_id,
                forge_version=forge_version,
                sources=sources,
                bases=bases,
                benchmark=None if scores is None else scores.benchmark_sha256,
                scores=() if scores is None else scores.scores,
                earlier_version=earlier_version,
            )

        findings = licence_findings(user_card.licence, sources, bases) + scan_release(
            root, payload, render(None)
        )
        body = ReleaseBody(
            api_version="mivern.release/v1",
            type=release_type,
            selection=selection,
            source=origin,
            payload=payload,
            left_out=left_out,
            card=ReleaseCard(
                input_sha256=user_card.sha256,
                generator_version=CARD_GENERATOR_VERSION,
                forge_version=forge_version,
            ),
            licence=user_card.licence,
            sources=sources,
            evaluation=scores,
            findings=findings,
            licence_rules_version=LICENCE_RULES_VERSION,
            secret_rules_version=str(RULES_VERSION),
            carried=carried,
        )
        release_id = digest(body.model_dump(mode="json"))
        return _save_bundle(state.workspace, body, release_id, render(release_id))


def _write(path: Path, data: bytes) -> None:
    with path.open("xb") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())


def _save_bundle(root: Path, body: ReleaseBody, release_id: str, readme: bytes) -> ReleaseBundle:
    catalog = root / RELEASES
    catalog.mkdir(exist_ok=True)
    directory = catalog / release_id
    readme_sha256 = hashlib.sha256(readme).hexdigest()
    if directory.exists() or directory.is_symlink():
        saved, _ = _read_bundle_directory(directory)
        if saved.readme_sha256 != readme_sha256:
            raise ValueError(
                f"Saved card for release {release_id} differs from this render. Restore the original card or move the bundle aside and run forge release again"
            )
        return saved
    bundle = ReleaseBundle(
        body=body, sha256=release_id, readme_sha256=readme_sha256, created_at=now()
    )
    with TemporaryDirectory(prefix=".release-", dir=catalog) as temporary:
        staged = Path(temporary) / release_id
        staged.mkdir()
        _write(staged / CARD_PATH, readme)
        _write(staged / "release.json", canonical_bytes(bundle.model_dump(mode="json")))
        _sync_directory(staged)
        staged.rename(directory)
        _sync_directory(catalog)
        _sync_directory(root)
    return bundle


def _release_directories(root: Path) -> list[Path]:
    catalog = root / RELEASES
    if not catalog.exists():
        return []
    return sorted(path for path in catalog.iterdir() if re.fullmatch(r"[0-9a-f]{64}", path.name))


def read_bundle(root: Path, release_id: str) -> tuple[ReleaseBundle, bytes]:
    """Check the saved record and card. Return the exact card bytes for a consumer."""
    if not re.fullmatch(r"[0-9a-f]{1,64}", release_id):
        raise ValueError("Release ID must be a lowercase hexadecimal digest or prefix")
    matches = [path for path in _release_directories(root) if path.name.startswith(release_id)]
    if not matches:
        raise ValueError(f"Unknown release {release_id!r}")
    if len(matches) != 1:
        raise ValueError(f"Release prefix {release_id!r} is ambiguous. Use the full ID")
    return _read_bundle_directory(matches[0])


def _read_bundle_directory(directory: Path) -> tuple[ReleaseBundle, bytes]:
    try:
        if directory.is_symlink():
            raise ValueError("Release directory must not be a symlink")
        record = (directory / "release.json").read_bytes()
        bundle = ReleaseBundle.model_validate_json(record)
        checksum = digest(bundle.body.model_dump(mode="json"))
        if not checksum == bundle.id == directory.name:
            raise ValueError("Release body digest mismatch")
        readme = (directory / CARD_PATH).read_bytes()
        if hashlib.sha256(readme).hexdigest() != bundle.readme_sha256:
            raise ValueError("Release README.md digest mismatch")
    except (OSError, ValueError) as error:
        details = str(error).splitlines()[0]
        raise ValueError(
            f"Unverified release {directory.name}. {details}. "
            "Restore the saved bundle from backup, or move it aside and run forge release again"
        ) from error
    return bundle, readme


def verify_bundle_payload(workspace: Workspace, state: StateStore, bundle: ReleaseBundle) -> Path:
    """Verify the saved result and payload immediately before using the release files."""
    source = bundle.body.source
    run = workspace.run(source.run_id)
    kinds = frozenset({"model"}) if bundle.body.type == "model" else _DATASET_KINDS
    output = selected_output(run, source.step, kinds=kinds, label=bundle.body.type)
    if (
        output.name != source.output
        or output.ref.artifact_id != source.artifact_id
        or output.ref.contract != source.contract
        or output.result.task_key != source.result_key
    ):
        raise ValueError(f"Release {bundle.id} no longer matches its accepted result")
    root, manifest = verify_output(state, output)
    selected, left_out = _selected_files(manifest, bundle.body.selection)
    if (
        tuple((item.path, item.sha256, item.size_bytes) for item in selected)
        != tuple((item.path, item.sha256, item.size_bytes) for item in bundle.body.payload)
        or left_out != bundle.body.left_out
    ):
        raise ValueError(f"Release {bundle.id} no longer matches its artifact manifest")
    return root


def list_bundles(
    root: Path,
    *,
    on_damage: Callable[[ValueError], None] | None = None,
) -> tuple[ReleaseBundle, ...]:
    bundles: list[ReleaseBundle] = []
    for path in _release_directories(root):
        try:
            bundle, _ = _read_bundle_directory(path)
        except ValueError as error:
            if on_damage is None:
                raise
            on_damage(error)
        else:
            bundles.append(bundle)
    return tuple(sorted(bundles, key=lambda bundle: (bundle.created_at, bundle.id), reverse=True))
