"""Publish a release to one Hub repository, and settle a publish that was interrupted."""

from __future__ import annotations

import hashlib
import secrets
import sqlite3
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Literal

from mivern_forge.adapters.hub_publish import (
    CardRefused,
    HubFile,
    HubRepository,
    RepositoryState,
    Visibility,
    check_paths,
)
from mivern_forge.pipeline.artifacts import Record, digest
from mivern_forge.pipeline.state import (
    PublishStatus,
    StateStore,
    controller_lock,
    now,
    publish_overrides,
    publish_rows,
)
from mivern_forge.release import (
    CARD_PATH,
    ReleaseBundle,
    ReleaseFile,
    check_folder_entries,
    read_bundle,
    verify_bundle_payload,
)
from mivern_forge.release_card import LICENCE_RULES_VERSION, Finding, ReleaseType
from mivern_forge.secret_rules import RULES_VERSION, shown_paths
from mivern_forge.workspace import Workspace

# The Hub recommends at most 100 files for one commit.
MAX_CHANGED_FILES = 100
# The Hub can finish a commit after its reply was lost. This is twice its limit for a request.
PROMOTION_SECONDS = 120.0
POLL_SECONDS = 5.0
_MARKER = "Forge-Publish"
# The Hub writes this file itself, also while it accepts an upload.
_HUB_FILE = ".gitattributes"
_CODE_LENGTH = 12
_SHOWN_PATHS = 10


class PublishOverride(Record):
    """A finding that the user accepted for one repository and visibility."""

    finding_id: str
    rule: str
    message: str
    reason: str


class PublishPreview(Record):
    """What one publish would change. Its code stands for exactly these facts."""

    release_id: str
    readme_sha256: str
    selection: Literal["all", "include", "card"]
    repo_type: ReleaseType
    endpoint: str
    repo_id: str
    url: str
    new: bool
    visibility: Visibility
    base_revision: str | None
    added: tuple[str, ...]
    replaced: tuple[str, ...]
    deleted: tuple[str, ...]
    unchanged: int
    upload_bytes: int
    # The findings without an override. They block the publish.
    findings: tuple[Finding, ...]
    overrides: tuple[PublishOverride, ...]
    notices: tuple[str, ...] = ()

    @property
    def code(self) -> str:
        facts = {
            "release": self.release_id,
            "readme": self.readme_sha256,
            "endpoint": self.endpoint,
            "type": self.repo_type,
            "repository": self.repo_id,
            "new": self.new,
            "visibility": self.visibility,
            "main": self.base_revision,
            "added": self.added,
            "replaced": self.replaced,
            "deleted": self.deleted,
            "overrides": [(item.finding_id, item.reason) for item in self.overrides],
        }
        return digest(facts)[:_CODE_LENGTH]

    @property
    def changes(self) -> int:
        return len(self.added) + len(self.replaced) + len(self.deleted)


class PublishReceipt(Record):
    """Proof that Forge saw the files of a release at one revision of main."""

    api_version: Literal["mivern.publish/v1"] = "mivern.publish/v1"
    publish_id: str
    release_id: str
    endpoint: str
    repo_type: ReleaseType
    repo_id: str
    # What the Hub said after the promotion.
    visibility: Visibility
    previous_revision: str
    staging_revision: str
    revision: str
    files: tuple[ReleaseFile, ...]
    deleted: tuple[str, ...]
    overrides: tuple[PublishOverride, ...]
    started_at: str
    finished_at: str


class PublishRecord(Record):
    """A saved publish, finished or not."""

    publish_id: str
    release_id: str
    endpoint: str
    repo_type: ReleaseType
    repo_id: str
    visibility: Visibility
    status: PublishStatus
    code: str
    staging_branch: str
    revision: str | None
    receipt: PublishReceipt | None
    error: str | None
    created_at: str
    updated_at: str


class _Plan(Record):
    """What a publish needs after an interruption, also without the release folder."""

    preview: PublishPreview
    # It is only in this workspace and in the promotion commit, so it identifies that commit.
    marker: str
    # The commit of main that the publish starts from. A new repository has it once it exists.
    base_revision: str | None
    files: tuple[ReleaseFile, ...]


class _Stopped(ValueError):
    """A publish ended for good, because the repository is not as the user confirmed it."""

    def __init__(self, reason: str) -> None:
        super().__init__(f"{reason}. Forge stopped this publish. Preview it again")
        self.reason = reason


class _Unproven(ValueError):
    """The history of main shows neither the promotion nor its parent.

    The Hub accepts the promotion only while main is at that parent.
    """


@dataclass
class _Publish:
    state: StateStore
    hub: HubRepository
    publish_id: str
    release_id: str
    plan: _Plan
    status: PublishStatus
    staged_revision: str | None
    receipt: PublishReceipt | None
    created_at: str
    updated_at: str

    @property
    def branch(self) -> str:
        return _branch(self.publish_id)

    @property
    def preview(self) -> PublishPreview:
        return self.plan.preview

    @property
    def base(self) -> str:
        assert self.plan.base_revision is not None
        return self.plan.base_revision

    @property
    def open(self) -> bool:
        return self.status not in {"published", "stopped"}

    def confirmed_by(self, bundle: ReleaseBundle, code: str) -> bool:
        # The release ID does not cover the finished card.
        saved = (self.release_id, self.preview.readme_sha256, self.preview.code)
        return saved == (bundle.id, bundle.readme_sha256, code)

    def save(self, status: PublishStatus, *, staged_revision: str | None = None) -> None:
        self.state.save_publish(self.publish_id, status, staged_revision=staged_revision)
        self.status, self.updated_at = status, now()
        self.staged_revision = staged_revision or self.staged_revision

    def save_base(self, revision: str) -> None:
        self.plan = self.plan.model_copy(update={"base_revision": revision})
        self.state.save_publish(self.publish_id, self.status, plan_json=self.plan.model_dump_json())

    def stop(self, reason: str) -> _Stopped:
        """End the publish, and return the error to raise."""
        self.state.save_publish(self.publish_id, "stopped", error=reason)
        self.status = "stopped"
        return _Stopped(reason)


def _branch(publish_id: str) -> str:
    return f"forge-{publish_id}"


def file_count(number: int) -> str:
    return f"{number} file" if number == 1 else f"{number} files"


def _shown(text: str) -> str:
    return shown_paths((text,))[text]


def _listed(paths: Sequence[str]) -> str:
    names = shown_paths(paths)
    text = ", ".join(names[path] for path in paths[:_SHOWN_PATHS])
    more = len(paths) - _SHOWN_PATHS
    return f"{text} and {more} more" if more > 0 else text


def _publishes(workspace: Workspace, state: StateStore, hub: HubRepository) -> list[_Publish]:
    """Read the publishes of this workspace to one repository, oldest first."""
    place = (hub.endpoint, hub.repo_type, hub.repo_id)
    return [
        _Publish(
            state=state,
            hub=hub,
            publish_id=row["publish_id"],
            release_id=row["release_sha256"],
            plan=_Plan.model_validate_json(row["plan_json"]),
            status=row["status"],
            staged_revision=row["staged_revision"],
            receipt=_receipt(row),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )
        for row in workspace._read(publish_rows)
        if (row["endpoint"], row["repo_type"], row["repo_id"]) == place
    ]


def _receipt(row: sqlite3.Row) -> PublishReceipt | None:
    text = row["receipt_json"]
    return None if text is None else PublishReceipt.model_validate_json(text)


def list_publishes(
    workspace: Workspace, release_id: str | None = None
) -> tuple[PublishRecord, ...]:
    """Read the saved publishes, oldest first."""
    records = []
    for row in workspace._read(publish_rows):
        if release_id not in {None, row["release_sha256"]}:
            continue
        preview = _Plan.model_validate_json(row["plan_json"]).preview
        receipt = _receipt(row)
        records.append(
            PublishRecord(
                publish_id=row["publish_id"],
                release_id=row["release_sha256"],
                endpoint=row["endpoint"],
                repo_type=row["repo_type"],
                repo_id=row["repo_id"],
                visibility=preview.visibility if receipt is None else receipt.visibility,
                status=row["status"],
                code=preview.code,
                staging_branch=_branch(row["publish_id"]),
                revision=row["revision"],
                receipt=receipt,
                error=row["error"],
                created_at=row["created_at"],
                updated_at=row["updated_at"],
            )
        )
    return tuple(records)


# What the repository has, and what it would have


def _read_repository(hub: HubRepository, *, public: bool) -> RepositoryState | None:
    seen = hub.read()
    if seen is None:
        return None
    if seen.repo_id != hub.repo_id:
        raise ValueError(
            f"The repository {hub.repo_id} has the name {seen.repo_id} on the Hub. Publish with "
            f"--to {seen.repo_id}"
        )
    if seen.visibility == "public" and not public:
        raise ValueError(
            f"The repository {hub.repo_id} is public, so everybody could read this release. "
            "Add --public to allow that"
        )
    return seen


def _release_files(bundle: ReleaseBundle, card: bytes) -> tuple[ReleaseFile, ...]:
    blob = hashlib.sha1(f"blob {len(card)}\0".encode() + card, usedforsecurity=False)
    readme = ReleaseFile(
        path=CARD_PATH,
        size_bytes=len(card),
        sha256=bundle.readme_sha256,
        git_blob_id=blob.hexdigest(),
    )
    return (readme, *bundle.body.payload)


def _hub_file(file: ReleaseFile) -> HubFile:
    return HubFile(file.size_bytes, file.sha256, file.git_blob_id)


def _is_hub_file(path: str) -> bool:
    return PurePosixPath(path).name == _HUB_FILE


def _refuse_changed_folders(old: Collection[str], new: Collection[str]) -> None:
    folders = {parent.as_posix() for path in old for parent in PurePosixPath(path).parents}
    for path in new:
        parent = next(
            (item.as_posix() for item in PurePosixPath(path).parents if item.as_posix() in old),
            None,
        )
        if parent is not None:
            raise ValueError(
                f"The repository has a file {_shown(parent)!r}, and the release has a folder with "
                "that name. Delete the file on the Hub first"
            )
        if path in folders:
            raise ValueError(
                f"The repository has a folder {_shown(path)!r}, and the release has a file with "
                "that name. Delete the folder on the Hub first"
            )


def _final_files(
    old: Mapping[str, HubFile], deleted: Sequence[str], files: Sequence[ReleaseFile]
) -> dict[str, HubFile]:
    """Work out all files of main after the promotion."""
    gone = set(deleted)
    kept = {path: file for path, file in old.items() if path not in gone}
    return kept | {file.path: _hub_file(file) for file in files}


def _differences(found: Mapping[str, HubFile], expected: Mapping[str, HubFile]) -> list[str]:
    missing = [path for path in sorted(expected) if path not in found]
    extra = [path for path in sorted(found) if path not in expected]
    changed = [
        path for path in sorted(expected) if path in found and not expected[path].holds(found[path])
    ]
    parts = (("Missing", missing), ("Not expected", extra), ("Other content", changed))
    problems = []
    for label, paths in parts:
        # The Hub changes this file itself when it accepts large files.
        paths = [path for path in paths if not _is_hub_file(path)]
        if paths:
            problems.append(f"{label}: {_listed(paths)}")
    return problems


def _check_rules(bundle: ReleaseBundle) -> None:
    versions = (bundle.body.secret_rules_version, bundle.body.licence_rules_version)
    if versions != (str(RULES_VERSION), LICENCE_RULES_VERSION):
        raise ValueError(
            "Another version of Forge checked this release with other rules. Run forge release "
            "again and publish the new release"
        )


def _preview(
    workspace: Workspace,
    bundle: ReleaseBundle,
    card: bytes,
    hub: HubRepository,
    *,
    public: bool,
    unfinished: _Publish | None,
) -> PublishPreview:
    _check_rules(bundle)
    seen = _read_repository(hub, public=public)
    if seen is not None:
        hub.check_write()
    old = {} if seen is None else hub.files(seen.head)
    # An interrupted publish that created the repository goes on with the code that it had.
    new = seen is None or (
        unfinished is not None
        and unfinished.preview.new
        and unfinished.plan.base_revision == seen.head
        and seen.visibility == "private"
    )
    visibility: Visibility = "private" if seen is None else seen.visibility
    files = {file.path: file for file in _release_files(bundle, card)}
    added = tuple(sorted(path for path in files if path not in old))
    replaced = tuple(
        sorted(
            path
            for path, file in files.items()
            if path in old and not _hub_file(file).holds(old[path])
        )
    )
    selection = bundle.body.selection.mode
    deleted = tuple(
        sorted(path for path in old if path not in files and not _is_hub_file(path))
        if selection == "all"
        else ()
    )
    final = _final_files(old, deleted, tuple(files.values()))
    _refuse_changed_folders(old, files)
    try:
        check_folder_entries(final)
    except ValueError as error:
        raise ValueError(_shown(str(error))) from None
    changed = (*added, *replaced, *deleted)
    check_paths(changed)
    if len(changed) > MAX_CHANGED_FILES:
        raise ValueError(
            f"This publish would change {len(changed)} files, and Forge changes at most "
            f"{MAX_CHANGED_FILES} in one publish, because the Hub recommends no more for one "
            "commit. Release fewer files with --include"
        )
    reasons = workspace._read(
        lambda db: publish_overrides(
            db,
            endpoint=hub.endpoint,
            repo_type=hub.repo_type,
            repo_id=hub.repo_id,
            visibility=visibility,
        )
    )
    preview = PublishPreview(
        release_id=bundle.id,
        readme_sha256=bundle.readme_sha256,
        selection=selection,
        repo_type=hub.repo_type,
        endpoint=hub.endpoint,
        repo_id=hub.repo_id,
        url=hub.url,
        new=new,
        visibility=visibility,
        base_revision=None if new or seen is None else seen.head,
        added=added,
        replaced=replaced,
        deleted=deleted,
        unchanged=len(files) - len(added) - len(replaced),
        upload_bytes=sum(files[path].size_bytes for path in (*added, *replaced)),
        findings=tuple(item for item in bundle.body.findings if item.id not in reasons),
        overrides=tuple(
            PublishOverride(
                finding_id=item.id, rule=item.rule, message=item.message, reason=reasons[item.id]
            )
            for item in bundle.body.findings
            if item.id in reasons
        ),
    )
    if (
        seen is not None
        and new
        and unfinished is not None
        and not unfinished.confirmed_by(bundle, preview.code)
    ):
        # Another publish finds the repository that the interrupted one created.
        return preview.model_copy(update={"new": False, "base_revision": seen.head})
    return preview


def preview_release(
    workspace: Workspace, state: StateStore, release_id: str, *, to: str, public: bool
) -> PublishPreview:
    """Show what a publish would change. This only reads from the Hub.

    It settles an interrupted promotion first, because main can already have that release.
    """
    bundle, card = read_bundle(state.workspace, release_id)
    hub = HubRepository(bundle.body.type, to)
    publishes = _publishes(workspace, state, hub)
    unfinished = next((item for item in publishes if item.open), None)
    notices, lost, unproven = [], None, None
    if unfinished is not None and unfinished.status == "promoting":
        with controller_lock(state.workspace):
            # Another process can have ended the publish before this one got the lock.
            publishes = _publishes(workspace, state, hub)
            unfinished = next((item for item in publishes if item.open), None)
            if unfinished is not None and unfinished.status == "promoting":
                try:
                    notices.extend(_settle_for_preview(unfinished))
                except _Unproven as error:
                    unfinished, lost, unproven = None, unfinished, error
        if unfinished is not None and not unfinished.open:
            unfinished = None
    preview = _preview(workspace, bundle, card, hub, public=public, unfinished=unfinished)
    if unproven is not None and preview.changes:
        notices.append(f"{unproven}. Confirming ends that publish")
    elif unproven is not None and lost is not None:
        # main has the files of this release, so there is nothing to confirm.
        with controller_lock(state.workspace):
            for item in _publishes(workspace, state, hub):
                if item.publish_id == lost.publish_id and item.open:
                    item.stop(str(unproven))
        notices.append(f"{unproven}. That publish is ended now")
    if unfinished is not None:
        name = f"publish {unfinished.publish_id[:12]} of release {unfinished.release_id[:12]}"
        if unfinished.confirmed_by(bundle, preview.code):
            notices.append(f"Confirming goes on with the unfinished {name}")
        elif unfinished.status == "promoting":
            raise _finish_first(unfinished)
        else:
            notices.append(f"Confirming replaces the unfinished {name}")
    ended = {item.branch for item in publishes if not item.open}
    created = unfinished is not None and unfinished.plan.base_revision is not None
    if ended and (created or not preview.new):
        for branch in sorted(ended & hub.branches().keys()):
            notices.append(f"Confirming also deletes {branch}, a staging branch that was left over")
    return preview.model_copy(update={"notices": tuple(notices)})


def _settle_for_preview(publish: _Publish) -> list[str]:
    """Settle a promotion, and say what came out of it."""
    name = f"Publish {publish.publish_id[:12]}"
    try:
        receipt = _settle(publish)
    except _Stopped as error:
        return [f"{name} ended. {error.reason}"]
    if receipt is None:
        return []
    return [
        f"{name} was interrupted, and its release {publish.release_id[:12]} is on main at "
        f"{receipt.revision}. Its receipt is saved now"
    ]


def _finish_first(publish: _Publish) -> ValueError:
    release, preview = publish.release_id[:12], publish.preview
    public = " --public" if preview.visibility == "public" else ""
    return ValueError(
        f"Publish {publish.publish_id[:12]} of release {release} stopped during its last step, "
        "and main does not show it yet. Finish it first with: forge publish "
        f"{release} --to {preview.repo_id}{public} --confirm {preview.code}"
    )


def override_finding(
    workspace: Workspace,
    state: StateStore,
    release_id: str,
    finding_id: str,
    *,
    to: str,
    reason: str,
    public: bool,
) -> tuple[PublishOverride, Visibility]:
    """Accept one finding for one repository with the visibility that it has now."""
    bundle, _ = read_bundle(state.workspace, release_id)
    _check_rules(bundle)
    reason = reason.strip()
    if not reason:
        raise ValueError("An override needs a reason with text")
    matches = [item for item in bundle.body.findings if item.id.startswith(finding_id)]
    if not finding_id or not matches:
        raise ValueError(f"Release {bundle.id[:12]} has no finding {finding_id!r}")
    if len(matches) != 1:
        raise ValueError(f"Finding {finding_id!r} is ambiguous. Use more of its ID")
    finding = matches[0]
    hub = HubRepository(bundle.body.type, to)
    seen = _read_repository(hub, public=public)
    visibility: Visibility = "private" if seen is None else seen.visibility
    with controller_lock(state.workspace):
        state.prepare_publishes()
        state.save_override(
            finding.id,
            reason,
            endpoint=hub.endpoint,
            repo_type=hub.repo_type,
            repo_id=hub.repo_id,
            visibility=visibility,
        )
    override = PublishOverride(
        finding_id=finding.id, rule=finding.rule, message=finding.message, reason=reason
    )
    return override, visibility


# The steps of a confirmed publish


def publish_release(
    workspace: Workspace,
    state: StateStore,
    release_id: str,
    *,
    to: str,
    public: bool,
    confirm: str,
    log: Callable[[str], None] = lambda message: None,
) -> PublishReceipt:
    """Send exactly what the preview with this code showed, or go on with that publish."""
    bundle, card = read_bundle(state.workspace, release_id)
    hub = HubRepository(bundle.body.type, to)
    with controller_lock(state.workspace):
        try:
            receipt = _publish(
                workspace, state, bundle, card, hub, public=public, confirm=confirm, log=log
            )
        except _Stopped:
            _delete_ended_branches(workspace, state, hub, log)
            raise
        except _Unproven as error:
            raise ValueError(
                f"{error}. Preview the release again to compare it with what is on main now"
            ) from error
        _delete_ended_branches(workspace, state, hub, log)
    return receipt


def _publish(
    workspace: Workspace,
    state: StateStore,
    bundle: ReleaseBundle,
    card: bytes,
    hub: HubRepository,
    *,
    public: bool,
    confirm: str,
    log: Callable[[str], None],
) -> PublishReceipt:
    publishes = _publishes(workspace, state, hub)
    for item in publishes:
        # The process can stop between the receipt and the end of the command. A repository that was
        # deleted has the same code again, and then this receipt proves nothing any more.
        if item.receipt is not None and item.confirmed_by(bundle, confirm):
            if _is_on_main(hub, item.receipt.revision):
                return item.receipt
    publish = next((item for item in publishes if item.open), None)
    unproven = None
    if publish is not None and publish.status == "promoting":
        mine = publish.confirmed_by(bundle, confirm)
        try:
            receipt = _wait_for_promotion(publish, log) if mine else _settle(publish)
        except _Unproven as error:
            if mine:
                raise
            unproven = error
        else:
            if receipt is not None and mine:
                return receipt
            if receipt is None and not mine:
                raise _finish_first(publish)
            if receipt is not None:
                publish = None
    if publish is None or not publish.confirmed_by(bundle, confirm):
        unfinished = None if unproven is not None else publish
        preview = _preview(workspace, bundle, card, hub, public=public, unfinished=unfinished)
        _check_confirmation(preview, confirm)
        state.prepare_publishes()
        if publish is not None:
            publish.stop(
                f"Replaced by a publish of release {bundle.id[:12]}"
                if unproven is None
                else str(unproven)
            )
            _delete_ended_branches(workspace, state, hub, log)
        publish = _start(state, hub, preview, _release_files(bundle, card))
    elif publish.preview.visibility == "public" and not public:
        raise ValueError(f"The repository {hub.repo_id} is public. Add --public to allow that")
    if publish.plan.base_revision is None:
        _create_repository(publish)
        log(f"Created the private repository {hub.repo_id}")
    if publish.status != "promoting":
        _check_rules(bundle)
        _stage(workspace, publish, bundle, card, log)
    return _promote(publish, log)


def _check_confirmation(preview: PublishPreview, confirm: str) -> None:
    if not preview.changes:
        raise ValueError(
            f"main of {preview.repo_id} already has exactly these files, at "
            f"{preview.base_revision}. There is nothing to publish"
        )
    if preview.findings:
        findings = ", ".join(f"{item.id[:12]} {item.rule}" for item in preview.findings)
        raise ValueError(
            f"These findings block the publish: {findings}. Correct them, or accept each one with "
            "--override FINDING --reason TEXT"
        )
    if preview.code != confirm:
        raise ValueError(
            f"The code {confirm} does not stand for what Forge would publish now. Preview it "
            "again without --confirm to see what changed"
        )


def _start(
    state: StateStore, hub: HubRepository, preview: PublishPreview, files: tuple[ReleaseFile, ...]
) -> _Publish:
    publish_id, time_now = secrets.token_hex(16), now()
    plan = _Plan(
        preview=preview,
        marker=secrets.token_hex(16),
        base_revision=preview.base_revision,
        files=files,
    )
    state.add_publish(
        publish_id,
        release_id=preview.release_id,
        endpoint=hub.endpoint,
        repo_type=hub.repo_type,
        repo_id=hub.repo_id,
        plan_json=plan.model_dump_json(),
    )
    return _Publish(
        state=state,
        hub=hub,
        publish_id=publish_id,
        release_id=preview.release_id,
        plan=plan,
        status="confirmed",
        staged_revision=None,
        receipt=None,
        created_at=time_now,
        updated_at=time_now,
    )


def _create_repository(publish: _Publish) -> None:
    hub = publish.hub
    try:
        hub.create()
    except ValueError as error:
        # Without the reply, nobody can tell whether this or somebody else created it.
        if hub.read() is not None:
            raise publish.stop(
                f"The repository {hub.repo_id} exists now, and it was new in the preview"
            ) from error
        raise
    seen = hub.read()
    if seen is None:
        raise ValueError(f"The Hub does not show the new repository {hub.repo_id} yet. Try again")
    if seen.visibility != "private":
        raise publish.stop(f"The Hub created {hub.repo_id} as a public repository")
    if any(not _is_hub_file(path) for path in hub.files(seen.head)):
        raise publish.stop(f"The new repository {hub.repo_id} already has files")
    publish.save_base(seen.head)


def _check_repository(publish: _Publish) -> None:
    """Stop unless the repository is still as the user confirmed it."""
    hub, preview = publish.hub, publish.preview
    seen = hub.read()
    if seen is None:
        raise ValueError(
            f"The Hub does not show the repository {hub.repo_id}. Check that it exists, and sign "
            "in on this machine with an account that has access"
        )
    if seen.repo_id != hub.repo_id:
        raise publish.stop(f"The repository {hub.repo_id} has the name {seen.repo_id} now")
    if seen.visibility != preview.visibility:
        raise publish.stop(
            f"The repository {hub.repo_id} is {seen.visibility} now, and it was "
            f"{preview.visibility} in the preview"
        )
    # After a promotion started, a moved main can hold its commit. Only the history can tell.
    if seen.head != publish.base and publish.status != "promoting":
        raise publish.stop(_moved(publish, seen.head))


def _moved(publish: _Publish, head: str) -> str:
    return (
        f"main of {publish.hub.repo_id} has other commits now. It was at {publish.base} in the "
        f"preview, and it is at {head}"
    )


def _expected_files(publish: _Publish) -> dict[str, HubFile]:
    # A new repository has nothing that the publish may keep.
    old = {} if publish.preview.new else publish.hub.files(publish.base)
    return _final_files(old, publish.preview.deleted, publish.plan.files)


def _stage(
    workspace: Workspace,
    publish: _Publish,
    bundle: ReleaseBundle,
    card: bytes,
    log: Callable[[str], None],
) -> None:
    """Put the whole result on a branch and compare it, before main changes."""
    hub, preview = publish.hub, publish.preview
    _check_repository(publish)
    head = hub.branches().get(publish.branch)
    if head is None:
        hub.create_branch(publish.branch, publish.base)
        head = publish.base
    if head == publish.base:
        changed = (*preview.added, *preview.replaced)
        try:
            root = verify_bundle_payload(workspace, publish.state, bundle)
        except ValueError as error:
            raise ValueError(_shown(str(error))) from None
        # Reading a large release takes time, and the repository can change meanwhile.
        _check_repository(publish)
        contents: dict[str, Path | bytes] = {
            path: card if path == CARD_PATH else root / path for path in changed
        }
        log(f"Uploading {file_count(len(changed))}, {preview.upload_bytes:,} bytes")
        failure = None
        try:
            hub.upload(
                contents,
                branch=publish.branch,
                parent=publish.base,
                delete=preview.deleted,
                title="Files of a release that Forge checks",
            )
        except CardRefused:
            raise
        except ValueError as error:
            failure = error
        head = hub.branches().get(publish.branch, publish.base)
        if failure is not None and head == publish.base:
            raise ValueError(f"{failure} Run the same command again to go on") from failure
    found = hub.files(head)
    if problems := _differences(found, _expected_files(publish)):
        advice = ""
        if any(PurePosixPath(path).name == ".gitignore" for path in hub.files(publish.base)):
            advice = (
                ". The .gitignore of the repository can keep files out. Delete it on the Hub first"
            )
        raise publish.stop(
            "The uploaded files are not those of the release, and main did not change. "
            f"{'. '.join(problems)}{advice}"
        )
    publish.save("staged", staged_revision=head)


def _promote(publish: _Publish, log: Callable[[str], None]) -> PublishReceipt:
    preview, staged = publish.preview, publish.staged_revision
    assert staged is not None
    _check_repository(publish)
    publish.save("promoting")
    log("Moving the checked files to main")
    failure = None
    try:
        publish.hub.copy_to_main(
            (*preview.added, *preview.replaced),
            source=staged,
            parent=publish.base,
            delete=preview.deleted,
            title=f"Forge release {publish.release_id[:12]}",
            description=f"{_MARKER}: {publish.plan.marker}",
        )
    except ValueError as error:
        failure = error
    receipt = _settle(publish) if failure is not None else _wait_for_promotion(publish, log)
    if receipt is not None:
        return receipt
    reason = "The Hub does not show the new commit on main yet." if failure is None else failure
    raise ValueError(f"{reason} Run the same command again to go on") from failure


def _wait_for_promotion(publish: _Publish, log: Callable[[str], None]) -> PublishReceipt | None:
    """Settle the promotion, and give a commit that the Hub still works on time to arrive."""
    age = (datetime.now(UTC) - datetime.fromisoformat(publish.updated_at)).total_seconds()
    end = time.monotonic() + min(PROMOTION_SECONDS - age, PROMOTION_SECONDS)
    waiting = False
    while (receipt := _settle(publish)) is None:
        left = end - time.monotonic()
        if left <= 0:
            return None
        if not waiting:
            log(f"The commit is not on main yet. Waiting for it for up to {left:.0f} seconds")
            waiting = True
        time.sleep(min(POLL_SECONDS, left))
    return receipt


def _settle(publish: _Publish) -> PublishReceipt | None:
    """Find the promotion in the history of main. Return nothing while it can still arrive."""
    hub, base = publish.hub, publish.base
    try:
        history = hub.commits("main")
    except ValueError:
        if hub.read() is not None:
            raise
        raise ValueError(
            f"The Hub does not show the repository {hub.repo_id}, and publish "
            f"{publish.publish_id[:12]} is unfinished there. Sign in on this machine with an "
            "account that has access. If you deleted the repository, create a private one with "
            "that name on the Hub, and preview the release again"
        ) from None
    marker = f"{_MARKER}: {publish.plan.marker}"
    marked = [item.revision for item in history if marker in item.message.splitlines()]
    for revision in marked:
        if _is_promotion(publish, revision):
            return _save_receipt(publish, revision)
    known = [item.revision for item in history]
    if not marked and known[:1] == [base]:
        return None
    if not marked and base in known:
        # The Hub refuses the promotion from now on, because main left its parent.
        raise publish.stop(_moved(publish, known[0]))
    raise _Unproven(
        f"Forge cannot tell whether publish {publish.publish_id[:12]} reached main of "
        f"{hub.repo_id}. "
        + (
            f"Commit {marked[0]} has its mark, but not its parent or its files"
            if marked
            else f"The history of main has neither its commit nor its parent {base}"
        )
        + ". Forge wrote no receipt"
    )


def _is_on_main(hub: HubRepository, revision: str) -> bool:
    return hub.read() is not None and any(item.revision == revision for item in hub.commits("main"))


def _is_promotion(publish: _Publish, revision: str) -> bool:
    hub = publish.hub
    older = [item.revision for item in hub.commits(revision)[1:2]]
    return older == [publish.base] and not _differences(
        hub.files(revision), _expected_files(publish)
    )


def _save_receipt(publish: _Publish, revision: str) -> PublishReceipt:
    hub, preview = publish.hub, publish.preview
    seen = hub.read()
    if seen is None:
        raise ValueError(f"The Hub does not show the repository {hub.repo_id} any more")
    assert publish.staged_revision is not None
    receipt = PublishReceipt(
        publish_id=publish.publish_id,
        release_id=publish.release_id,
        endpoint=hub.endpoint,
        repo_type=hub.repo_type,
        repo_id=hub.repo_id,
        visibility=seen.visibility,
        previous_revision=publish.base,
        staging_revision=publish.staged_revision,
        revision=revision,
        files=publish.plan.files,
        deleted=preview.deleted,
        overrides=preview.overrides,
        started_at=publish.created_at,
        finished_at=now(),
    )
    publish.state.save_publish(
        publish.publish_id, "published", revision=revision, receipt_json=receipt.model_dump_json()
    )
    publish.status, publish.receipt = "published", receipt
    return receipt


def _delete_ended_branches(
    workspace: Workspace, state: StateStore, hub: HubRepository, log: Callable[[str], None]
) -> None:
    """Delete the staging branches of ended publishes. A branch that stays changes no result."""
    ended = {item.branch for item in _publishes(workspace, state, hub) if not item.open}
    try:
        for branch in sorted(ended & hub.branches().keys()):
            hub.delete_branch(branch)
    except ValueError as error:
        log(
            f"Forge could not clean up its staging branches in {hub.repo_id}. {error} The next "
            "publish to this repository tries again"
        )
