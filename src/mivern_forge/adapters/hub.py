"""Fetch pinned Hugging Face Hub files as ordinary Forge artifacts."""

from __future__ import annotations

import errno
import hashlib
import logging
import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from pydantic import JsonValue

from mivern_forge.adapters.base import Adapter, CallBinding, ModelExport, current_task_context
from mivern_forge.pipeline.artifacts import relative_path
from mivern_forge.pipeline.files import ArtifactLimits, DirectoryExport
from mivern_forge.secret_rules import shown_paths

if TYPE_CHECKING:
    from huggingface_hub import HfApi
    from huggingface_hub.errors import HfHubHTTPError
    from huggingface_hub.hf_api import RepoFile

_INSTALL = "HubAdapter requires mivern-forge[hub]. Install the hub extra."
_HUB_LOGGERS = (
    "huggingface_hub._commit_api",
    "huggingface_hub.file_download",
    "huggingface_hub.hf_api",
    "huggingface_hub.lfs",
    "huggingface_hub.utils._http",
    "httpx2",
    "httpcore2.http11",
    "httpcore2.http2",
)
_RepoType = Literal["model", "dataset"]


class HubAdapter(Adapter):
    """Fetch model and dataset snapshots without loading their contents."""

    cache = "reuse"
    replay_safe = True

    def configuration(self) -> dict[str, JsonValue]:
        return {}

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        if method not in {"fetch_model", "fetch_dataset"}:
            raise ValueError("HubAdapter supports fetch_model and fetch_dataset")
        if set(arguments) - {"repo_id", "revision", "include", "exclude"}:
            raise ValueError("HubAdapter requires literal inputs for its repository and selection")
        revision = _pinned_revision(arguments.get("revision"))
        repo_id = arguments.get("repo_id")
        if not isinstance(repo_id, str):
            raise ValueError("Hub repo_id must be a repository name or namespace/name")
        try:
            from huggingface_hub.errors import HFValidationError
            from huggingface_hub.utils import validate_repo_id  # type: ignore[attr-defined] # Public SDK re-export.
        except ImportError as error:
            raise ValueError(_INSTALL) from error
        try:
            validate_repo_id(repo_id)
        except HFValidationError as error:
            raise ValueError("Hub repo_id must be a repository name or namespace/name") from error
        values: dict[str, JsonValue] = {"repo_id": repo_id, "revision": revision}
        for name in ("include", "exclude"):
            patterns = arguments.get(name)
            if patterns is not None:
                if not isinstance(patterns, list) or any(
                    not isinstance(pattern, str) or not _valid_pattern(pattern)
                    for pattern in patterns
                ):
                    raise ValueError(f"Hub {name} must contain nonempty repository-relative globs")
                values[name] = patterns
        # The revision pins the content, and none of these inputs names a local file.
        return CallBinding(values, values, _tracked_file_inputs=frozenset(values))

    def fetch_model(
        self,
        repo_id: str,
        revision: str,
        include: list[str] | None = None,
        exclude: list[str] | None = None,
    ) -> ModelExport:
        """Return the selected files of a pinned model as a model artifact."""
        return ModelExport(_fetch("model", repo_id, revision, include=include, exclude=exclude))

    def fetch_dataset(
        self,
        repo_id: str,
        revision: str,
        include: list[str] | None = None,
        exclude: list[str] | None = None,
    ) -> DirectoryExport:
        """Return the selected files of a pinned dataset as a directory artifact."""
        return DirectoryExport(
            _fetch("dataset", repo_id, revision, include=include, exclude=exclude)
        )


def _pinned_revision(revision: object) -> str:
    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", revision):
        raise ValueError(
            "Hub revision must be a full 40-character commit hash. "
            "Copy the full hash from the repository's Files and versions commit history."
        )
    return revision.lower()


def _valid_pattern(pattern: str) -> bool:
    # The client accepts a trailing slash as shorthand for all files in a directory.
    path = pattern.removesuffix("/")
    return (
        bool(path.strip())
        and "\\" not in path
        and not any(ord(char) < 32 or ord(char) == 127 for char in path)
        and all(part not in {"", ".", ".."} for part in path.split("/"))
    )


def _omit_secrets(record: logging.LogRecord) -> bool:
    # The Hub client logs the address of a download that it repeats. That address can hold a
    # signature, and a file name can hold a secret. Its notes about waiting have neither, and the
    # user needs them.
    message = record.getMessage()
    signed = re.search(r"://\S*\?", message) is not None
    return not signed and shown_paths((message,))[message] == message


@contextmanager
def _hub_request(*, remote: bool, write: bool = False) -> Iterator[None]:
    """Turn a failure of the Hub client into advice, without the text of its request."""
    from httpx2 import HTTPError
    from huggingface_hub.errors import HfHubHTTPError, OfflineModeIsEnabled

    # The filter stays, because another fetch in this process can still be busy. Adding it again
    # changes nothing. A parent logger does not filter for its children, so each one has it.
    for name in _HUB_LOGGERS:
        logging.getLogger(name).addFilter(_omit_secrets)
    try:
        yield
    except (OSError, HTTPError, RuntimeError, ValueError) as error:
        cause: BaseException = error
        # The client raises a RuntimeError around the failure of an upload.
        while isinstance(cause, (OSError, RuntimeError)) and cause.__cause__ is not None:
            if isinstance(cause, (HfHubHTTPError, OfflineModeIsEnabled)):
                break
            cause = cause.__cause__
        # Forge prints chained exceptions in worker logs. Keep the failure type, without
        # the client's request, response headers or message body.
        raise ValueError(_advice(cause, remote=remote, write=write)) from RuntimeError(
            f"Hub client reported {type(cause).__name__}"
        )


def _advice(cause: BaseException, *, remote: bool, write: bool) -> str:
    from httpx2 import HTTPError
    from huggingface_hub.errors import HfHubHTTPError, OfflineModeIsEnabled

    if isinstance(cause, HfHubHTTPError):
        return _response_advice(cause, remote=remote, write=write)
    if isinstance(cause, OfflineModeIsEnabled):
        return (
            "Hub client is offline. Unset HF_HUB_OFFLINE and TRANSFORMERS_OFFLINE, and try again."
        )
    if isinstance(cause, OSError) and cause.errno in {errno.ENOSPC, errno.EDQUOT}:
        return (
            "No disk space is left for Hub files. Free space on the disks of the workspace and of "
            "HF_HOME, or move them."
        )
    if isinstance(cause, OSError) and cause.errno in {errno.EACCES, errno.EPERM, errno.EROFS}:
        return "Cannot write Hub files. Check the permissions of HF_HOME and of the workspace."
    if isinstance(cause, (HTTPError, ConnectionError, TimeoutError)):
        return "Cannot reach the Hub. Check your network connection and HF_ENDPOINT."
    return (
        f"Hub transfer failed with {type(cause).__name__}. "
        "Try again, and check the network connection and the free disk space."
    )


def _sign_in(*, remote: bool) -> str:
    if remote:
        return "remove compute from this step, because HubAdapter does not sign in there"
    return "sign in on this machine with an account that has access"


def _gated(*, remote: bool) -> str:
    return f"Hub repository is gated. Request access to it, then {_sign_in(remote=remote)}."


def _response_advice(error: HfHubHTTPError, *, remote: bool, write: bool) -> str:
    from huggingface_hub.errors import (
        DisabledRepoError,
        GatedRepoError,
        RepositoryNotFoundError,
        RevisionNotFoundError,
    )

    status = error.response.status_code
    if isinstance(error, GatedRepoError):
        return _gated(remote=remote)
    if isinstance(error, RepositoryNotFoundError):
        return (
            "Hub repository was not found or is private. "
            f"Check repo_id. If the repository is private, {_sign_in(remote=remote)}."
        )
    if isinstance(error, RevisionNotFoundError):
        return "Hub revision was not found. Check the full commit hash in the repository."
    if isinstance(error, DisabledRepoError):
        return "The Hub has disabled this repository."
    if write and status in {HTTPStatus.PAYMENT_REQUIRED, HTTPStatus.FORBIDDEN}:
        return (
            f"The Hub refused the change with status {status}. Check that your token can write to "
            "this repository, and that its owner has storage left."
        )
    if status == HTTPStatus.PAYMENT_REQUIRED:
        return "The Hub download allowance of this account is used up."
    if status == HTTPStatus.UNAUTHORIZED:
        return "The Hub refused the token. Sign in again, or unset HF_TOKEN."
    if status == HTTPStatus.FORBIDDEN:
        if remote:
            return f"The Hub refused access. To use an account, {_sign_in(remote=remote)}."
        return "The Hub refused access. Check the permissions of your token."
    if status == HTTPStatus.TOO_MANY_REQUESTS:
        return "Hub rate limit reached. Try again later. An account that is signed in has a higher limit."
    return f"Hub request failed with status {status}. Try again later, and check HF_ENDPOINT."


def _list_files(api: HfApi, repo_type: _RepoType, repo_id: str, revision: str) -> list[RepoFile]:
    from huggingface_hub.hf_api import RepoFile

    entries = api.list_repo_tree(repo_id, repo_type=repo_type, revision=revision, recursive=True)
    return [entry for entry in entries if isinstance(entry, RepoFile)]


def _check_checksums(files: Iterable[RepoFile], *, remote: bool) -> None:
    # The Hub lists the files of a gated repository for everybody, with asterisks as checksums.
    if any(file.lfs and not re.fullmatch("[0-9a-f]{64}", file.lfs.sha256) for file in files):
        raise ValueError(_gated(remote=remote))


def _check_limits(files: Mapping[str, RepoFile], limits: ArtifactLimits) -> int:
    """Return the size of the files. The check after the step stays the authority."""
    if not files:
        raise ValueError("No Hub files matched. Check the include and exclude patterns.")
    size = sum(file.size for file in files.values())
    fields = []
    if len(files) > limits.max_files:
        fields.append("limits.max_files")
    if size > limits.max_bytes:
        fields.append("limits.max_bytes")
    if fields:
        raise ValueError(
            f"Hub selection has {len(files)} files and {size} bytes. "
            f"The step allows {limits.max_files} files and {limits.max_bytes} bytes. "
            f"Select fewer files or raise {' and '.join(fields)}."
        )
    return size


def _copy(source: Path, destination: Path, file: RepoFile) -> bool:
    """Copy a file and return whether it has the content that the commit names."""
    if file.lfs is not None:
        expected, checksum = file.lfs.sha256, hashlib.sha256()
    else:
        expected = file.blob_id
        checksum = hashlib.sha1(f"blob {file.size}\0".encode(), usedforsecurity=False)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as reader, destination.open("xb") as writer:
        while chunk := reader.read(1024 * 1024):
            checksum.update(chunk)
            writer.write(chunk)
    return checksum.hexdigest() == expected


def _fetch(
    repo_type: _RepoType,
    repo_id: str,
    revision: str,
    *,
    include: list[str] | None,
    exclude: list[str] | None,
) -> Path:
    try:
        from huggingface_hub import HfApi
        from huggingface_hub.utils import filter_repo_objects  # type: ignore[attr-defined] # Public SDK re-export.
    except ImportError as error:
        raise ValueError(_INSTALL) from error

    context = current_task_context()
    revision = _pinned_revision(revision)
    # Local calls use the client's authentication. A remote worker makes anonymous requests.
    api = HfApi(token=False if context.remote else None)
    context.check_cancelled()
    # The client keeps a list of the files too. Only a new one from the Hub shows what is missing.
    with _hub_request(remote=context.remote):
        listed = _list_files(api, repo_type, repo_id, revision)
    files = {
        relative_path(file.path): file
        for file in filter_repo_objects(
            listed, allow_patterns=include, ignore_patterns=exclude, key=lambda file: file.path
        )
    }
    _check_checksums(files.values(), remote=context.remote)
    size = _check_limits(files, context.limits)
    context.log(
        f"Hub {repo_type} {repo_id} at {revision} selected {len(files)} files and {size} bytes"
    )
    context.check_cancelled()

    with _hub_request(remote=context.remote):
        snapshot = Path(
            api.snapshot_download(
                repo_id,
                repo_type=repo_type,
                revision=revision,
                allow_patterns=include,
                ignore_patterns=exclude,
            )
        )
    root = context.workdir / "hub"
    root.mkdir()
    for path, file in files.items():
        context.check_cancelled()
        if not (snapshot / path).is_file():
            problem = "The Hub client did not download it"
        else:
            with _hub_request(remote=context.remote):
                if _copy(snapshot / path, root / path, file):
                    continue
            problem = "Checksum mismatch"
        advice = "Try again."
        if not context.remote:  # The cache of a remote worker went away with the worker.
            advice += (
                " If that does not help, clear the cached repository with "
                f"'hf cache rm {repo_type}/{repo_id}'."
            )
        raise ValueError(f"Hub verification failed for {path!r}. {problem}. {advice}")
    return root
