"""Read and change one Hugging Face Hub repository for a publish."""

from __future__ import annotations

import warnings
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from mivern_forge.adapters.hub import _check_checksums, _hub_request, _list_files, _RepoType
from mivern_forge.secret_rules import shown_paths

if TYPE_CHECKING:
    from httpx2 import Request
    from huggingface_hub import CommitOperationAdd, CommitOperationCopy, CommitOperationDelete

Visibility = Literal["private", "public"]

PUBLIC_HUB = "https://huggingface.co"
# The client waits without a limit. The Hub can work on one commit for 60 seconds, and storage
# answers only after it has checked a whole part of a large file.
REQUEST_SECONDS = 300.0


class CardRefused(ValueError):
    """The Hub does not accept the front matter of the card. Another try cannot change that."""


@dataclass(frozen=True)
class HubFile:
    """The content of a file. A listing has the SHA-256 of a large file or the Git ID of a small one."""

    size_bytes: int
    sha256: str | None
    git_blob_id: str | None

    def holds(self, listed: HubFile) -> bool:
        if self.size_bytes != listed.size_bytes:
            return False
        if listed.sha256 is not None:
            return self.sha256 == listed.sha256
        return listed.git_blob_id is not None and self.git_blob_id == listed.git_blob_id


@dataclass(frozen=True)
class RepositoryState:
    repo_id: str
    visibility: Visibility
    head: str


@dataclass(frozen=True)
class HubCommit:
    revision: str
    message: str


def _limit_wait(request: Request) -> None:
    waits = request.extensions.get("timeout", {})
    limits = {
        name: REQUEST_SECONDS if waits.get(name) is None else waits[name]
        for name in ("connect", "read", "write", "pool")
    }
    request.extensions = {**request.extensions, "timeout": limits}


@contextmanager
def _request(*, write: bool = False) -> Iterator[None]:
    from huggingface_hub.utils import get_session  # type: ignore[attr-defined] # Public SDK re-export.

    # All calls of the client share this session. A limit on the session itself is not enough,
    # because the client turns it off for each page of a listing.
    hooks = get_session().event_hooks["request"]
    hooks.append(_limit_wait)
    try:
        with _hub_request(remote=False, write=write):
            yield
    finally:
        hooks.remove(_limit_wait)


@contextmanager
def _without_names(paths: Iterable[str]) -> Iterator[None]:
    """Keep names with a secret off the screen. The client shows names in its progress bars."""
    from huggingface_hub.utils import (  # type: ignore[attr-defined] # Public SDK re-exports.
        are_progress_bars_disabled,
        disable_progress_bars,
        enable_progress_bars,
    )

    names = shown_paths(paths)
    hide = any(path != shown for path, shown in names.items()) and not are_progress_bars_disabled()
    with warnings.catch_warnings():
        # Some warnings of the client name a file too. They only advise on the kind of repository.
        warnings.simplefilter("ignore")
        if hide:
            disable_progress_bars()
            if not are_progress_bars_disabled():
                raise ValueError(
                    "A file name looks like a secret, and HF_HUB_DISABLE_PROGRESS_BARS=0 makes the "
                    "Hub client show it. Unset that variable, and run the same command again"
                )
        try:
            yield
        finally:
            if hide:
                enable_progress_bars()


class HubRepository:
    """One repository, with the login of this machine."""

    def __init__(self, repo_type: _RepoType, repo_id: str) -> None:
        try:
            from huggingface_hub import HfApi
            from huggingface_hub.errors import HFValidationError
            from huggingface_hub.utils import validate_repo_id  # type: ignore[attr-defined] # Public SDK re-export.
        except ImportError as error:
            raise ValueError(
                "Publishing requires mivern-forge[hub]. Install the hub extra."
            ) from error
        try:
            validate_repo_id(repo_id)
        except HFValidationError:
            repo_id = ""
        if repo_id.count("/") != 1:
            raise ValueError("Name the repository as OWNER/NAME")
        self._api = HfApi()
        self.endpoint: str = self._api.endpoint
        self.repo_type: _RepoType = repo_type
        self.repo_id = repo_id

    @property
    def url(self) -> str:
        folder = "datasets/" if self.repo_type == "dataset" else ""
        return f"{self.endpoint}/{folder}{self.repo_id}"

    def read(self) -> RepositoryState | None:
        """Read the name, the visibility and the head of main. Without access there is nothing."""
        from huggingface_hub.errors import GatedRepoError, RepositoryNotFoundError

        with _request():
            try:
                info = self._api.repo_info(self.repo_id, repo_type=self.repo_type)
            except GatedRepoError:
                raise
            except RepositoryNotFoundError:
                return None
        if info.sha is None or info.private is None:
            raise ValueError("The Hub did not say what is on main and who can see the repository")
        return RepositoryState(info.id, "private" if info.private else "public", info.sha)

    def check_write(self) -> None:
        with _request(write=True):
            self._api.auth_check(self.repo_id, repo_type=self.repo_type, write=True)

    def files(self, revision: str) -> dict[str, HubFile]:
        with _request():
            listed = _list_files(self._api, self.repo_type, self.repo_id, revision)
        _check_checksums(listed, remote=False)
        return {
            file.path: HubFile(file.size, None, file.blob_id)
            if file.lfs is None
            else HubFile(file.size, file.lfs.sha256, None)
            for file in listed
        }

    def commits(self, revision: str) -> list[HubCommit]:
        """List the history of a revision, newest first."""
        with _request():
            found = self._api.list_repo_commits(
                self.repo_id, repo_type=self.repo_type, revision=revision
            )
        return [HubCommit(item.commit_id, f"{item.title}\n{item.message}") for item in found]

    def branches(self) -> dict[str, str]:
        with _request():
            refs = self._api.list_repo_refs(self.repo_id, repo_type=self.repo_type)
        return {branch.name: branch.target_commit for branch in refs.branches}

    def create(self) -> None:
        """Create the repository as a private one."""
        from huggingface_hub.errors import HfHubHTTPError

        taken = False
        with _request(write=True):
            try:
                self._api.create_repo(
                    self.repo_id, repo_type=self.repo_type, private=True, exist_ok=False
                )
            except HfHubHTTPError as error:
                if error.response.status_code != HTTPStatus.CONFLICT:
                    raise
                taken = True
        if taken:
            raise ValueError(
                f"The Hub already has a repository {self.repo_id}. If you cannot see it, sign in "
                "on this machine with an account that has access, or choose another name"
            )

    def create_branch(self, branch: str, revision: str) -> None:
        with _request(write=True):
            self._api.create_branch(
                self.repo_id, repo_type=self.repo_type, branch=branch, revision=revision
            )

    def delete_branch(self, branch: str) -> None:
        with _request(write=True):
            self._api.delete_branch(self.repo_id, repo_type=self.repo_type, branch=branch)

    def upload(
        self,
        files: Mapping[str, Path | bytes],
        *,
        branch: str,
        parent: str,
        delete: Collection[str],
        title: str,
    ) -> None:
        """Send files to a branch in one commit."""
        from huggingface_hub import CommitOperationAdd

        with _request():
            added = [CommitOperationAdd(path, content) for path, content in files.items()]
        self._commit([*added, *_deletions(delete)], branch, parent, title)

    def copy_to_main(
        self,
        paths: Collection[str],
        *,
        source: str,
        parent: str,
        delete: Collection[str],
        title: str,
        description: str,
    ) -> None:
        """Copy files of a revision to main in one commit, if main is still at the parent."""
        from huggingface_hub import CommitOperationCopy

        copied = [CommitOperationCopy(path, path, src_revision=source) for path in paths]
        self._commit([*copied, *_deletions(delete)], "main", parent, title, description)

    def _commit(
        self,
        operations: Sequence[CommitOperationAdd | CommitOperationCopy | CommitOperationDelete],
        branch: str,
        parent: str,
        title: str,
        description: str = "",
    ) -> None:
        # The client can return the commit of somebody else, or none, and call it a success. The
        # caller therefore reads the repository to learn what happened.
        problem = None
        with _without_names(item.path_in_repo for item in operations), _request(write=True):
            try:
                self._api.create_commit(
                    self.repo_id,
                    operations,
                    repo_type=self.repo_type,
                    revision=branch,
                    parent_commit=parent,
                    commit_message=title,
                    commit_description=description,
                )
            except ValueError as error:
                # The client asks the Hub to check the card first. This text has no address.
                if not str(error).startswith("Invalid metadata in README.md"):
                    raise
                problem = str(error)
        if problem is not None:
            problem = shown_paths((problem,))[problem]
            raise CardRefused(
                f"The Hub refused the card. {problem}\nCorrect the card file, run forge release "
                "again and publish the new release"
            )


def _deletions(paths: Collection[str]) -> list[CommitOperationDelete]:
    from huggingface_hub import CommitOperationDelete

    return [CommitOperationDelete(path, is_folder=False) for path in paths]


def check_paths(paths: Collection[str]) -> None:
    """Refuse a path that the client would refuse in the middle of a publish."""
    for path in paths:
        try:
            _deletions((path,))
        except ValueError:
            raise ValueError(
                f"The Hub client cannot change the file {shown_paths((path,))[path]!r}, because it "
                "is in a folder that the client keeps for itself. Release without it, or delete "
                "it from the repository on the Hub"
            ) from None
