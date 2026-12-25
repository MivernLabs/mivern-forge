"""A loopback Hub with commits, branches, large files, history and visibility.

It answers the real `huggingface_hub` client, without the Xet protocol. A hook runs at one request,
before the Hub acts on it or before it replies.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from typing import Literal
from urllib.parse import parse_qs, unquote, urlsplit

Moment = Literal["before", "after"]
# A hook that returns true drops the connection. Before the action, the Hub then does nothing.
Action = Callable[[], bool]


@dataclass(frozen=True)
class Stored:
    """The content of a file. A large file has its content in the storage."""

    data: bytes
    large: bool

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.data).hexdigest()

    @property
    def blob_id(self) -> str:
        data = self.data
        if self.large:
            data = (
                "version https://git-lfs.github.com/spec/v1\n"
                f"oid sha256:{self.sha256}\nsize {len(self.data)}\n"
            ).encode()
        return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


@dataclass(frozen=True)
class Commit:
    revision: str
    parent: str | None
    files: dict[str, Stored]
    title: str
    message: str


@dataclass
class Repository:
    private: bool
    commits: dict[str, Commit] = field(default_factory=dict)
    branches: dict[str, str] = field(default_factory=dict)
    card_data: dict[str, dict[str, object]] = field(default_factory=dict)

    def commit(
        self,
        branch: str,
        files: Mapping[str, bytes | Stored | None],
        title: str = "somebody else",
        message: str = "",
    ) -> str:
        """Change files on a branch. No content deletes a file."""
        parent = self.branches.get(branch)
        tree = {} if parent is None else dict(self.commits[parent].files)
        for path, content in files.items():
            if content is None:
                del tree[path]
            else:
                tree[path] = (
                    Stored(content, is_large(path)) if isinstance(content, bytes) else content
                )
        number = f"{len(self.commits)} {parent} {title} {message}"
        revision = hashlib.sha1(number.encode()).hexdigest()
        self.commits[revision] = Commit(revision, parent, tree, title, message)
        self.branches[branch] = revision
        return revision

    def history(self, revision: str | None) -> list[Commit]:
        found = []
        while revision is not None:
            found.append(self.commits[revision])
            revision = found[-1].parent
        return found

    @property
    def head(self) -> str:
        return self.branches["main"]

    @property
    def files(self) -> dict[str, bytes]:
        return {path: file.data for path, file in self.commits[self.head].files.items()}


@dataclass
class Hook:
    method: str
    path: str
    moment: Moment
    action: Action


def is_large(path: str) -> bool:
    return path.endswith(".safetensors")


class Refused(Exception):
    def __init__(self, status: HTTPStatus, code: str = "", message: str = "") -> None:
        self.status, self.code, self.message = status, code, message


@dataclass
class HubStandIn:
    endpoint: str = ""
    # The only token that may read private repositories and write. Without one, everybody may.
    token: str | None = None
    can_write: bool = True
    can_create: bool = True
    # Names of repositories that the account cannot see.
    taken: set[str] = field(default_factory=set)
    storage_full: bool = False
    card_error: str | None = None
    repositories: dict[tuple[str, str], Repository] = field(default_factory=dict)
    renamed: dict[tuple[str, str], str] = field(default_factory=dict)
    storage: dict[str, bytes] = field(default_factory=dict)
    # Every request with its method and path, and each file that was uploaded to the storage.
    requests: list[tuple[str, str]] = field(default_factory=list)
    uploads: list[str] = field(default_factory=list)
    hooks: list[Hook] = field(default_factory=list)
    lock: Lock = field(default_factory=Lock)

    def add(self, name: str, *, kind: str = "model", private: bool = True) -> Repository:
        repository = Repository(private)
        repository.commit(
            "main", {".gitattributes": b"*.safetensors filter=lfs\n"}, "initial commit"
        )
        self.repositories[kind, name] = repository
        return repository

    def at(self, method: str, path: str, moment: Moment, action: Action) -> None:
        """Run an action once, at the first request that matches the pattern."""
        self.hooks.append(Hook(method, path, moment, action))

    @property
    def writes(self) -> list[tuple[str, str]]:
        """The requests that can change the Hub."""
        reads = ("/paths-info/", "/preupload/", "/validate-yaml")
        return [
            (method, path)
            for method, path in self.requests
            if method not in {"GET", "HEAD"} and not any(part in path for part in reads)
        ]

    def run_hook(self, method: str, path: str, moment: Moment) -> bool:
        with self.lock:
            hook = next(
                (
                    item
                    for item in self.hooks
                    if (item.method, item.moment) == (method, moment) and re.search(item.path, path)
                ),
                None,
            )
            if hook is None:
                return False
            self.hooks.remove(hook)
        return hook.action()

    def reply(
        self, method: str, path: str, body: bytes, base: str
    ) -> tuple[dict[str, str], bytes | object]:
        """Act on a request, and return the headers and the body of the reply."""
        if path == "/api/validate-yaml":
            if self.card_error is not None:
                raise Refused(HTTPStatus.BAD_REQUEST, message=self.card_error)
            return {}, {"errors": [], "warnings": [{"message": "a warning about the card"}]}
        if path == "/api/repos/create":
            return {}, self._create(json.loads(body))
        if path.startswith("/storage/"):
            if self.storage_full:
                raise Refused(HTTPStatus.FORBIDDEN, message="private-response-text quota")
            checksum = path.removeprefix("/storage/")
            assert hashlib.sha256(body).hexdigest() == checksum
            self.storage[checksum] = body
            self.uploads.append(checksum)
            return {}, {}
        if path.endswith("/info/lfs/objects/batch"):
            return {}, self._batch(json.loads(body), base)
        if not path.startswith("/api/"):
            return self._download(path)
        _, kind, owner, name, *rest = [unquote(part) for part in path.strip("/").split("/")]
        repository = self._find(kind.removesuffix("s"), f"{owner}/{name}")
        if not rest:
            rest = ["revision", "main"]
        return {}, self._repository(repository, f"{owner}/{name}", method, rest, body)

    def _find(self, kind: str, name: str) -> Repository:
        if (kind, name) not in self.repositories:
            raise Refused(HTTPStatus.NOT_FOUND, "RepoNotFound")
        return self.repositories[kind, name]

    def _create(self, request: dict[str, str]) -> object:
        if not self.can_create:
            raise Refused(HTTPStatus.FORBIDDEN, message="private-response-text")
        name = f"{request['organization']}/{request['name']}"
        kind = request.get("type", "model")
        if (kind, name) in self.repositories or name in self.taken:
            raise Refused(HTTPStatus.CONFLICT)
        self.add(name, kind=kind, private=request.get("visibility") == "private")
        return {"url": f"{self.endpoint}/{name}"}

    def _batch(self, request: dict[str, list[dict[str, str]]], base: str) -> object:
        objects = []
        for item in request["objects"]:
            entry: dict[str, object] = {"oid": item["oid"], "size": item["size"]}
            if item["oid"] not in self.storage:
                href = f"{base}/storage/{item['oid']}?signature=private-signature"
                entry["actions"] = {"upload": {"href": href}}
            objects.append(entry)
        return {"transfer": "basic", "objects": objects}

    def _download(self, path: str) -> tuple[dict[str, str], bytes]:
        parts = [unquote(part) for part in path.strip("/").split("/")]
        kind = "model"
        if parts[0] == "datasets":
            kind, parts = "dataset", parts[1:]
        repository = self._find(kind, "/".join(parts[:2]))
        commit = self._commit(repository, parts[3])
        file = commit.files.get("/".join(parts[4:]))
        if file is None:
            raise Refused(HTTPStatus.NOT_FOUND, "EntryNotFound")
        tag = file.sha256 if file.large else file.blob_id
        return {"ETag": f'"{tag}"', "X-Repo-Commit": commit.revision}, file.data

    @staticmethod
    def _commit(repository: Repository, revision: str) -> Commit:
        revision = repository.branches.get(revision, revision)
        if revision not in repository.commits:
            raise Refused(HTTPStatus.NOT_FOUND, "RevisionNotFound")
        return repository.commits[revision]

    def _repository(
        self, repository: Repository, name: str, method: str, rest: list[str], body: bytes
    ) -> object:
        match (method, *rest):
            case ("GET", "auth-check", *_):
                if not self.can_write:
                    raise Refused(HTTPStatus.FORBIDDEN, message="private-response-text")
                return {}
            case ("GET", "refs"):
                refs = [
                    {"name": branch, "ref": f"refs/heads/{branch}", "targetCommit": revision}
                    for branch, revision in repository.branches.items()
                ]
                return {"branches": refs, "converts": [], "tags": []}
            case ("POST", "branch", branch):
                if branch in repository.branches:
                    raise Refused(HTTPStatus.CONFLICT)
                start = json.loads(body)["startingPoint"]
                repository.branches[branch] = self._commit(repository, start).revision
                return {}
            case ("DELETE", "branch", branch):
                del repository.branches[branch]
                return {}
            case ("GET", "revision", revision):
                sha = self._commit(repository, revision).revision
                return {
                    "id": name,
                    "sha": sha,
                    "private": repository.private,
                    "tags": [],
                    "cardData": repository.card_data.get(sha),
                }
            case ("GET", "commits", revision):
                return [
                    {
                        "id": item.revision,
                        "title": item.title,
                        "message": item.message,
                        "date": "2026-12-24T00:00:00.000Z",
                        "authors": [],
                    }
                    for item in repository.history(self._commit(repository, revision).revision)
                ]
            case ("GET", "tree", revision):
                files = self._commit(repository, revision).files
                return [_entry(path, file) for path, file in sorted(files.items())]
            case ("POST", "paths-info", revision):
                files = self._commit(repository, revision).files
                wanted = parse_qs(body.decode())["paths"]
                return [_entry(path, file) for path, file in files.items() if path in wanted]
            case ("POST", "preupload", revision):
                files = self._commit(repository, revision).files
                ignored = files[".gitignore"].data.decode() if ".gitignore" in files else ""
                return {
                    "files": [
                        {
                            "path": file["path"],
                            "uploadMode": "lfs" if is_large(file["path"]) else "regular",
                            "shouldIgnore": file["path"] in ignored.split(),
                        }
                        for file in json.loads(body)["files"]
                    ]
                }
            case ("POST", "commit", branch):
                return self._add_commit(repository, name, branch, body)
        raise AssertionError((method, rest))

    def _add_commit(self, repository: Repository, name: str, branch: str, body: bytes) -> object:
        header, *lines = [json.loads(line) for line in body.splitlines()]
        details = header["value"]
        if details.get("parentCommit") not in {None, repository.branches[branch]}:
            raise Refused(HTTPStatus.PRECONDITION_FAILED)
        files: dict[str, bytes | Stored | None] = {}
        for line in lines:
            value = line["value"]
            if line["key"] == "file":
                files[value["path"]] = Stored(base64.b64decode(value["content"]), False)
            elif line["key"] == "lfsFile":
                files[value["path"]] = Stored(self.storage[value["oid"]], True)
            else:
                assert line["key"] == "deletedFile"
                files[value["path"]] = None
        revision = repository.commit(branch, files, details["summary"], details["description"])
        return {"commitOid": revision, "commitUrl": f"{self.endpoint}/{name}/commit/{revision}"}


def _entry(path: str, file: Stored) -> dict[str, object]:
    size = len(file.data)
    entry: dict[str, object] = {"type": "file", "path": path, "oid": file.blob_id, "size": size}
    if file.large:
        entry["lfs"] = {"oid": file.sha256, "size": size, "pointerSize": 130}
    return entry


@contextmanager
def serve_hub() -> Iterator[HubStandIn]:
    hub = HubStandIn()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def handle_request(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            path = urlsplit(self.path).path
            hub.requests.append((self.command, unquote(path)))
            for (kind, old), new in hub.renamed.items():
                if path.startswith(f"/api/{kind}s/{old}"):
                    self.send_response(HTTPStatus.TEMPORARY_REDIRECT)
                    self.send_header("Location", hub.endpoint + self.path.replace(old, new, 1))
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
            if hub.run_hook(self.command, unquote(path), "before"):
                self.close_connection = True
                return
            status, content = HTTPStatus.OK, b""
            headers: dict[str, str] = {}
            try:
                if hub.token and self.headers.get("Authorization") != f"Bearer {hub.token}":
                    if not path.startswith("/storage/"):
                        raise Refused(HTTPStatus.UNAUTHORIZED)
                headers, reply = hub.reply(self.command, path, body, hub.endpoint)
                content = reply if isinstance(reply, bytes) else json.dumps(reply).encode()
            except Refused as error:
                status = error.status
                headers = {"X-Error-Code": error.code, "X-Error-Message": error.message}
                content = json.dumps({"errors": [{"message": error.message}]}).encode()
            if hub.run_hook(self.command, unquote(path), "after"):
                self.close_connection = True
                return
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(content)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = handle_request

    class Server(ThreadingHTTPServer):
        def handle_error(self, request: object, client_address: object) -> None:
            """A killed client closes its connection. That is part of a test."""

    with Server(("127.0.0.1", 0), Handler) as server:
        hub.endpoint = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            yield hub
        finally:
            server.shutdown()
            thread.join(timeout=5)
