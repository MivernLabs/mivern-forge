"""Exercise the real Hub client against a loopback repository server."""

from __future__ import annotations

import errno
import hashlib
import json
import logging
import os
import subprocess
import sys
import traceback
from collections.abc import Iterator
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from urllib.parse import unquote, urlsplit

import pytest
import yaml
from httpx2 import ConnectError, Request, Response
from huggingface_hub.errors import (
    DisabledRepoError,
    GatedRepoError,
    HfHubHTTPError,
    LocalEntryNotFoundError,
    RepositoryNotFoundError,
)

from mivern_forge import Workspace
from mivern_forge.adapters.hub import _HUB_LOGGERS, _hub_request

_COMMIT = "0123456789abcdef" * 2 + "01234567"
_MODEL = ".gitattributes", "config.json", "weights/model.safetensors", "weights/skip.bin"
_FILES = {
    ".gitattributes": b"*.safetensors filter=lfs\n",
    "config.json": b'{"model": "tiny"}',
    "weights/model.safetensors": b"fake weights",
    "weights/skip.bin": b"unused weights",
    "data/train.csv": b"value\n42\n",
    "README.md": b"fixture",
}
_REPOS = {"model": _MODEL, "dataset": (".gitattributes", "data/train.csv", "README.md")}
_LFS = {"weights/model.safetensors", "data/train.csv"}
_SIGNATURE = "signature=private-fixture"
_SIGNED = f"https://storage.invalid/file?{_SIGNATURE}"
_TOKEN = "hf_synthetic_fixture"
_ERROR_HEADER = "private-response-header"
_ROUNDTRIP = """\
from pathlib import Path

from mivern_forge import Pipeline, Step
from mivern_forge.adapters.hub import HubAdapter
from mivern_forge.config import load_pipeline_document

from consume import read_dataset, read_model

base = Path(__file__).parent
hub = HubAdapter()
model = Step("model", hub.fetch_model, inputs={"repo_id": "test/tiny-model", "revision": COMMIT})
dataset = Step("dataset", hub.fetch_dataset, inputs={"repo_id": "test/tiny-data", "revision": COMMIT})
model_use = Step("model-use", read_model, inputs={"model": model.output})
dataset_use = Step("dataset-use", read_dataset, inputs={"dataset": dataset.output})
pipeline = Pipeline("hub-python", [model, dataset, model_use, dataset_use], base_dir=base)
declaration = pipeline.to_document()
assert declaration["adapters"] == {"adapter0": {"type": "hub"}}
restored = load_pipeline_document(declaration, base_dir=base)
assert pipeline.plan(base / "python-runs").key == restored.plan(base / "python-runs").key
first = pipeline.run(base / "python-runs", run_id="first")
second = restored.run(base / "python-runs", run_id="second")
assert first[model].ref == second["model"].ref
assert first[dataset].ref == second["dataset"].ref
assert model_use.name in first.outputs
assert second["model-use"].value == first[model_use].value == "fake weights"
assert second["dataset-use"].value == first[dataset_use].value == "value\\n42\\n"
"""
_CONSUMER = """\
from mivern_forge import DirectoryExport
from mivern_forge.adapters.base import ModelExport

def read_model(model: ModelExport) -> str:
    return (model.path / "weights/model.safetensors").read_text()

def read_dataset(dataset: DirectoryExport) -> str:
    return (dataset.path / "data/train.csv").read_text()

def read_both(model: ModelExport, dataset: DirectoryExport) -> str:
    return read_model(model) + read_dataset(dataset)

def show(text: str) -> str:
    return text
"""


def _blob_id(data: bytes) -> str:
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


@dataclass
class Hub:
    endpoint: str = ""
    requests: list[tuple[str, str]] = field(default_factory=list)
    authenticated_requests: list[str] = field(default_factory=list)
    sizes: dict[str, int] = field(default_factory=dict)
    error_code: str | None = None
    # Show the list of files without the checksums, as for a gated repository without access.
    hidden_checksums: bool = False
    # How many requests for the file list get the answer that the rate limit is reached.
    rate_limited: int = 0
    # Send each download to a signed address, where it breaks off the first time.
    signed: bool = False
    broken: list[str] = field(default_factory=list)
    # With this set, the first listing of one repository waits for that of the other.
    overlap: dict[str, Event] = field(default_factory=dict)
    pinned_cards: dict[str, dict[str, object]] = field(default_factory=dict)
    refuse_card: str | None = None
    card_revision: str = _COMMIT

    @property
    def downloads(self) -> list[str]:
        return [path for method, path in self.requests if method == "GET" and "/resolve/" in path]

    def tree(self, repo_type: str) -> list[dict[str, object]]:
        entries: list[dict[str, object]] = []
        for path in _REPOS[repo_type]:
            data = _FILES[path]
            size = self.sizes.get(path, len(data))
            entry: dict[str, object] = {
                "type": "file",
                "path": path,
                "oid": _blob_id(data),
                "size": size,
            }
            if path in _LFS:
                entry["lfs"] = {
                    "oid": "*" * 64 if self.hidden_checksums else hashlib.sha256(data).hexdigest(),
                    "size": size,
                    "pointerSize": 130,
                }
            entries.append(entry)
        return entries


@pytest.fixture
def hub() -> Iterator[Hub]:
    state = Hub()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.respond()

        def do_HEAD(self) -> None:
            self.respond()

        def log_message(self, format: str, *args: object) -> None:
            pass

        def respond(self) -> None:
            path = unquote(urlsplit(self.path).path)
            state.requests.append((self.command, path))
            if "Authorization" in self.headers:
                state.authenticated_requests.append(path)
            for repo_type, repo in (
                ("model", "test/tiny-model"),
                ("model", "test/alternate-model"),
                ("dataset", "test/tiny-data"),
            ):
                api = f"/api/{repo_type}s/{repo}"
                if path in {api, f"{api}/revision/{_COMMIT}"}:
                    if state.refuse_card == repo:
                        self.send_error(HTTPStatus.FORBIDDEN)
                        return
                    metadata = (
                        state.pinned_cards.get(repo)
                        if path.endswith(_COMMIT)
                        else {"license": "mit"}
                    )
                    body = {"id": repo, "sha": state.card_revision, "cardData": metadata}
                    self.send_body(json.dumps(body).encode(), "application/json")
                    return
                if path == f"{api}/tree/{_COMMIT}":
                    if state.overlap:
                        state.overlap[repo_type].set()
                        if not all(event.wait(timeout=20) for event in state.overlap.values()):
                            self.send_error(HTTPStatus.CONFLICT)
                            return
                    if state.rate_limited:
                        state.rate_limited -= 1
                        self.send_response(HTTPStatus.TOO_MANY_REQUESTS)
                        self.send_header("RateLimit", '"api";r=0;t=0')
                        self.end_headers()
                        return
                    if state.error_code is not None:
                        self.send_response(
                            HTTPStatus.FORBIDDEN
                            if state.error_code == "GatedRepo"
                            else HTTPStatus.NOT_FOUND
                        )
                        self.send_header("X-Error-Code", state.error_code)
                        self.send_header("X-Error-Message", f"{_ERROR_HEADER} {_SIGNED}")
                        self.end_headers()
                        return
                    self.send_body(json.dumps(state.tree(repo_type)).encode(), "application/json")
                    return
                prefix = f"/{repo}/resolve/{_COMMIT}/"
                if repo_type == "dataset":
                    prefix = "/datasets" + prefix
                if path.startswith(prefix):
                    filename = path.removeprefix(prefix)
                    if state.signed and self.command == "GET" and "signature=" not in self.path:
                        self.send_response(HTTPStatus.FOUND)
                        self.send_header("Location", f"{state.endpoint}{self.path}?{_SIGNATURE}")
                        self.end_headers()
                        return
                    if state.signed and self.command == "GET" and filename not in state.broken:
                        state.broken.append(filename)
                        self.send_response(HTTPStatus.OK)
                        self.send_header("Content-Length", str(len(_FILES[filename])))
                        self.end_headers()
                        self.close_connection = True
                        return
                    if filename in _REPOS[repo_type]:
                        self.send_body(_FILES[filename], "application/octet-stream", filename)
                        return
            self.send_error(HTTPStatus.NOT_FOUND)

        def send_body(self, body: bytes, media_type: str, filename: str | None = None) -> None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", media_type)
            self.send_header("Content-Length", str(state.sizes.get(filename or "", len(body))))
            if filename is not None:
                oid = hashlib.sha256(body).hexdigest() if filename in _LFS else _blob_id(body)
                self.send_header("ETag", f'"{oid}"')
                self.send_header("X-Repo-Commit", _COMMIT)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        state.endpoint = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield state
        finally:
            server.shutdown()
            thread.join(timeout=5)


def _environment(folder: Path, endpoint: str) -> dict[str, str]:
    # An allowlist excludes credentials, implicit settings, and proxies.
    home = folder / "home"
    home.mkdir(exist_ok=True)
    modal_config = folder / "modal.toml"
    modal_config.touch()
    return {
        "PATH": os.environ["PATH"],
        "HOME": str(home),
        "HF_HOME": str(folder / "hf"),
        "HF_ENDPOINT": endpoint,
        "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1",
        "HF_HUB_DISABLE_PROGRESS_BARS": "1",
        "HF_HUB_DISABLE_TELEMETRY": "1",
        "MODAL_CONFIG_PATH": str(modal_config),
    }


def _call(
    folder: Path, env: dict[str, str], *args: str, expected: int = 0
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        (sys.executable, *args), cwd=folder, env=env, text=True, capture_output=True, timeout=45
    )
    assert result.returncode == expected, (result.stdout, result.stderr)
    return result


def _fetch_step(repo_type: str, **inputs: object) -> dict[str, object]:
    return {
        "operation": f"hub.fetch_{repo_type}",
        "inputs": {
            "repo_id": f"test/tiny-{'data' if repo_type == 'dataset' else 'model'}",
            "revision": _COMMIT,
            **inputs,
        },
    }


def _pipeline(folder: Path, concurrency: int = 1, **steps: dict[str, object]) -> None:
    (folder / "pipeline.yaml").write_text(
        yaml.safe_dump(
            {
                "apiVersion": "mivern.forge/v1",
                "kind": "Pipeline",
                "name": "hub-test",
                "executor": {"type": "local", "concurrency": concurrency},
                "adapters": {"hub": {"type": "hub"}},
                "steps": steps,
            }
        )
    )


def _run(folder: Path, env: dict[str, str], run: str, *, expected: int = 0) -> str:
    result = _call(
        folder,
        env,
        "-m",
        "mivern_forge",
        "run",
        "pipeline.yaml",
        "--workspace",
        "runs",
        "--run-id",
        run,
        expected=expected,
    )
    return result.stdout + result.stderr if expected else result.stdout


def _payload(folder: Path, output: str, step: str) -> Path:
    data = json.loads(output)
    assert data["status"] == "succeeded"
    artifact = data["outputs"][step]["result"]
    return folder / "runs" / "artifacts" / str(artifact["path"]) / "payload"


def _assert_copy(root: Path, paths: tuple[str, ...]) -> None:
    files = {file.relative_to(root).as_posix(): file for file in root.rglob("*") if file.is_file()}
    assert files.keys() == set(paths)
    assert all(
        not file.is_symlink() and file.read_bytes() == _FILES[name] for name, file in files.items()
    )


def test_yaml_fetches_and_reuses_both_repositories(tmp_path: Path, hub: Hub) -> None:
    env = _environment(tmp_path, hub.endpoint)
    _pipeline(tmp_path, model=_fetch_step("model"), dataset=_fetch_step("dataset"))
    _call(tmp_path, env, "-m", "mivern_forge", "plan", "pipeline.yaml", "--workspace", "runs")
    assert hub.requests == []
    first = _run(tmp_path, env, "first")
    _assert_copy(_payload(tmp_path, first, "model"), _MODEL)
    _assert_copy(_payload(tmp_path, first, "dataset"), _REPOS["dataset"])
    output = json.loads(first)["outputs"]
    assert output["model"]["result"]["kind"] == "model"
    assert output["dataset"]["result"]["kind"] == "directory"
    assert len(hub.downloads) == len(_MODEL) + len(_REPOS["dataset"])
    assert hub.authenticated_requests == []
    logs = Workspace(tmp_path / "runs").logs("first")
    size = sum(len(_FILES[path]) for path in _MODEL)
    assert any(
        f"test/tiny-model at {_COMMIT} selected {len(_MODEL)} files and {size} bytes" in log.detail
        for log in logs
    )

    requests = hub.requests.copy()
    second = _run(tmp_path, env, "second")
    assert json.loads(second)["outputs"] == output
    assert hub.requests == requests


def test_python_fetches_and_round_trips_through_yaml(tmp_path: Path, hub: Hub) -> None:
    (tmp_path / "consume.py").write_text(_CONSUMER)
    (tmp_path / "python_pipeline.py").write_text(f"COMMIT = {_COMMIT!r}\n" + _ROUNDTRIP)
    _call(tmp_path, _environment(tmp_path, hub.endpoint), "python_pipeline.py")
    assert len(hub.downloads) == len(_MODEL) + len(_REPOS["dataset"])


def test_selection_ignores_other_cached_files(tmp_path: Path, hub: Hub) -> None:
    env = _environment(tmp_path, hub.endpoint)
    _pipeline(tmp_path, model=_fetch_step("model"))
    _run(tmp_path, env, "full")
    downloads = hub.downloads.copy()
    _pipeline(tmp_path, model=_fetch_step("model", include=["weights/"], exclude=["*.bin"]))
    output = _run(tmp_path, env, "selected")
    _assert_copy(_payload(tmp_path, output, "model"), ("weights/model.safetensors",))
    assert hub.downloads == downloads


@pytest.mark.parametrize(
    ("inputs", "message"),
    [
        ({"revision": "main"}, "full 40-character commit hash"),
        ({"revision": "v1.0"}, "full 40-character commit hash"),
        ({"revision": _COMMIT[:7]}, "full 40-character commit hash"),
        ({"repo_id": "https://hub.example/test/tiny-model"}, "repository name or namespace/name"),
        ({"repo_id": "test/invalid..name"}, "repository name or namespace/name"),
        ({"include": ["../outside"]}, "Hub include must contain"),
        ({"exclude": [""]}, "Hub exclude must contain"),
        ({"include": "/weights/*"}, "valid list"),
    ],
)
def test_invalid_inputs_fail_at_plan(
    tmp_path: Path, hub: Hub, inputs: dict[str, object], message: str
) -> None:
    _pipeline(tmp_path, model=_fetch_step("model", **inputs))
    result = _call(
        tmp_path,
        _environment(tmp_path, hub.endpoint),
        "-m",
        "mivern_forge",
        "plan",
        "pipeline.yaml",
        expected=1,
    )
    assert message in result.stderr
    assert not hub.requests


@pytest.mark.parametrize(
    ("inputs", "limits", "size", "message"),
    [
        ({"include": ["missing*"]}, None, None, "No Hub files matched"),
        ({"include": []}, None, None, "No Hub files matched"),
        ({}, {"max_files": 2}, None, "raise limits.max_files"),
        ({}, {"max_bytes": 4}, None, "raise limits.max_bytes"),
        ({}, None, 512 * 1024**2 + 1, "raise limits.max_bytes"),
    ],
)
def test_preflight_refuses_before_download(
    tmp_path: Path,
    hub: Hub,
    inputs: dict[str, object],
    limits: dict[str, int] | None,
    size: int | None,
    message: str,
) -> None:
    if size is not None:
        hub.sizes["weights/model.safetensors"] = size
    step = _fetch_step("model", **inputs)
    if limits is not None:
        step["limits"] = limits
    _pipeline(tmp_path, model=step)
    error = _run(tmp_path, _environment(tmp_path, hub.endpoint), "refused", expected=1)
    assert message in error
    if not inputs:
        selected_bytes = sum(hub.sizes.get(path, len(_FILES[path])) for path in _MODEL)
        assert f"4 files and {selected_bytes} bytes" in error
    # The list of files is enough to refuse. A dry run of the client asks for each file.
    assert [method for method, _ in hub.requests] == ["GET"]


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        ("RepoNotFound", "repository was not found or is private"),
        ("GatedRepo", "repository is gated"),
        ("RevisionNotFound", "revision was not found"),
        ("offline", "Unset HF_HUB_OFFLINE"),
    ],
)
def test_hub_failures_are_actionable_without_request_details(
    tmp_path: Path,
    hub: Hub,
    failure: str,
    message: str,
) -> None:
    env = _environment(tmp_path, hub.endpoint)
    if failure == "offline":
        env["HF_HUB_OFFLINE"] = "1"
    else:
        hub.error_code = failure
    _pipeline(tmp_path, model=_fetch_step("model") | {"compute": {"cpu": 1}})
    error = _run(tmp_path, env, "refused", expected=1)
    assert message in error
    for log in (tmp_path / "runs").rglob("log.txt"):
        error += log.read_text()
    assert _SIGNED not in error and _ERROR_HEADER not in error
    assert not hub.downloads


def test_cooperative_cancel_between_preflight_and_download(tmp_path: Path, hub: Hub) -> None:
    script = f"""\
from pathlib import Path

from mivern_forge.adapters.base import task_context
from mivern_forge.adapters.hub import HubAdapter
from mivern_forge.pipeline.operations import TaskContext
from mivern_forge.pipeline.runner import PipelineCancelled

messages = []
def check_cancelled():
    if messages:
        raise PipelineCancelled("Cancelled after preflight")

context = TaskContext(Path.cwd(), {{}}, {{}}, {{}}, {{}}, messages.append, check_cancelled)
with task_context(context):
    try:
        HubAdapter().fetch_model("test/tiny-model", {_COMMIT!r})
    except PipelineCancelled:
        pass
    else:
        raise AssertionError("Expected cancellation before download")
"""
    _call(tmp_path, _environment(tmp_path, hub.endpoint), "-c", script)
    assert hub.requests
    assert not hub.downloads


@pytest.mark.parametrize(
    ("kind", "message"),
    [
        ("ProxyError", "Check your network connection"),
        ("RuntimeError", "Hub transfer failed with RuntimeError"),
        ("disk_full", "No disk space is left for Hub files"),
    ],
)
def test_connection_failure_keeps_a_safe_cause(
    tmp_path: Path,
    hub: Hub,
    kind: str,
    message: str,
) -> None:
    _pipeline(tmp_path, model=_fetch_step("model"))
    script = f"""\
import errno
import traceback
from httpx2 import Client, MockTransport, ProxyError
from huggingface_hub import set_client_factory
from mivern_forge.config import load_pipeline

def disk_full(url):
    return OSError(errno.ENOSPC, url)

def disconnected(request):
    import logging
    logging.getLogger("huggingface_hub.utils._http").warning({_SIGNED!r})
    raise {kind}({_SIGNED!r})
set_client_factory(lambda: Client(transport=MockTransport(disconnected)))
try:
    load_pipeline("pipeline.yaml").run("runs")
except ValueError as error:
    assert isinstance(error.__cause__, RuntimeError)
    assert {"OSError" if kind == "disk_full" else kind!r} in str(error.__cause__)
    traceback.print_exc()
    raise SystemExit(1)
"""
    result = _call(tmp_path, _environment(tmp_path, hub.endpoint), "-c", script, expected=1)
    assert message in result.stderr
    assert _SIGNED not in result.stderr


def test_saved_files_and_output_hold_no_token_and_no_signed_address(
    tmp_path: Path, hub: Hub
) -> None:
    hub.signed = True
    env = _environment(tmp_path, hub.endpoint) | {"HF_TOKEN": _TOKEN}
    del env["HF_HUB_DISABLE_IMPLICIT_TOKEN"]
    _pipeline(tmp_path, model=_fetch_step("model", include=["config.json"]) | {"compute": {}})
    result = _call(
        tmp_path,
        env,
        *("-m", "mivern_forge", "run", "pipeline.yaml", "--workspace", "runs", "--run-id", "one"),
    )
    assert hub.broken == ["config.json"]
    assert hub.authenticated_requests
    saved = [file.read_bytes() for file in (tmp_path / "runs").rglob("*") if file.is_file()]
    for text in (_TOKEN, _SIGNATURE):
        assert text not in result.stdout + result.stderr
        assert not any(text.encode() in content for content in saved)


def test_wait_for_the_rate_limit_is_visible(tmp_path: Path, hub: Hub) -> None:
    hub.rate_limited = 1
    _pipeline(tmp_path, model=_fetch_step("model", include=["config.json"]))
    result = _call(
        tmp_path,
        _environment(tmp_path, hub.endpoint),
        *("-m", "mivern_forge", "run", "pipeline.yaml", "--workspace", "runs", "--run-id", "one"),
    )
    assert "Rate limited. Waiting" in result.stderr


def _response_error(kind: type[HfHubHTTPError], status: int) -> HfHubHTTPError:
    return kind(_SIGNED, response=Response(status, request=Request("GET", _SIGNED)))


def _wrapped(cause: Exception) -> Exception:
    """The client reports a lost connection during a download this way."""
    error = LocalEntryNotFoundError(_SIGNED)
    error.__cause__ = cause
    return error


@pytest.mark.parametrize(
    ("error", "remote", "advice"),
    [
        (_response_error(GatedRepoError, 403), False, "sign in on this machine"),
        (_response_error(GatedRepoError, 403), True, "remove compute from this step"),
        (_response_error(RepositoryNotFoundError, 401), False, "sign in on this machine"),
        (_response_error(RepositoryNotFoundError, 401), True, "remove compute from this step"),
        (_response_error(DisabledRepoError, 403), False, "has disabled this repository"),
        (_response_error(HfHubHTTPError, 402), False, "allowance of this account is used up"),
        (_response_error(HfHubHTTPError, 401), False, "refused the token"),
        (_response_error(HfHubHTTPError, 403), False, "Check the permissions of your token"),
        (_response_error(HfHubHTTPError, 403), True, "remove compute from this step"),
        (_response_error(HfHubHTTPError, 429), False, "rate limit reached"),
        (_response_error(HfHubHTTPError, 503), False, "failed with status 503"),
        (PermissionError(_SIGNED), False, "Hub transfer failed with PermissionError"),
        (PermissionError(errno.EACCES, _SIGNED), False, "Check the permissions of HF_HOME"),
        (OSError(errno.EROFS, _SIGNED), False, "Check the permissions of HF_HOME"),
        (OSError(errno.ENOSPC, _SIGNED), False, "No disk space is left"),
        (OSError(_SIGNED), False, "Hub transfer failed with OSError"),
        (ConnectionResetError(_SIGNED), False, "Cannot reach the Hub"),
        (_wrapped(ConnectError(_SIGNED)), False, "Cannot reach the Hub"),
        (_wrapped(_response_error(HfHubHTTPError, 429)), False, "rate limit reached"),
    ],
)
def test_each_failure_has_its_own_advice(error: Exception, remote: bool, advice: str) -> None:
    with pytest.raises(ValueError, match=advice) as caught, _hub_request(remote=remote):
        raise error
    shown = "".join(traceback.format_exception(caught.value.__cause__))
    assert _SIGNED not in str(caught.value) + shown


def test_a_fetch_that_ends_does_not_uncover_the_addresses_of_another(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    with _hub_request(remote=False):
        with _hub_request(remote=False):
            pass
        for name in _HUB_LOGGERS:
            logging.getLogger(name).warning("Error while downloading from %s", _SIGNED)
            logging.getLogger(name).warning("Waiting 3s")
    assert [record.getMessage() for record in caplog.records] == ["Waiting 3s"] * len(_HUB_LOGGERS)


def test_debug_logs_hold_no_signed_address(tmp_path: Path, hub: Hub) -> None:
    hub.signed = True
    script = f"""\
import logging
logging.basicConfig(level=logging.DEBUG)
from pathlib import Path
from mivern_forge.adapters.base import task_context
from mivern_forge.adapters.hub import HubAdapter
from mivern_forge.pipeline.operations import TaskContext

context = TaskContext(Path.cwd(), {{}}, {{}}, {{}}, {{}}, print, lambda: None)
with task_context(context):
    HubAdapter().fetch_model("test/tiny-model", {_COMMIT!r}, include=["config.json"])
"""
    result = _call(tmp_path, _environment(tmp_path, hub.endpoint), "-c", script)
    assert hub.broken == ["config.json"]
    assert "httpcore2" in result.stderr and _SIGNATURE not in result.stderr


def test_hidden_checksums_are_no_damaged_cache(tmp_path: Path, hub: Hub) -> None:
    env = _environment(tmp_path, hub.endpoint)
    _pipeline(tmp_path, model=_fetch_step("model") | {"cache": "never"})
    _run(tmp_path, env, "first")
    hub.hidden_checksums = True
    error = _run(tmp_path, env, "signed-out", expected=1)
    assert "Hub repository is gated. Request access to it, then sign in" in error
    assert "hf cache rm" not in error


def test_the_example_plans_without_the_hub(tmp_path: Path) -> None:
    example = Path(__file__).parents[1] / "examples/how-to/fetch-from-the-hub/fetch.yaml"
    env = _environment(tmp_path, "http://127.0.0.1:1")
    _call(tmp_path, env, "-m", "mivern_forge", "plan", str(example), "--workspace", "runs")


@pytest.mark.parametrize("file", ["config.json", "weights/model.safetensors"])
def test_verification_refuses_damaged_git_and_lfs_cache(
    tmp_path: Path,
    hub: Hub,
    file: str,
) -> None:
    env = _environment(tmp_path, hub.endpoint)
    step = _fetch_step("model", include=[file])
    step["cache"] = "never"
    _pipeline(tmp_path, model=step)
    _run(tmp_path, env, "first")
    (snapshot,) = (tmp_path / "hf" / "hub").glob(f"models--*/snapshots/{_COMMIT}")
    (snapshot / file).write_bytes(b"X" * len(_FILES[file]))
    downloads = hub.downloads.copy()
    error = _run(tmp_path, env, "damaged", expected=1)
    assert f"{file!r}. Checksum mismatch" in error
    assert "hf cache rm model/test/tiny-model" in error
    assert hub.downloads == downloads


def test_incomplete_file_list_in_the_cache_is_no_success(tmp_path: Path, hub: Hub) -> None:
    env = _environment(tmp_path, hub.endpoint)
    _pipeline(tmp_path, model=_fetch_step("model") | {"cache": "never"})
    _run(tmp_path, env, "first")
    (listing,) = (tmp_path / "hf" / "hub").glob(f"models--*/trees/{_COMMIT}.json")
    (snapshot,) = (tmp_path / "hf" / "hub").glob(f"models--*/snapshots/{_COMMIT}")
    content = json.loads(listing.read_text())
    del content["files"]["weights/skip.bin"]
    listing.write_text(json.dumps(content))
    (snapshot / "weights/skip.bin").unlink()
    error = _run(tmp_path, env, "damaged", expected=1)
    assert "'weights/skip.bin'. The Hub client did not download it. Try again" in error


_REMOTE_COMMAND = (
    str(Path(__file__).with_name("remote_forge.py")),
    "run",
    "pipeline.yaml",
    "--workspace",
    "runs",
    "--profile",
    "profile.yaml",
    "--allow-modal",
    "--run-id",
)


@pytest.fixture
def remote_env(tmp_path: Path, hub: Hub) -> Iterator[dict[str, str]]:
    """Give workers of the fake provider the stand-in Hub and a cache of their own."""
    from remote_fakes import FakeProvider

    providers = tmp_path / "providers"
    (tmp_path / "consume.py").write_text(_CONSUMER)
    (tmp_path / "profile.yaml").write_text(
        yaml.safe_dump(
            {
                "provider": "modal",
                "volume": "data",
                "image": f"registry.example/hub@sha256:{'a' * 64}",
                "max_queue_time": 60,
            }
        )
    )
    provider = FakeProvider(providers / "data")
    provider.change(
        environment={
            "HF_ENDPOINT": hub.endpoint,
            "HF_HOME": str(tmp_path / "worker-cache"),
            "HF_HUB_DISABLE_PROGRESS_BARS": "1",
            "HF_HUB_DISABLE_TELEMETRY": "1",
            "HF_TOKEN": _TOKEN,
        }
    )
    try:
        yield _environment(tmp_path, hub.endpoint) | {"FORGE_PROVIDERS": str(providers)}
    finally:
        provider.close()


def test_remote_worker_uses_limits_and_supplies_model_to_next_step(
    tmp_path: Path, hub: Hub, remote_env: dict[str, str]
) -> None:
    model = _fetch_step("model", include=["weights/model.safetensors"])
    model["compute"] = {"cpu": 1, "max_duration": "90s"}
    consume: dict[str, object] = {
        "operation": {"python": "./consume.py:read_model"},
        "inputs": {"model": "step://model/result"},
    }
    _pipeline(tmp_path, model=model | {"limits": {"max_bytes": 4}}, consume=consume)
    result = _call(tmp_path, remote_env, *_REMOTE_COMMAND, "refused", expected=1)
    assert "raise limits.max_bytes" in result.stderr
    assert hub.downloads == []

    _pipeline(tmp_path, model=model, consume=consume)
    result = _call(tmp_path, remote_env, *_REMOTE_COMMAND, "remote")
    output = _payload(tmp_path, result.stdout, "consume") / "value.json"
    assert json.loads(output.read_text()) == "fake weights"
    assert len(hub.downloads) == 1
    assert not hub.authenticated_requests
    assert any((tmp_path / "worker-cache").glob("hub/models--*"))


def test_two_remote_fetches_run_at_the_same_time_and_feed_one_step(
    tmp_path: Path, hub: Hub, remote_env: dict[str, str]
) -> None:
    hub.overlap = {"model": Event(), "dataset": Event()}
    compute = {"compute": {"cpu": 1, "max_duration": "90s"}}
    _pipeline(
        tmp_path,
        concurrency=2,
        model=_fetch_step("model") | compute,
        dataset=_fetch_step("dataset") | compute,
        both={
            "operation": {"python": "./consume.py:read_both"},
            "inputs": {"model": "step://model/result", "dataset": "step://dataset/result"},
            **compute,
        },
        shown={
            "operation": {"python": "./consume.py:show"},
            "inputs": {"text": "step://both/result"},
        },
    )
    result = _call(tmp_path, remote_env, *_REMOTE_COMMAND, "remote")
    output = _payload(tmp_path, result.stdout, "shown") / "value.json"
    assert json.loads(output.read_text()) == "fake weightsvalue\n42\n"


def test_import_is_lazy_and_missing_extra_has_install_hint(tmp_path: Path) -> None:
    script = f"""\
import importlib.abc
import sys

class NoHub(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] == "huggingface_hub":
            raise ModuleNotFoundError(fullname, name=fullname)

sys.meta_path.insert(0, NoHub())
from mivern_forge import Pipeline, Step
from mivern_forge.adapters.hub import HubAdapter

step = Step("fetch", HubAdapter().fetch_model, inputs={{"repo_id": "test/tiny-model", "revision": "{_COMMIT}"}})
try:
    Pipeline("missing-hub", [step]).plan("runs")
except ValueError as error:
    assert "Install the hub extra" in str(error)
else:
    raise AssertionError("Planning should require the Hub extra")
"""
    _call(tmp_path, _environment(tmp_path, "http://127.0.0.1:1"), "-c", script)


@pytest.mark.skipif(os.getenv("MIVERN_FORGE_LIVE_HUB") != "1", reason="opt in to the public Hub")
def test_live_pinned_tiny_model(tmp_path: Path) -> None:
    model = _fetch_step(
        "model",
        repo_id="hf-internal-testing/tiny-random-bert",
        revision="f171d7baecaf37b5da5a3616d8833b9969753535",
        include=["config.json", "pytorch_model.bin"],
    )
    model["limits"] = {"max_bytes": 10_000_000, "max_files": 2}
    _pipeline(tmp_path, model=model)
    output = _run(tmp_path, _environment(tmp_path, "https://huggingface.co"), "live")
    payload = _payload(tmp_path, output, "model")
    assert {file.name for file in payload.iterdir()} == {"config.json", "pytorch_model.bin"}


_RELEASE_TRAINER = """
from shutil import copytree

from mivern_forge import DirectoryExport
from mivern_forge.adapters.base import ModelExport, current_task_context

def train(base: ModelExport, dataset: DirectoryExport) -> ModelExport:
    assert (dataset.path / "data/train.csv").is_file()
    path = current_task_context().workdir / "model"
    copytree(base.path, path)
    return ModelExport(path)

def combine(base: ModelExport, alternate: ModelExport) -> ModelExport:
    assert (alternate.path / "config.json").is_file()
    path = current_task_context().workdir / "model"
    copytree(base.path, path)
    return ModelExport(path)
"""


def _release(
    folder: Path, env: dict[str, str], *, expected: int = 0
) -> subprocess.CompletedProcess[str]:
    return _call(
        folder,
        env,
        "-m",
        "mivern_forge",
        "release",
        "second",
        "--model",
        "train",
        "--card",
        "card.md",
        "--workspace",
        "runs",
        expected=expected,
    )


def test_release_reads_pinned_cards_through_reused_lineage(tmp_path: Path, hub: Hub) -> None:
    env = _environment(tmp_path, hub.endpoint)
    (tmp_path / "train.py").write_text(_RELEASE_TRAINER)
    card = tmp_path / "card.md"
    card.write_text("---\nlicense: apache-2.0\n---\n# Release\n")
    _pipeline(
        tmp_path,
        base=_fetch_step("model"),
        data=_fetch_step("dataset"),
        train={
            "operation": {"python": "./train.py:train"},
            "inputs": {"base": "step://base/result", "dataset": "step://data/result"},
            "replay_safe": True,
            "cache": "reuse",
        },
    )
    _run(tmp_path, env, "first")
    _run(tmp_path, env, "second")
    workspace = Workspace(tmp_path / "runs")
    reused = workspace.run("second").steps["train"].result
    assert reused is not None and reused.origin_id is not None
    hub.pinned_cards["test/tiny-model"] = {
        "license": "other",
        "license_name": "research",
        "license_link": "https://example.com/terms",
    }
    hub.requests.clear()
    _release(tmp_path, env)
    [release] = workspace.releases()
    assert hub.requests == [
        ("GET", f"/api/datasets/test/tiny-data/revision/{_COMMIT}"),
        ("GET", f"/api/models/test/tiny-model/revision/{_COMMIT}"),
    ]
    assert not hub.authenticated_requests
    assert {finding.rule for finding in release.body.findings} == {
        "licence-unknown",
        "licence-differs",
        "licence-restricted",
    }
    readme = (tmp_path / "runs" / "releases" / release.id / "README.md").read_text()
    assert f"Base model `test/tiny-model` at `{_COMMIT}`" in readme
    assert f"Dataset `test/tiny-data` at `{_COMMIT}`" in readme
    front = yaml.safe_load(readme.split("---")[1])
    assert front["base_model"] == "test/tiny-model"
    assert front["datasets"] == ["test/tiny-data"]

    card.write_text("---\nlicense: apache-2.0\nbase_model: test/wrong\n---\n")
    assert "contradicts the run" in _release(tmp_path, env, expected=1).stderr
    card.write_text("---\nlicense: apache-2.0\n---\n")
    hub.refuse_card = "test/tiny-data"
    error = _release(tmp_path, env, expected=1).stderr
    assert f"Cannot read the card for dataset test/tiny-data at {_COMMIT}" in error
    assert workspace.releases() == (release,)


def test_release_requires_card_base_model_when_two_hub_models_are_upstream(
    tmp_path: Path, hub: Hub
) -> None:
    env = _environment(tmp_path, hub.endpoint)
    (tmp_path / "train.py").write_text(_RELEASE_TRAINER)
    card = tmp_path / "card.md"
    card.write_text("---\nlicense: apache-2.0\n---\n")
    _pipeline(
        tmp_path,
        base=_fetch_step("model"),
        alt=_fetch_step("model", repo_id="test/alternate-model"),
        train={
            "operation": {"python": "./train.py:combine"},
            "inputs": {"base": "step://base/result", "alternate": "step://alt/result"},
        },
    )
    _run(tmp_path, env, "second")
    hub.pinned_cards.update(
        {
            "test/tiny-model": {"license": "apache-2.0"},
            "test/alternate-model": {"license": "cc-by-nc-4.0"},
        }
    )
    assert "several Hub models" in _release(tmp_path, env, expected=1).stderr
    card.write_text("---\nlicense: apache-2.0\nbase_model: test/tiny-model\n---\n")
    _release(tmp_path, env)
    [release] = Workspace(tmp_path / "runs").releases()
    assert [item.rule for item in release.body.findings] == ["licence-restricted"]
    assert "test/alternate-model" in release.body.findings[0].message


def test_dataset_release_checks_all_licences_of_a_hub_source(tmp_path: Path, hub: Hub) -> None:
    env = _environment(tmp_path, hub.endpoint)
    _pipeline(tmp_path, data=_fetch_step("dataset"))
    _run(tmp_path, env, "first")
    hub.pinned_cards["test/tiny-data"] = {"license": ["apache-2.0", "cc-by-nd-4.0"]}
    (tmp_path / "card.md").write_text("---\nlicense: apache-2.0\n---\n")
    _call(
        tmp_path,
        env,
        "-m",
        "mivern_forge",
        "release",
        "first",
        "--dataset",
        "data",
        "--card",
        "card.md",
        "--workspace",
        "runs",
    )
    [release] = Workspace(tmp_path / "runs").releases()
    assert [item.rule for item in release.body.findings] == ["licence-restricted"]
    assert "cc-by-nd-4.0" in release.body.findings[0].message
    text = (tmp_path / "runs" / "releases" / release.id / "README.md").read_text()
    assert f"Source dataset `test/tiny-data` at `{_COMMIT}`" in text


def test_direct_hub_model_and_licence_finding_identity(tmp_path: Path, hub: Hub) -> None:
    env = _environment(tmp_path, hub.endpoint)
    _pipeline(tmp_path, train=_fetch_step("model"))
    _run(tmp_path, env, "second")
    (tmp_path / "card.md").write_text("---\nlicense: APACHE-2.0\n---\n")
    hub.pinned_cards["test/tiny-model"] = {"license": "apache-2.0"}
    _release(tmp_path, env)
    workspace = Workspace(tmp_path / "runs")
    [equal] = workspace.releases()
    path = tmp_path / "runs" / "releases" / equal.id / "README.md"
    assert "Base model `test/tiny-model`" in path.read_text()
    assert 'base_model: "test/tiny-model"' in path.read_text()
    assert equal.body.findings == ()

    hub.card_revision = "f" * 40
    assert "returned another revision" in _release(tmp_path, env, expected=1).stderr
    hub.card_revision = _COMMIT
    hub.pinned_cards["test/tiny-model"] = {"license": {"unrecognized": "shape"}}
    _release(tmp_path, env)
    [bad] = [item for item in workspace.releases() if item.id != equal.id]
    assert [item.rule for item in bad.body.findings] == ["licence-unknown"]

    hub.pinned_cards["test/tiny-model"] = {"license": "CC-BY-NC-4.0"}
    _release(tmp_path, env)
    [restricted] = [item for item in workspace.releases() if item.id not in {equal.id, bad.id}]
    assert {item.rule for item in restricted.body.findings} == {
        "licence-restricted",
        "licence-differs",
    }
    assert any("CC-BY-NC-4.0" in item.message for item in restricted.body.findings)


def test_model_release_preserves_front_matter_text_and_user_datasets(
    tmp_path: Path, hub: Hub
) -> None:
    env = _environment(tmp_path, hub.endpoint)
    (tmp_path / "train.py").write_text(_RELEASE_TRAINER)
    _pipeline(
        tmp_path,
        base=_fetch_step("model"),
        data=_fetch_step("dataset"),
        train={
            "operation": {"python": "./train.py:train"},
            "inputs": {"base": "step://base/result", "dataset": "step://data/result"},
        },
    )
    _run(tmp_path, env, "second")
    hub.pinned_cards.update(
        {
            "test/tiny-model": {"license": "apache-2.0"},
            "test/tiny-data": {"license": "unknown"},
        }
    )
    prefix = (
        b"\r\n---\r\n# Keep this comment\r\n"
        b"license: other\r\nlicense_name: Custom\r\n"
        b"language: [en, no]\r\nversion: 1.10\r\nclock: 12:30:45\r\ndate: 2025-01-01\r\n"
        b"notes: |\r\n  before\r\n  ---\r\n  after\r\n"
        b"base_model: [test/tiny-model] # Already right\r\n"
    )
    (tmp_path / "card.md").write_bytes(
        prefix + b"datasets: [test/personal] # Mine\r\n---\r\n# Card\r\n"
    )
    _release(tmp_path, env)
    [bundle] = Workspace(tmp_path / "runs").releases()
    readme = (tmp_path / "runs" / "releases" / bundle.id / "README.md").read_bytes()
    assert readme.startswith(prefix)
    assert b'datasets: ["test/personal", "test/tiny-data"] # Mine\r\n' in readme
    assert {finding.rule for finding in bundle.body.findings} == {
        "licence-missing",
        "licence-unknown",
        "licence-differs",
    }
    finding = next(item for item in bundle.body.findings if item.rule == "licence-unknown")
    assert "test/tiny-data" in finding.message
    hub.pinned_cards["test/tiny-data"] = {
        "license": "unknown",
        "license_link": "https://example.org/changed",
    }
    _release(tmp_path, env)
    [changed] = [item for item in Workspace(tmp_path / "runs").releases() if item.id != bundle.id]
    newer = next(item for item in changed.body.findings if item.rule == "licence-unknown")
    assert newer.id != finding.id
