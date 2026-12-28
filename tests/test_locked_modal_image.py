"""Plan real uv locks and run locked images against Forge's offline Modal stand-in."""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import replace
from pathlib import Path
from threading import Event
from typing import BinaryIO

import pytest
from test_carry_entry import _code
from test_remote_steps import Forge, Project, remote
from test_remote_steps import forge as forge
from test_remote_steps import project as project

from mivern_forge import Compute, LockedImage, Pipeline, Step, Workspace
from mivern_forge.compute import locked_image, modal_image, targets
from mivern_forge.compute.locked_image import LockedBuild, resolve_locked_image
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.remote import Note, ProviderRefused, RemoteJob, RemoteTarget, SaveId
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.state import StateStore

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/how-to/locked-modal-image"
IMAGE = {"project": ".", "python": "3.12"}
IMAGE_ID = "im-locked"
RUN = remote("double", inputs={"value": 3}, cache="reuse", replay_safe=True)


def _copy(folder: Path) -> None:
    for name in ("uv.lock", "pyproject.toml"):
        shutil.copyfile(EXAMPLE / name, folder / name)


def _resolve(folder: Path, **settings: str) -> LockedBuild:
    return resolve_locked_image(
        LockedImage.model_validate(IMAGE | settings), folder, repository=None
    )


@pytest.mark.parametrize("python", ["3.11", "3.12", "3.13", "3.14"])
def test_wheels_for_each_supported_python(python: str) -> None:
    build = _resolve(EXAMPLE, python=python)
    content = tomllib.loads(build.pylock)
    suffix = python.replace(".", "")
    core = next(entry for entry in content["packages"] if entry["name"] == "pydantic-core")
    (wheel,) = core["wheels"]
    assert f"-cp{suffix}-cp{suffix}-manylinux" in wheel["url"]
    assert "manylinux_2_17_x86_64" in wheel["url"]
    assert len(content["packages"]) == 6
    assert all(set(entry) == {"name", "version", "wheels"} for entry in content["packages"])
    assert re.fullmatch(r"locked:[a-f0-9]{64}", build.identity.key)


def test_ignored_edits_and_changed_wheel(tmp_path: Path) -> None:
    _copy(tmp_path)
    before = _resolve(tmp_path)
    pyproject = tmp_path / "pyproject.toml"
    lock = tmp_path / "uv.lock"
    pyproject.write_text(pyproject.read_text() + "\n# A comment.\n")
    assert _resolve(tmp_path).identity == before.identity
    pyproject.write_text(pyproject.read_text().replace("pyyaml==6.0.5", "pyyaml==6.0.3"))
    assert _resolve(tmp_path).stale
    old_hash = before.identity.wheels[0].sha256
    lock.write_text(lock.read_text().replace(old_hash, "a" * 64))
    assert _resolve(tmp_path).identity != before.identity
    assert _resolve(tmp_path, python="3.13").identity != before.identity


@pytest.mark.parametrize("selected_wheel", [True, False])
def test_logins_do_not_reach_plan_state_log_or_build(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, selected_wheel: bool
) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    project.pipeline(fit=RUN)
    secret = "fake-login-private-083"
    config = project.root / "pyproject.toml"
    config.write_text(
        config.read_text()
        + f'\n[tool.pytest.ini_options]\nexample = "https://u:{secret}@db.invalid"\n'
    )
    lock = project.root / "uv.lock"
    target = "files.pythonhosted.org" if selected_wheel else "pypi.org"
    lock.write_text(lock.read_text().replace(f"https://{target}", f"https://u:{secret}@{target}"))
    commands: list[str] = []

    def process(
        request: bytes, log: Path, deadline: float, check: Callable[[], None]
    ) -> dict[str, str]:
        commands.append(request.decode())
        return {"state": "built", "image": IMAGE_ID}

    monkeypatch.setattr(modal_image, "_process", process)

    def build(image: LockedBuild, log: Path, check: Callable[[], None]) -> str:
        return modal_image.build_in_process(image, log, check, environment=None)

    _target(project, monkeypatch, build)
    code = 1 if selected_wheel else 0
    plan = forge(
        "plan",
        str(project.root / "x.yaml"),
        "--profile",
        str(project.root / "profile.yaml"),
        code=code,
    )
    run = forge.run(code=code)
    assert secret not in plan + run
    if selected_wheel:
        assert "Remove the login from the wheel URL for" in plan and not commands
        assert not project.workspace.exists()
    else:
        assert len(commands) == 1 and secret not in commands[0]
        assert "uses 6 locked packages" in plan.lower()
        assert secret not in forge("show", "one", "--json", "--workspace", str(project.workspace))
        for path in project.workspace.rglob("*"):
            if path.is_file():
                assert secret.encode() not in path.read_bytes()


def test_missing_tools_and_wrong_python(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _copy(tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr(locked_image, "find_spec", lambda name: None)
        with pytest.raises(ValueError, match=r"Install mivern-forge\[modal\]"):
            _resolve(tmp_path)
    with monkeypatch.context() as patch:
        patch.setenv("PATH", "")
        with pytest.raises(ValueError, match="Install uv"):
            _resolve(tmp_path)
    reference = tmp_path / "pyproject.toml"
    reference.write_text(reference.read_text().replace(">=3.11", ">=3.14"))
    with pytest.raises(ValueError, match="image.python.*requires-python"):
        _resolve(tmp_path)


def test_image_override_and_unsupported_targets(project: Project, forge: Forge) -> None:
    _copy(project.root)
    project.pipeline(fit=RUN | {"compute": {"max_duration": 60, "image": IMAGE}})
    pipeline = load_pipeline(project.root / "x.yaml")
    with pytest.raises(ValueError, match="remove the step image for local compute"):
        pipeline.plan(project.workspace)
    project.profile(image={"project": "missing", "python": "3.11"})
    status = forge(
        "plan", str(project.root / "x.yaml"), "--profile", str(project.root / "profile.yaml")
    )
    assert "Uses 6 locked packages on Python 3.12" in status
    (project.root / "profile.yaml").write_text(
        "provider: vast\nimage: {project: ., python: '3.12'}\n"
    )
    with pytest.raises(ValueError, match="Use a digest-pinned registry image for Vast.ai"):
        from mivern_forge.compute.profile import load_profile

        load_profile(project.root / "profile.yaml")


def _target(
    project: Project,
    monkeypatch: pytest.MonkeyPatch,
    build: Callable[[LockedBuild, Path, Callable[[], None]], str],
) -> None:
    def open_profile(profile: ModalProfile) -> RemoteTarget:
        return replace(project.open_profile(profile), build_image=build)

    monkeypatch.setattr(targets, "open_profile", open_profile)


def test_one_build_for_parts_and_steps_and_none_for_reuse(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    project.pipeline(
        concurrency=4,
        parts=remote("double", each={"value": [1, 2, 3]}, cache="reuse", replay_safe=True),
        fit=RUN | {"inputs": {"value": 4}},
    )
    calls: list[str] = []
    another_waits = Event()
    event = StateStore.event
    submit = project.provider.submit

    def observe(
        state: StateStore,
        run_id: str,
        step: str | None,
        kind: str,
        detail: str = "",
        *,
        attempt_id: str | None = None,
    ) -> None:
        event(state, run_id, step, kind, detail, attempt_id=attempt_id)
        if kind == "image-waiting" and step is not None and step.startswith("parts:"):
            another_waits.set()

    def submit_with_image(job: RemoteJob, save_id: SaveId, note: Note) -> None:
        submit(job, save_id, note)
        assert job.image_id == IMAGE_ID
        save_id(modal_image.IMAGE_KIND, job.image_id)

    monkeypatch.setattr(StateStore, "event", observe)
    monkeypatch.setattr(project.provider, "submit", submit_with_image)

    def status(*args: str) -> str:
        return subprocess.check_output(
            [
                sys.executable,
                "-m",
                "mivern_forge",
                "status",
                "one",
                "--workspace",
                str(project.workspace),
                *args,
            ],
            text=True,
        )

    def build(image: LockedBuild, log: Path, check: Callable[[], None]) -> str:
        check()
        assert another_waits.wait(10)
        assert "waiting for Modal image" in status()
        assert any(
            name.startswith("parts:") for name in json.loads(status("--json"))["waiting_for_image"]
        )
        assert StateStore(project.workspace).waiting_for_images("one")
        assert not project.attempts("fit")
        assert not Workspace(project.workspace).run("one").steps["parts"].attempts
        calls.append(image.identity.key)
        return IMAGE_ID

    _target(project, monkeypatch, build)
    shown = forge.run()
    assert len(re.findall(r"parts\s+running\s+waiting for its Modal image", shown)) == 1
    assert not re.search(r"parts:\d+.*waiting for its Modal image", shown)
    assert "waiting for Modal image" not in status()
    assert "waiting_for_image" not in json.loads(status("--json"))
    assert f"modal-image  {IMAGE_ID}" in forge("show", "one", "--workspace", str(project.workspace))
    assert project.value("fit") == 8
    parts = Workspace(project.workspace).run("one").steps["parts"].parts
    assert parts is not None and parts.counts() == {"succeeded": 3}
    assert len(calls) == 1
    assert len(project.events("image-building")) == 1
    assert project.attempts()[0].request is not None
    forge.run("second")
    assert len(calls) == 1
    assert not project.attempts(run_id="second")
    assert len(list((project.workspace / "images").glob("*.json"))) == 1


@pytest.mark.parametrize("each", [False, True])
def test_build_failure_starts_no_attempt_and_is_remembered(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, each: bool
) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    step_input = {"each": {"value": [1, 2, 3]}} if each else {"inputs": {"value": 1}}
    project.pipeline(concurrency=3, fit=remote("double", replay_safe=True, **step_input))
    calls: list[str] = []

    def build(image: LockedBuild, log: Path, check: Callable[[], None]) -> str:
        calls.append(image.identity.key)
        raise ProviderRefused("Image build failed")

    _target(project, monkeypatch, build)
    assert "Image build failed" in forge.run(code=1)
    step = Workspace(project.workspace).run("one").steps["fit"]
    assert len(calls) == 1 and project.jobs() == 0 and not step.attempts
    assert (step.parts is not None) == each
    assert step.parts is None or all(not part.attempts for part in step.parts.records.values())
    logs = f"forge logs one --workspace {project.workspace}"
    assert logs in forge("show", "one", "--workspace", str(project.workspace))
    assert "Image build failed" in forge(*logs.split()[1:])


@pytest.mark.parametrize("cancelled", [True, False])
def test_worker_stops_at_cancellation_or_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    log = tmp_path / "build.log"
    child = tmp_path / "child.py"
    child.write_text(
        "import os, sys, time\nprint(os.getpid(), file=sys.stderr, flush=True)\ntime.sleep(30)"
    )

    def spawn(
        command: tuple[str, ...],
        *,
        stdin: BinaryIO,
        stdout: BinaryIO,
        stderr: BinaryIO,
        env: Mapping[str, str],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        return launch(
            (command[0], str(child)),
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            env=env,
            start_new_session=start_new_session,
        )

    launch = subprocess.Popen
    monkeypatch.setattr(subprocess, "Popen", spawn)

    def check() -> None:
        if cancelled and log.read_bytes():
            raise KeyboardInterrupt

    if cancelled:
        with pytest.raises(KeyboardInterrupt):
            modal_image._process(b"{}", log, time.monotonic() + 10, check)
    else:
        with pytest.raises(ProviderRefused, match="took more than an hour"):
            modal_image._process(b"{}", log, time.monotonic() + 1, check)
    with pytest.raises(ProcessLookupError):
        os.kill(int(log.read_text()), 0)


def test_private_index_error_includes_build_log_and_id(tmp_path: Path) -> None:
    log = tmp_path / "build.log"
    log.write_text("uv could not fetch the wheel. 401 Unauthorized\n")
    details = modal_image._failure(log, IMAGE_ID)
    assert "public indexes" in details
    assert f"modal image logs {IMAGE_ID}" in details
    assert str(log) in details


@pytest.mark.parametrize(
    ("line", "private"),
    [
        ("HTTP status client error (401 Unauthorized)", True),
        ("401 Client Error: Unauthorized", True),
        ("Downloading x (401.2MiB)", False),
    ],
)
def test_private_index_diagnostic_requires_an_authentication_error(
    tmp_path: Path, line: str, private: bool
) -> None:
    log = tmp_path / "build.log"
    log.write_text(line)
    assert ("public indexes" in modal_image._failure(log)) is private


def test_build_failure_gives_advice_only_for_its_cause(tmp_path: Path) -> None:
    log = tmp_path / "build.log"
    log.write_text("No space left on device\nNo space left on device\n")
    first, *lines = modal_image._failure(log).splitlines()
    assert "hash" not in first and lines == ["No space left on device"]
    log.write_text("Hash mismatch for pydantic\n")
    assert "A wheel does not match its hash" in modal_image._failure(log)


def test_packages_in_explain(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    project.pipeline(fit=RUN)
    _target(project, monkeypatch, lambda build, log, check: IMAGE_ID)
    forge.run()
    lock = project.root / "uv.lock"
    build = _resolve(project.root)
    chosen = build.identity.wheels[0]
    lock.write_text(lock.read_text().replace(chosen.sha256, "f" * 64))
    forge.run("second")
    explanation = forge(
        "explain",
        "second",
        "fit",
        "--against",
        "one",
        "--workspace",
        str(project.workspace),
        "--json",
    )
    assert json.loads(explanation)["packages"] == [
        {"name": f"{chosen.name} wheel", "before": chosen.sha256, "after": "f" * 64}
    ]

    lock.write_text(lock.read_text().replace("6.0.5", "6.0.6"))
    project.profile(image=IMAGE | {"python": "3.13"})
    forge.run("third")
    summary = forge(
        "explain",
        "third",
        "fit",
        "--against",
        "second",
        "--workspace",
        str(project.workspace),
    )
    assert "pyyaml  6.0.5 to 6.0.6" in summary
    assert "Python  3.12.13 to 3.13.14" in summary


def test_selects_workspace_member_groups_and_extras(tmp_path: Path) -> None:
    repo = tmp_path / "repository"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", repo], check=True)
    member = repo / "member"
    member.mkdir()
    (repo / "pyproject.toml").write_text('[tool.uv.workspace]\nmembers = ["member"]\n')
    (member / "pyproject.toml").write_text(
        (EXAMPLE / "pyproject.toml").read_text().split("[tool.uv]")[0]
        + '[project.optional-dependencies]\ntrain = ["iniconfig"]\n'
        + '[dependency-groups]\ndev = ["iniconfig"]\n'
        + '[build-system]\nrequires = ["hatchling"]\nbuild-backend = "hatchling.build"\n'
    )
    lock = (EXAMPLE / "uv.lock").read_text()
    lock = lock.replace('source = { virtual = "." }', 'source = { editable = "member" }')
    local = lock.index("[package.metadata]")
    lock = (
        lock[:local]
        + (
            '[package.optional-dependencies]\ntrain = [{ name = "iniconfig" }]\n'
            '[package.dev-dependencies]\ndev = [{ name = "iniconfig" }]\n\n'
        )
        + lock[local:]
    )
    lock = lock.replace(
        "[package.metadata]\n",
        '[package.metadata]\nprovides-extras = ["train"]\n',
        1,
    )
    lock = lock.replace(
        "[[package]]\n",
        '[manifest]\nmembers = ["forge-locked-image-example"]\n\n[[package]]\n',
        1,
    ).replace(
        '\n[[package]]\nname = "pydantic"',
        '\n[package.metadata.requires-dev]\ndev = [{ name = "iniconfig" }]\n'
        '\n[[package]]\nname = "pydantic"',
        1,
    )
    lock += (
        '\n[[package]]\nname = "iniconfig"\nversion = "2.3.0"\n'
        'source = { registry = "https://pypi.org/simple" }\n'
        'wheels = [{ url = "https://example.invalid/iniconfig-2.3.0-py3-none-any.whl", '
        f'hash = "sha256:{"0" * 64}" }}]\n'
    )
    (repo / "uv.lock").write_text(lock)
    image = LockedImage(project="member", python="3.12")
    root = resolve_locked_image(image, repo, repository=repo)
    assert root.identity == _resolve(EXAMPLE).identity
    for name, choice in (("extras", "train"), ("groups", "dev")):
        chosen = resolve_locked_image(
            LockedImage.model_validate({"project": "member", "python": "3.12", name: [choice]}),
            repo,
            repository=repo,
        )
        assert {w.name for w in chosen.identity.wheels} - {
            w.name for w in root.identity.wheels
        } == {"iniconfig"}
    with pytest.raises(ValueError, match="Extra 'absent' is not defined"):
        resolve_locked_image(
            LockedImage(project="member", python="3.12", extras=("absent",)), repo, repository=repo
        )
    with pytest.raises(
        ValueError, match=r"forge-locked-image-example.*outside the pipeline.*package = false"
    ):
        resolve_locked_image(image, repo, repository=None)


@pytest.mark.parametrize(
    ("description", "source"),
    [
        (
            "Git dependency",
            'vcs = { type = "git", url = "ssh://git@example.invalid/test", commit-id = "123456" }',
        ),
        ("no supported Linux wheel", 'directory = { path = "local", editable = false }'),
        (
            "no supported Linux wheel",
            'archive = { url = "https://example.invalid/refused-1.0-py3-none-any.whl", hashes = { sha256 = "abc" } }',
        ),
        (
            "no supported Linux wheel",
            'archive = { path = "refused-1.0-py3-none-any.whl", hashes = { sha256 = "abc" } }',
        ),
        (
            "no supported Linux wheel",
            'sdist = { url = "https://example.invalid/refused-1.0.tar.gz", hashes = { sha256 = "abc" } }',
        ),
        (
            "No wheel found.*refused",
            'wheels = [{ url = "https://example.invalid/refused-1.0-cp312-cp312-win_amd64.whl", hashes = { sha256 = "abc" } }]',
        ),
    ],
)
def test_refused_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, description: str, source: str
) -> None:
    _copy(tmp_path)

    def export(folder: Path, *arguments: str) -> subprocess.CompletedProcess[bytes]:
        content = 'lock-version = "1.0"\ncreated-by = "uv"\n[[packages]]\nname = "refused"\n'
        return subprocess.CompletedProcess(arguments, 0, (content + source + "\n").encode())

    monkeypatch.setattr(locked_image, "_uv", export)
    with pytest.raises(ValueError, match=description) as caught:
        _resolve(tmp_path)
    assert "registry image" in str(caught.value)
    assert "ssh://git@" not in str(caught.value)


def test_lost_build_response_repeats_the_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mivern_forge.compute import copies
    from mivern_forge.compute.copies import Check

    requests = []

    def process(request: bytes, log: Path, deadline: float, check: Check) -> dict[str, str]:
        requests.append(json.loads(request))
        if len(requests) == 1:
            return {"state": "unavailable"}
        return {"state": "built", "image": IMAGE_ID}

    monkeypatch.setattr(copies, "RETRY_WAITS", (0.0,))
    monkeypatch.setattr(modal_image, "_process", process)
    log = tmp_path / "image.log"
    build = _resolve(EXAMPLE)
    assert modal_image.build_in_process(build, log, lambda: None, environment="test") == IMAGE_ID
    assert requests == [{"base": build.base, "pylock": build.pylock, "environment": "test"}] * 2


def test_killed_controller_has_no_image_attempt_and_resumes(project: Project) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    project.pipeline(fit=RUN)
    # Use the existing real worker behind the fake provider in both controller invocations.
    program = """
import os
import signal
import sys
from dataclasses import replace
from pathlib import Path
from threading import Event

from pytest import MonkeyPatch
from remote_fakes import install_fake_location
from remote_forge import _open
from mivern_forge.cli import main
from mivern_forge.compute import targets

kill = sys.argv.pop(1) == "kill"

def build(image, log, check):
    if kill:
        os.kill(os.getpid(), signal.SIGKILL)
    return "im-locked"

with MonkeyPatch.context() as patch:
    install_fake_location(patch)
    patch.setattr(targets, "open_profile", lambda profile: replace(_open(profile), build_image=build))
    raise SystemExit(main(sys.argv[1:]))
"""
    paths = str(Path(__file__).parent)
    if inherited := os.environ.get("PYTHONPATH"):
        paths += os.pathsep + inherited
    environment = {**os.environ, "PYTHONPATH": paths, "FORGE_PROVIDERS": str(project.providers)}
    killed = subprocess.run(
        [sys.executable, "-c", program, "kill", *project.command("one")],
        env=environment,
        check=False,
        timeout=30,
        capture_output=True,
    )
    assert killed.returncode == -signal.SIGKILL, killed.stderr
    assert not project.attempts() and project.jobs() == 0
    resumed = subprocess.run(
        [sys.executable, "-c", program, "resume", *project.command("one", "--resume")],
        env=environment,
        check=False,
        timeout=30,
        capture_output=True,
    )
    assert resumed.returncode == 0, resumed.stderr
    assert [attempt.status for attempt in project.attempts()] == ["succeeded"]
    assert project.value("fit") == 6


@pytest.mark.parametrize(
    "source",
    [
        'vcs = { type = "git", url = "ssh://git@example.invalid/forge", commit-id = "123456" }',
        'directory = { path = "forge", editable = true }',
    ],
)
def test_forge_source_is_skipped_but_dependencies_are_checked(
    monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    build = _resolve(EXAMPLE)

    def export(folder: Path, *arguments: str) -> subprocess.CompletedProcess[bytes]:
        pylock = build.pylock + '\n[[packages]]\nname = "mivern-forge"\n' + source
        pylock += (
            '\n[[packages]]\nname = "unused-git"\nmarker = "sys_platform == \'darwin\'"\n'
            'vcs = { type = "git", url = "ssh://git@example.invalid/test", commit-id = "123456" }\n'
        )
        if missing_dependency:
            pylock += '\n[[packages]]\nname = "dependency"\n' + (
                'sdist = { url = "https://example.invalid/dependency-1.0.tar.gz", hashes = { sha256 = "abc" } }'
            )
        return subprocess.CompletedProcess(arguments, 0, pylock.encode())

    missing_dependency = False
    monkeypatch.setattr(locked_image, "_uv", export)
    assert _resolve(EXAMPLE).identity == build.identity
    missing_dependency = True
    with pytest.raises(ValueError, match="dependency has no supported Linux wheel"):
        _resolve(EXAMPLE)


def test_actionable_project_and_group_errors(tmp_path: Path) -> None:
    _copy(tmp_path)
    child = tmp_path / "child"
    with pytest.raises(ValueError, match="directory does not exist"):
        _resolve(tmp_path, project="child")
    child.mkdir()
    with pytest.raises(ValueError, match="no pyproject.toml"):
        _resolve(tmp_path, project="child")
    shutil.copy(tmp_path / "pyproject.toml", child)
    with pytest.raises(
        ValueError, match="parent uv.lock does not cover.*Run uv lock in the project"
    ):
        _resolve(tmp_path, project="child")
    with pytest.raises(ValueError, match="Group 'absent' is not defined"):
        resolve_locked_image(
            LockedImage(project=".", python="3.12", groups=("absent",)), tmp_path, repository=None
        )


def test_yaml_and_python_choose_one_image_schema(project: Project, forge: Forge) -> None:
    project.pipeline(fit=RUN | {"compute": {"image": "unpinned"}})
    result = forge("plan", str(project.root / "x.yaml"), code=1)
    first, field, message, _ = result.splitlines()
    assert first == "forge: 1 validation error for _PipelineSpec"
    assert field == "steps.fit.compute.image"
    assert "Write a registry image pinned with @sha256: and 64 lowercase hex digits" in message
    project.pipeline(fit=RUN | {"compute": {"image": IMAGE | {"typo": "x"}}})
    result = forge("plan", str(project.root / "x.yaml"), code=1)
    assert "typo" in result and "Write a registry image" not in result
    from pydantic import ValidationError

    with pytest.raises(ValidationError) as wrong:
        Compute.model_validate({"image": IMAGE | {"typo": "x"}})
    assert wrong.value.error_count() == 1
    assert wrong.value.errors()[0]["loc"] == ("image", "typo")


def measure_locked_image() -> int:
    return 4


def test_python_locked_image_refused_with_vast(project: Project) -> None:
    from mivern_forge.compute.profile import load_profile

    _copy(project.root)
    compute = Compute(image=LockedImage(project=".", python="3.12"), max_duration="20m")
    plan = Pipeline(
        "locked", [Step("fit", measure_locked_image, compute=compute)], base_dir=project.root
    )
    assert plan.plan(project.workspace, profile=ModalProfile(provider="modal", volume="data")).steps
    path = project.root / "vast.yaml"
    path.write_text(
        "provider: vast\nmax_price_per_hour: 1\nmax_price_per_gb: 1\n"
        "storage: {kind: r2, account: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa, bucket: forge, root: run}\n"
    )
    with pytest.raises(ValueError, match="use a digest-pinned registry image for Vast.ai"):
        plan.plan(project.workspace, profile=load_profile(path))

    project.pipeline(fit=RUN | {"compute": {"image": IMAGE, "max_duration": "20m"}})
    with pytest.raises(ValueError, match="use a digest-pinned registry image for Vast.ai"):
        load_pipeline(project.root / "x.yaml").plan(project.workspace, profile=load_profile(path))


def test_no_build_without_approval_or_for_carried_step(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    project.pipeline(fit=RUN)
    builds = []

    def build(image: LockedBuild, log: Path, check: Callable[[], None]) -> str:
        builds.append(image)
        return IMAGE_ID

    _target(project, monkeypatch, build)
    arguments = project.command("one")
    arguments.remove("--allow-modal")
    assert "--allow-modal" in forge(*arguments, code=1)
    assert not builds
    forge.run()
    project.profile(image=IMAGE | {"python": "3.13"})
    draft = forge.run("carried", "--carry", "fit=one", code=1)
    forge.run(
        "carried", "--carry", "fit=one", "--confirm", _code(draft), "--reason", "Verified input"
    )
    assert len(builds) == 1 and project.jobs() == 1
    assert Workspace(project.workspace).run("carried").carry_choice("fit") is not None


def test_only_parts_without_a_carried_result_ask_for_an_image(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    builds = []

    def build(image: LockedBuild, log: Path, check: Callable[[], None]) -> str:
        builds.append(image.identity.python)
        return IMAGE_ID

    def carry(run_id: str, values: list[int]) -> None:
        project.pipeline(parts=remote("double", each={"value": values}, replay_safe=True))
        draft = forge.run(run_id, "--carry", "parts=one", code=1)
        confirm = ("--confirm", _code(draft), "--reason", "Verified input")
        forge.run(run_id, "--carry", "parts=one", *confirm)

    _target(project, monkeypatch, build)
    project.pipeline(parts=remote("double", each={"value": [1, 2]}, replay_safe=True))
    forge.run()
    project.profile(image=IMAGE | {"python": "3.13"})
    carry("all", [2, 1])
    assert len(builds) == 1 and project.jobs() == 2
    carry("more", [1, 2, 3])
    assert len(builds) == 2 and builds[1].startswith("3.13.")
    assert project.jobs() == 3
    explained = forge(
        "explain", "more", "parts", "--part", "0", "--workspace", str(project.workspace)
    )
    assert "Verified input" in explained and "to 3.13." in explained


@pytest.mark.parametrize("each", [False, True])
def test_a_carry_preview_names_the_changes_of_the_image(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, each: bool
) -> None:
    _copy(project.root)
    project.profile(image=IMAGE)
    step = {"each": {"value": [1, 2]}} if each else {"inputs": {"value": 1}}
    project.pipeline(fit=remote("double", replay_safe=True, **step))
    _target(project, monkeypatch, lambda build, log, check: IMAGE_ID)
    forge.run()
    lock = project.root / "uv.lock"
    chosen = _resolve(project.root).identity.wheels[0]
    lock.write_text(lock.read_text().replace(chosen.sha256, "f" * 64))
    carry = ("--carry", "fit=one")
    profile = ("--profile", str(project.root / "profile.yaml"))
    planned = forge("plan", *project.command("second", remote=False)[1:4], *profile, *carry)
    for shown in (planned, forge.run("second", *carry, code=1)):
        assert f"{chosen.name} wheel  {chosen.sha256[:12]} to {'f' * 12}" in shown
        assert "did not change" not in shown
    project.profile(image=IMAGE | {"python": "3.13"})
    assert "Python  3.12.13 to 3.13.14" in forge.run("second", *carry, code=1)
    project.profile(image=f"registry.example/trainer@sha256:{'a' * 64}")
    assert "The packages were not recorded for both runs." in forge.run("second", *carry, code=1)


def test_build_that_another_process_stopped_is_asked_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    program = """
import sys
from modal.exception import ImageBuildError
from mivern_forge.compute import modal_image
from mivern_forge.compute.modal import _provider_call

def build(base, pylock, environment):
    if sys.argv[1] == "0":
        with _provider_call():
            # The text of the SDK after Forge was killed during a live build.
            raise ImageBuildError(
                "Image build for im-old terminated due to external shut-down. Please try again.",
                "im-old",
            )
    return "im-new"

modal_image._build = build
modal_image._main()
"""
    launch = subprocess.Popen
    calls: list[int] = []

    def spawn(
        command: tuple[str, ...],
        *,
        stdin: BinaryIO,
        stdout: BinaryIO,
        stderr: BinaryIO,
        env: Mapping[str, str],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        calls.append(len(calls))
        return launch(
            (command[0], "-c", program, str(calls[-1])),
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            env=env,
            start_new_session=start_new_session,
        )

    image = _resolve(EXAMPLE)
    monkeypatch.setattr(subprocess, "Popen", spawn)
    monkeypatch.setattr("mivern_forge.compute.copies.RETRY_WAITS", (0.0,))
    log = tmp_path / "image.log"
    assert modal_image.build_in_process(image, log, lambda: None, environment=None) == "im-new"
    assert calls == [0, 1]


@pytest.mark.parametrize("kind", ["image", "no-image", "invalid", "missing"])
def test_build_worker_reports_failure_to_controller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    program = """
import sys
from modal.exception import ImageBuildError, InvalidError, NotFoundError
from mivern_forge.compute import modal_image
from mivern_forge.compute.modal import _provider_call

def build(base, pylock, environment):
    error = {
        "image": ImageBuildError("Wheel failed", "im-test123"),
        "no-image": ImageBuildError("Wheel failed", None),
        "invalid": InvalidError("Environment does not exist"),
        "missing": NotFoundError("Environment does not exist"),
    }[sys.argv[1]]
    with _provider_call():
        raise error

modal_image._build = build
modal_image._main()
"""
    launch = subprocess.Popen

    def spawn(
        command: tuple[str, ...],
        *,
        stdin: BinaryIO,
        stdout: BinaryIO,
        stderr: BinaryIO,
        env: Mapping[str, str],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        return launch(
            (command[0], "-c", program, kind),
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            env=env,
            start_new_session=start_new_session,
        )

    image = _resolve(EXAMPLE)
    monkeypatch.setattr(subprocess, "Popen", spawn)
    log = tmp_path / "image.log"
    with pytest.raises(ProviderRefused) as failure:
        modal_image.build_in_process(image, log, lambda: None, environment="missing-env")
    diagnostic = str(failure.value)
    assert "Traceback" not in diagnostic + log.read_text()
    if kind == "image":
        assert "modal image logs im-test123" in diagnostic
    elif kind == "no-image":
        assert "Modal could not build the locked image" in diagnostic
        assert "modal image logs" not in diagnostic
    else:
        assert "Environment does not exist" in diagnostic
        assert "Check the Modal profile and environment" in diagnostic
        assert "wheel" not in diagnostic
