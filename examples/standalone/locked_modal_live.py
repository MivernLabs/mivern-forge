"""Run the seven locked-image acceptance checks in an approved Modal workspace."""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TextIO

import yaml

from mivern_forge import LockedImage, Workspace
from mivern_forge.compute.locked_image import resolve_locked_image
from mivern_forge.compute.profile import ModalProfile

EXAMPLE = Path(__file__).resolve().parents[1] / "how-to" / "locked-modal-image"
GPU_EXAMPLE = EXAMPLE.parent / "build-a-gpu-image"
_PINS = {
    "first": (
        "2.3.0",
        "cb/b1/3846dd7f199d53cb17f49cba7e651e9ce294d8497c8c150530ed11865bb8",
        "f631c04d2c48c52b84d0d0549c99ff3859c98df65b3101406327ecc7d53fbf12",
    ),
    "second": (
        "2.3.1",
        "56/43/4ca9e49d27a1fcf6bece6f6aec0ea46bb9112489b93d4b688fb415457bdb",
        "9121e2c1fdb355232495be3194c8dfe87ccc2d5dee45947b78e68f499790d7a7",
    ),
}


def _descendants(pid: int) -> set[int]:
    output = subprocess.check_output(["ps", "-axo", "pid=,ppid="], text=True, timeout=10)
    parents = [tuple(map(int, row.split())) for row in output.splitlines()]
    children: set[int] = set()
    while (
        following := {child for child, parent in parents if parent == pid or parent in children}
        - children
    ):
        children.update(following)
    return children


def _stop(process: subprocess.Popen[str], *, interrupt_build: bool = False) -> None:
    children = _descendants(process.pid)
    if interrupt_build:
        process.kill()
    else:
        process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)
    # Image builds run in their own sessions. A killed controller cannot stop its build worker.
    for stop_signal in (signal.SIGTERM, signal.SIGKILL):
        for child in children:
            with suppress(ProcessLookupError):
                os.kill(child, stop_signal)
        children = _wait_for_exit(children)
        if not children:
            return
    raise RuntimeError("The local Forge build processes did not exit")


def _wait_for_exit(children: set[int]) -> set[int]:
    deadline = time.monotonic() + 5
    while children and time.monotonic() < deadline:
        output = subprocess.check_output(["ps", "-axo", "pid=,stat="], text=True, timeout=10)
        children &= {
            int(pid)
            for pid, state in (row.split() for row in output.splitlines())
            if not state.startswith("Z")
        }
        if children:
            time.sleep(0.1)
    return children


@contextmanager
def _controller(
    arguments: list[str],
    *,
    stream: TextIO | None = None,
) -> Iterator[subprocess.Popen[str]]:
    with subprocess.Popen(
        ["forge", *arguments],
        text=True,
        start_new_session=True,
        stdout=stream if stream is not None else subprocess.PIPE,
        stderr=subprocess.STDOUT if stream is not None else subprocess.PIPE,
    ) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                _stop(process)


def _forge(*arguments: str, expected: int = 0) -> str:
    with _controller(list(arguments)) as process:
        stdout, stderr = process.communicate(timeout=3900)
        if process.returncode != expected:
            raise RuntimeError(f"Forge exited with {process.returncode}. {stderr.strip()}")
    return (stdout if expected == 0 else stderr).strip()


def _copy_project(source: Path, folder: Path) -> None:
    folder.mkdir()
    for name in ("pyproject.toml", "uv.lock"):
        shutil.copyfile(source / name, folder / name)


def _cpu_project(folder: Path) -> Path:
    _copy_project(EXAMPLE, folder)
    for name in ("pipeline.yaml", "measure.py"):
        shutil.copyfile(EXAMPLE / name, folder / name)
    return folder / "pipeline.yaml"


def _add_dev_package(folder: Path) -> None:
    # The already locked registry packages stay pinned. The new dev project is entirely local.
    probe = folder / "dev-probe"
    probe.mkdir()
    (probe / "pyproject.toml").write_text(
        '[project]\nname = "forge-dev-probe"\nversion = "1"\nrequires-python = ">=3.11"\n'
        "[tool.uv]\npackage = false\n"
    )
    metadata = folder / "pyproject.toml"
    with metadata.open("a") as stream:
        stream.write(
            '\n[dependency-groups]\ndev = ["forge-dev-probe"]\n'
            '\n[tool.uv.sources]\nforge-dev-probe = { path = "dev-probe" }\n'
        )
    lock = folder / "uv.lock"
    text = (
        lock.read_text()
        .replace(
            '\n[[package]]\nname = "forge-locked-image-example"',
            '\n[[package]]\nname = "forge-dev-probe"\nversion = "1"\n'
            'source = { virtual = "dev-probe" }\n'
            '\n[[package]]\nname = "forge-locked-image-example"',
            1,
        )
        .replace(
            "[package.metadata]\n",
            '[package.dev-dependencies]\ndev = [{ name = "forge-dev-probe" }]\n\n'
            "[package.metadata]\n",
            1,
        )
        .replace(
            '\n[[package]]\nname = "pydantic"',
            '\n[package.metadata.requires-dev]\ndev = [{ name = "forge-dev-probe", virtual = "dev-probe" }]\n'
            '\n[[package]]\nname = "pydantic"',
            1,
        )
    )
    lock.write_text(text)
    subprocess.run(
        ["uv", "lock", "--check", "--offline", "--no-cache", "--no-python-downloads"],
        cwd=folder,
        check=True,
        timeout=60,
    )


def _gpu_project(folder: Path, label: str) -> Path:
    _copy_project(GPU_EXAMPLE, folder)
    version, path, sha256 = _PINS[label]
    metadata = folder / "pyproject.toml"
    metadata.write_text(
        metadata.read_text().replace(
            "dependencies = [\n", f'dependencies = [\n    "iniconfig=={version}",\n', 1
        )
    )
    lock = folder / "uv.lock"
    prefix, main = lock.read_text().split('\nname = "forge-gpu-image"\n', 1)
    main = main.replace(
        '    { name = "boto3" },', '    { name = "iniconfig" },\n    { name = "boto3" },', 1
    )
    main = main.replace(
        "[package.metadata]\nrequires-dist = [",
        f'[package.metadata]\nrequires-dist = [\n    {{ name = "iniconfig", specifier = "=={version}" }},',
        1,
    )
    url = f"https://files.pythonhosted.org/packages/{path}/iniconfig-{version}-py3-none-any.whl"
    entry = (
        f'\n[[package]]\nname = "iniconfig"\nversion = "{version}"\n'
        'source = { registry = "https://pypi.org/simple" }\n'
        f'wheels = [{{ url = "{url}", hash = "sha256:{sha256}" }}]\n'
    )
    lock.write_text(prefix + '\nname = "forge-gpu-image"\n' + main + entry)
    (folder / "measure.py").write_text(
        "def measure() -> str:\n    import torch\n\n"
        "    assert torch.cuda.is_available()\n    return str(torch.cuda.get_device_name())\n"
    )
    pipeline = folder / "pipeline.yaml"
    pipeline.write_text(
        (EXAMPLE / "pipeline.yaml")
        .read_text()
        .replace("    inputs: {value: 3}\n", "")
        .replace(
            "compute: {cpu: 1, max_duration: 5m}",
            "compute: {gpus: 1, device_type: t4, max_duration: 3m}",
        )
    )
    return pipeline


@dataclass(frozen=True)
class Acceptance:
    root: Path
    workspace: Path
    profile: ModalProfile
    label: str

    def write_profile(self, pipeline: Path, version: str) -> Path:
        profile = pipeline.parent / "modal.yaml"
        data = self.profile.model_dump(mode="json", exclude_none=True, exclude_defaults=True)
        data["image"] = {"project": ".", "python": version}
        profile.write_text(yaml.safe_dump(data))
        return profile

    def command(self, pipeline: Path, run_id: str) -> list[str]:
        return [
            "run",
            str(pipeline),
            "--workspace",
            str(self.workspace),
            "--run-id",
            run_id,
            "--profile",
            str(pipeline.parent / "modal.yaml"),
            "--allow-modal",
        ]

    def value(self, pipeline: Path, run_id: str) -> str:
        return _forge(
            "get",
            run_id,
            "measure",
            "--workspace",
            str(self.workspace),
            "--profile",
            str(pipeline.parent / "modal.yaml"),
            "--allow-modal",
        )

    def build_events(self, run_id: str, event: str = "image-building") -> tuple[str | None, ...]:
        return tuple(
            log.step for log in Workspace(self.workspace).logs(run_id) if log.event == event
        )

    def reused(self, run_id: str) -> None:
        assert not self.build_events(run_id), f"{run_id} requested a build"
        assert not Workspace(self.workspace).run(run_id).steps["measure"].attempts

    def cpu(self) -> str:
        pipeline = _cpu_project(self.root / "cpu")
        self.write_profile(pipeline, "3.12")
        _forge(*self.command(pipeline, "cpu-first"))
        _forge(*self.command(pipeline, "cpu-second"))
        assert len(self.build_events("cpu-first")) == 1
        self.reused("cpu-second")
        value = self.value(pipeline, "cpu-first")
        assert value == "6"
        return f"CPU step returned {value}. The second run reused it without a build request."

    def edits(self) -> str:
        pipeline = self.root / "cpu" / "pipeline.yaml"
        metadata = pipeline.parent / "pyproject.toml"
        with metadata.open("a") as stream:
            stream.write("\n# Comment for the live check.\n")
        _forge(*self.command(pipeline, "cpu-comment"))
        self.reused("cpu-comment")
        _add_dev_package(pipeline.parent)
        _forge(*self.command(pipeline, "cpu-dev"))
        self.reused("cpu-dev")
        return "The comment and the dev dependency both reused the CPU result."

    def parts(self) -> str:
        pipeline = _cpu_project(self.root / "parts")
        self.write_profile(pipeline, "3.13" if self.label == "first" else "3.14")
        pipeline.write_text(
            pipeline.read_text()
            .replace("steps:\n", "executor: {type: local, concurrency: 3}\nsteps:\n")
            .replace("    inputs: {value: 3}", "    each: {value: [21, 22, 23]}")
        )
        _forge(*self.command(pipeline, "cpu-parts"))
        parts = Workspace(self.workspace).run("cpu-parts").steps["measure"].parts
        assert parts is not None and parts.counts() == {"succeeded": 3}
        owners = self.build_events("cpu-parts")
        waiting = self.build_events("cpu-parts", "image-waiting")
        assert (
            len(owners) == 1 and len(waiting) == 2 and set(owners + waiting) == set(parts.records)
        )
        return "Three parts finished. One requested the image and two waited for it."

    def bad_hash(self) -> str:
        pipeline = _cpu_project(self.root / "bad-hash")
        self.write_profile(pipeline, "3.12")
        image = resolve_locked_image(
            LockedImage(project=".", python="3.12"), pipeline.parent, repository=None
        )
        wheel = next(item for item in image.identity.wheels if item.name == "pydantic")
        lock = pipeline.parent / "uv.lock"
        lock.write_text(lock.read_text().replace(wheel.sha256, "0" * 64))
        failure = _forge(*self.command(pipeline, "bad-hash"), expected=1)
        assert (
            "Modal could not build the locked image" in failure
            and "A wheel does not match its hash" in failure
            and "pydantic" in failure
        ), failure
        assert not Workspace(self.workspace).run("bad-hash").steps["measure"].attempts
        return "A wrong wheel hash failed the build before the first attempt."

    def interrupted(self) -> str:
        pipeline = _gpu_project(self.root / "gpu", self.label)
        self.write_profile(pipeline, "3.11")
        command = self.command(pipeline, "gpu")
        build = resolve_locked_image(
            LockedImage(project=".", python="3.11"), pipeline.parent, repository=None
        )
        gpu_log = self.workspace / "images" / f"{build.identity.key.removeprefix('locked:')}.log"
        with (
            (self.root / "interrupted.txt").open("w") as output,
            _controller(command, stream=output) as process,
        ):
            deadline = time.monotonic() + 600
            pattern = re.compile(
                r"Building image|=> Step|Resolved [0-9]+ packages|Downloading", re.I
            )
            while process.poll() is None and time.monotonic() < deadline:
                if gpu_log.is_file() and pattern.search(gpu_log.read_text(errors="replace")):
                    _stop(process, interrupt_build=True)
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError(f"No active GPU image build was observed. See {gpu_log}")
            assert process.returncode == -signal.SIGKILL
        assert not Workspace(self.workspace).run("gpu").steps["measure"].attempts
        _forge(*command, "--resume")
        attempts = Workspace(self.workspace).run("gpu").steps["measure"].attempts
        assert [attempt.status for attempt in attempts] == ["succeeded"]
        return "SIGKILL during the GPU build left no attempt. Resume finished with one successful attempt."

    def gpu(self) -> str:
        device = self.value(self.root / "gpu" / "pipeline.yaml", "gpu")
        assert "T4" in device
        return f"PyTorch reported {device}."


def _time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("Timestamp has no timezone")
    return parsed


def _billing(report: Path | None, window: Path) -> bool:
    rows = []
    try:
        saved = json.loads(window.read_text())
        environment = saved["environment"]
        if not environment or report is None:
            raise ValueError("The environment or usage export is missing")
        start, end = _time(saved["start"]), _time(saved["end"])
        with report.open(newline="") as stream:
            export = csv.reader(stream, strict=True)
            header = next(export)
            keys = {
                re.sub(r"\W+", "_", key.lower().strip()): index for index, key in enumerate(header)
            }
            app, env, stamp = (keys[name] for name in ("app_name", "environment", "timestamp"))
            for row in export:
                if row[app] == "forge-image-build" and row[env] == environment:
                    if start <= _time(row[stamp]) <= end:
                        rows.append(row)
    except (OSError, ValueError, KeyError, IndexError, TypeError, StopIteration, csv.Error):
        rows = []
    if not rows:
        print(
            "7. Build cost is unverified. Supply usage rows with app name, environment and a timezone-aware timestamp."
        )
        return False
    print("7. Usage rows for forge-image-build in this try.")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return True


def _accept(case: Acceptance, window: Path) -> set[int]:
    if case.workspace.exists() or case.root.exists():
        raise ValueError("This try already has files. Use the other try label or a fresh workspace")
    case.root.mkdir(parents=True)
    timing = {"start": datetime.now(UTC).isoformat(), "environment": case.profile.environment}
    window.write_text(json.dumps(timing))
    points: tuple[tuple[int, Callable[[], str], int | None], ...] = (
        (1, case.cpu, None),
        (2, case.edits, 1),
        (3, case.parts, None),
        (6, case.bad_hash, None),
        (4, case.interrupted, None),
        (5, case.gpu, 4),
    )
    passed: set[int] = set()
    try:
        for number, check, prerequisite in points:
            if prerequisite is not None and prerequisite not in passed:
                print(f"{number}. Skipped because point {prerequisite} did not pass.")
                continue
            try:
                result = check()
            except (
                AssertionError,
                RuntimeError,
                ValueError,
                OSError,
                subprocess.SubprocessError,
            ) as error:
                print(
                    f"{number}. Failed. {error or 'The check did not produce the expected result.'}"
                )
                print(f"Passed so far: {', '.join(map(str, sorted(passed))) or 'none'}.")
            else:
                passed.add(number)
                print(f"{number}. {result}")
    finally:
        window.write_text(json.dumps({**timing, "end": datetime.now(UTC).isoformat()}))
    return passed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    parser.add_argument("profile", type=Path)
    parser.add_argument("volume")
    parser.add_argument("--try", dest="label", choices=tuple(_PINS), required=True)
    parser.add_argument("--billing-report", type=Path)
    parser.add_argument("--allow-modal", action="store_true")
    args = parser.parse_args()
    raw = yaml.safe_load(args.profile.read_text())
    if not isinstance(raw, dict) or {"secrets", "registry_secret"} & raw.keys():
        parser.error("Supply a Modal profile without secrets or registry_secret")
    profile = ModalProfile.model_validate({**raw, "volume": args.volume})
    folder = args.workspace.resolve()
    window = folder.with_name(f"{folder.name}-acceptance") / args.label / "run-window.json"
    place = profile.environment or "the default environment"
    print(f"Try {args.label} in Volume {profile.volume} and environment {place}.")
    print(
        "Up to 5 build requests, with a shared one-hour deadline per request. "
        "4 CPU steps at up to 5 minutes each and 1 T4 step at up to 3 minutes. "
        f"Queue time is limited to {profile.max_queue_time:g} seconds per step.",
        flush=True,
    )
    if not args.allow_modal:
        return 0
    if args.billing_report is not None:
        return 0 if _billing(args.billing_report, window) else 1
    case = Acceptance(window.parent, folder / args.label, profile, args.label)
    passed = _accept(case, window)
    _billing(None, window)
    print(f"Passed execution points: {', '.join(map(str, sorted(passed))) or 'none'}.")
    return 0 if passed == set(range(1, 7)) else 1


if __name__ == "__main__":
    raise SystemExit(main())
