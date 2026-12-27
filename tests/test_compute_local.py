from __future__ import annotations

import io
import json
import os
import select
import signal
import socket
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager, nullcontext, suppress
from pathlib import Path
from typing import IO
from unittest.mock import MagicMock

import pytest

from mivern_forge.compute import local as compute_local
from mivern_forge.compute import recovery
from mivern_forge.compute.acceptance import accept_receipt
from mivern_forge.compute.inventory import check_request
from mivern_forge.compute.local import LiveProcessesError, LocalLaunch, local_job
from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointLocation,
    CheckpointSource,
    ComputeRequest,
    Device,
    Outcome,
    Receipt,
    StartMarker,
    read_record,
    write_atomic,
)
from mivern_forge.compute.recovery import (
    EXECUTION_KEY_ENV,
    live_group,
    recover_group,
    stop_detached,
)
from mivern_forge.pipeline.artifacts import ArtifactManifest, Payload, Producer, file_digest
from mivern_forge.pipeline.operations import Port

_TIMEOUT = 10


def _key_of(process: int) -> str:
    """Forge looks for the key in all processes, so each test run needs its own."""
    return f"test-attempt-{process}"


_KEY = _key_of(os.getpid())
_WAIT = """
import os
import signal
import socket
import sys

signal.signal(signal.SIGTERM, signal.SIG_IGN)
with socket.create_connection(('127.0.0.1', int(sys.argv[1]))) as connection:
    connection.sendall(f'{os.getpid()}\\n'.encode())
    signal.pause()
"""


def _command(source: str, *args: str) -> tuple[str, ...]:
    return (sys.executable, "-c", source, *args)


def _launch(root: Path, command: tuple[str, ...], *, duration: float | None = None) -> LocalLaunch:
    return LocalLaunch(
        attempt=AttemptIdentity(
            run_id="run",
            step="trainer",
            execution_key=_KEY,
            generation="one",
            result_key="a" * 64,
        ),
        request=ComputeRequest(max_duration=duration),
        producer=Producer(
            operation="trainer@1",
            task_key="a" * 64,
            code_sha256="b" * 64,
            environment_sha256="c" * 64,
        ),
        outputs={},
        command=command,
        cwd=root,
        checkpoint_dir=root / "checkpoints",
        checkpoints=CheckpointSource(
            location=CheckpointLocation(kind="local", identity_json={"path": "artifacts"})
        ),
        device=Device(device_type="cpu", count=0, world_size=1),
    )


def _ready(stream: IO[bytes]) -> bytes:
    assert select.select([stream], [], [], _TIMEOUT)[0], "Process did not report readiness"
    return stream.readline()


@contextmanager
def _listener() -> Iterator[tuple[socket.socket, str]]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(_TIMEOUT)
        yield listener, str(listener.getsockname()[1])


def _pid_from(connection: socket.socket) -> int:
    connection.settimeout(_TIMEOUT)
    with connection.makefile("rb") as stream:
        return int(stream.readline())


def _kill_group(group: int) -> None:
    try:
        os.killpg(group, signal.SIGKILL)
    except PermissionError:
        if live_group(group):
            raise
    except ProcessLookupError:
        pass


@pytest.mark.parametrize("exit_code", [0, 7])
def test_wrapper_exit(tmp_path: Path, exit_code: int) -> None:
    launch = _launch(
        tmp_path,
        _command(
            "import os, sys; print(os.environ['FORGE_EXECUTION_KEY']); sys.exit(int(sys.argv[1]))",
            str(exit_code),
        ),
    )
    directory = tmp_path / launch.attempt.directory
    with local_job(tmp_path, launch) as job:
        assert not (directory.parent / "start.json").exists()
        job.start()
        assert job.wait(_TIMEOUT) == int(exit_code != 0)
    assert (directory / "log.txt").read_text() == f"{_KEY}\n"
    assert not live_group(job.group)
    receipt = read_record(directory / "receipt.json", Receipt)
    outcome = read_record(directory / "outcome.json", Outcome)
    if exit_code == 0:
        assert receipt.record is not None and receipt.record.device == launch.device
        assert outcome.state == "not-written"
    else:
        assert receipt.state == "not-written"
        assert outcome.record is not None
        assert outcome.record.outcome_class == "code-failure"
        assert outcome.record.exit_code == exit_code


@pytest.mark.parametrize("corrupt", [False, True])
def test_wrapper_publishes_receipt_for_verified_outputs(tmp_path: Path, corrupt: bool) -> None:
    launch = _launch(tmp_path, _command("pass"))
    output = tmp_path / launch.attempt.directory / "outputs/model"
    port = Port(kind="example", contract="example/v1")
    sample = tmp_path / "sample"
    sample.write_bytes(b"a model")
    checksum, size = file_digest(sample)
    manifest = ArtifactManifest(
        kind=port.kind,
        contract=port.contract,
        producer=launch.producer,
        payloads=(Payload(path="blob", sha256=checksum, size_bytes=size, media_type="text/plain"),),
    )
    payload = b"X model" if corrupt else sample.read_bytes()
    command = _command(
        "from pathlib import Path; "
        f"root = Path({str(output)!r}); "
        "blobs = root / 'payload'; blobs.mkdir(parents=True); "
        f"(blobs / 'blob').write_bytes({payload!r}); "
        f"(root / 'artifact.json').write_bytes({manifest.encode()!r})"
    )
    launch = launch.model_copy(update={"outputs": {"model": port}, "command": command})
    with local_job(tmp_path, launch) as job:
        job.start()
        assert job.wait(_TIMEOUT) == int(corrupt)
    result = accept_receipt(
        tmp_path,
        launch.attempt,
        launch.request,
        outputs=launch.outputs,
        producer=launch.producer,
    )
    assert result.state == ("not-written" if corrupt else "accepted")


def test_following_a_job_leaves_no_lock_for_ctrl_c_to_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Popen.wait with a timeout takes this lock right before a try block. A Ctrl-C between the two
    # leaves it held, and the wait for the end of the job then never returns.
    launch = _launch(tmp_path, _command("import time; time.sleep(60)"))
    with local_job(tmp_path, launch) as job:
        job.start()
        lock = MagicMock()
        with monkeypatch.context() as patch:
            patch.setattr(job._process, "_waitpid_lock", lock)
            with pytest.raises(subprocess.TimeoutExpired):
                job.wait(0.1)
        assert not lock.mock_calls


def test_wrapper_refuses_invalid_start_marker(tmp_path: Path) -> None:
    launch = _launch(tmp_path, _command("raise SystemExit(75)"))
    directory = tmp_path / launch.attempt.directory
    directory.parent.mkdir(parents=True)
    write_atomic(directory.parent / "start.json", b'{"api_version":"mivern.start/v2"}')
    with local_job(tmp_path, launch) as job:
        job.start()
        assert job.wait(_TIMEOUT) == 1
    outcome = read_record(directory / "outcome.json", Outcome)
    assert outcome.record is not None
    assert outcome.record.outcome_class == "infrastructure-failure"
    assert outcome.record.exit_code is None
    assert read_record(directory.parent / "start.json", StartMarker).state == "unknown"


def test_deadline_kills_sigterm_ignoring_trainer(tmp_path: Path) -> None:
    with _listener() as (listener, port):
        launch = _launch(tmp_path, _command(_WAIT, port), duration=1.5)
        with local_job(tmp_path, launch) as job:
            job.start()
            conn, _ = listener.accept()
            with conn:
                assert os.getpgid(_pid_from(conn)) == job.group
                assert conn.recv(1) == b""
            assert job.wait(_TIMEOUT) == 1
        assert not live_group(job.group)
    directory = tmp_path / launch.attempt.directory
    outcome = read_record(directory / "outcome.json", Outcome).record
    assert outcome is not None and outcome.outcome_class == "timed-out"
    assert not (directory / "receipt.json").exists()


def test_stop_kills_the_group(tmp_path: Path) -> None:
    with _listener() as (listener, port):
        launch = _launch(tmp_path, _command(_WAIT, port))
        with local_job(tmp_path, launch) as job:
            job.start()
            conn, _ = listener.accept()
            with conn:
                _pid_from(conn)
                job.stop()
                assert conn.recv(1) == b""
            assert job.wait(_TIMEOUT) == 1
        assert not live_group(job.group)


# torchrun starts its training processes like this.
_DETACH = """
import subprocess, sys, time
from pathlib import Path
subprocess.Popen(sys.argv[2:], start_new_session=True)
while not Path('go').exists():
    time.sleep(0.01)
sys.exit(int(sys.argv[1]))
"""


@pytest.mark.parametrize("ending", ["success", "failure", "stop", "time limit"])
def test_processes_with_their_own_session_end_with_the_step(tmp_path: Path, ending: str) -> None:
    with _listener() as (listener, port):
        code = "7" if ending == "failure" else "0"
        command = _command(_DETACH, code, *_command(_WAIT, port))
        limit = 5 if ending == "time limit" else None
        launch = _launch(tmp_path, command, duration=limit)
        with local_job(tmp_path, launch) as job:
            job.start()
            conn, _ = listener.accept()
            with conn, _killed_at_the_end(_pid_from(conn)) as detached:
                assert os.getpgid(detached) != job.group
                if ending == "stop":
                    job.stop()
                elif ending != "time limit":
                    (tmp_path / "go").touch()
                assert job.wait(_TIMEOUT) == int(ending != "success")
                assert conn.recv(1) == b""
    name = "receipt.json" if ending == "success" else "outcome.json"
    assert (tmp_path / launch.attempt.directory / name).exists()


@contextmanager
def _killed_at_the_end(pid: int) -> Iterator[int]:
    try:
        yield pid
    finally:
        with suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


@pytest.mark.parametrize("problem", [PermissionError("No"), AttributeError("No such call")])
def test_step_does_not_end_while_a_detached_process_lives(
    monkeypatch: pytest.MonkeyPatch, problem: Exception
) -> None:
    def fail(*_: object) -> None:
        raise problem

    with _listener() as (listener, port):
        process = subprocess.Popen(
            _command(_WAIT, port),
            env={**os.environ, EXECUTION_KEY_ENV: _KEY},
            start_new_session=True,
        )
        try:
            conn, _ = listener.accept()
            with conn:
                pid = _pid_from(conn)
                if sys.platform == "linux":
                    monkeypatch.setattr(signal, "pidfd_send_signal", fail)
                else:
                    monkeypatch.setattr(recovery._DarwinProcesses, "_send", fail)
                found = stop_detached(_KEY)
                assert (found.state, found.pids) == ("unknown", (pid,))
                with pytest.raises(LiveProcessesError, match=f"Process IDs: {pid}$"):
                    with compute_local._no_detached_processes(_KEY):
                        pass
        finally:
            process.kill()
            process.wait(_TIMEOUT)


def test_wrapper_leaves_no_record_while_a_process_lives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object) -> None:
        raise LiveProcessesError("Could not kill the matching processes")

    launch = _launch(tmp_path, _command("pass"))
    directory = tmp_path / launch.attempt.directory
    directory.mkdir(parents=True)
    monkeypatch.setattr(compute_local, "_run_group", fail)
    assert compute_local._supervise(tmp_path, launch, directory, io.BytesIO()) == 1
    assert not list(directory.glob("*.json"))


def test_wrapper_outlives_the_search_for_processes_of_its_step(tmp_path: Path) -> None:
    with _listener() as (listener, port):
        launch = _launch(tmp_path, _command(_WAIT, port))
        with local_job(tmp_path, launch) as job:
            job.start()
            conn, _ = listener.accept()
            with conn:
                _pid_from(conn)
                assert stop_detached(_KEY).state == "ended"
                assert conn.recv(1) == b""
            assert job.wait(_TIMEOUT) == 1
    assert (tmp_path / launch.attempt.directory / "outcome.json").exists()


@pytest.mark.parametrize(
    ("matches", "reused"),
    [(True, False), (False, False), (True, True)],
    ids=["same attempt", "another attempt", "reused group"],
)
def test_recovery_finds_a_process_that_left_the_group(matches: bool, reused: bool) -> None:
    other = f"{_KEY}-another"
    key = _KEY if matches else other
    leader = subprocess.Popen(
        _command("import time; time.sleep(60)" if reused else "pass"),
        env={**os.environ, EXECUTION_KEY_ENV: other},
        start_new_session=True,
    )
    if not reused:
        leader.wait(_TIMEOUT)
    with _listener() as (listener, port):
        process = subprocess.Popen(
            _command(_WAIT, port, f"{EXECUTION_KEY_ENV}={_KEY}"),
            env={**os.environ, EXECUTION_KEY_ENV: key},
            start_new_session=True,
        )
        try:
            conn, _ = listener.accept()
            with conn:
                _pid_from(conn)
                assert recover_group(leader.pid, _KEY).state == "ended"
                if matches:
                    assert process.wait(_TIMEOUT) == -signal.SIGKILL
                else:
                    assert process.poll() is None
                if reused:
                    assert leader.poll() is None
        finally:
            for child in (process, leader):
                child.kill()
                child.wait(_TIMEOUT)


def test_group_that_cannot_be_killed_leaves_no_outcome(monkeypatch: pytest.MonkeyPatch) -> None:
    def deny(*_: object) -> None:
        raise PermissionError("The kernel denied the signal")

    with subprocess.Popen(_command("pass"), start_new_session=True) as leader:
        monkeypatch.setattr(compute_local, "live_group", lambda _: (leader.pid,))
        monkeypatch.setattr(os, "killpg", deny)
        with pytest.raises(LiveProcessesError, match="Cannot confirm"):
            compute_local._drain_group(leader)


@pytest.mark.parametrize("listing", ["works", "times out"])
def test_hung_wrapper_is_killed_with_its_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, listing: str
) -> None:
    monkeypatch.setattr(compute_local, "_SETUP_TIMEOUT", 1)
    monkeypatch.setattr(compute_local, "_CLEANUP_TIMEOUT", 0)

    def time_out(_: int) -> tuple[int, ...]:
        raise subprocess.TimeoutExpired("/bin/ps", 3)

    with _listener() as (listener, port), ExitStack() as cleanup:
        with pytest.raises(LiveProcessesError) if listing == "times out" else nullcontext():
            with local_job(tmp_path, _launch(tmp_path, _command(_WAIT, port))) as job:
                job.start()
                conn = cleanup.enter_context(listener.accept()[0])
                pid = _pid_from(conn)
                os.kill(job.wrapper_pid, signal.SIGSTOP)
                if listing == "times out":
                    monkeypatch.setattr(recovery, "live_group", time_out)
        assert job.wait(0) == -signal.SIGKILL
        monkeypatch.undo()
        if listing == "times out":
            # Forge cannot tell, so the step may still run and its GPUs stay reserved.
            assert pid in live_group(job.group)
            assert recover_group(job.group, _KEY).state == "ended"
        assert conn.recv(1) == b""


def test_gpu_job_gets_its_reserved_devices(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    tools = tmp_path / "bin"
    tools.mkdir()
    smi = tools / "nvidia-smi"
    smi.write_text(
        "#!/bin/sh\necho '0, GPU-a, NVIDIA H100 PCIe'\necho '1, GPU-b, NVIDIA H100 PCIe'\n"
    )
    smi.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tools}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    check = check_request(ComputeRequest(gpus_per_node=1, precision="bf16"), tmp_path)
    assert check.request is not None and check.device is not None
    assert check.request.device_type == "h100"
    show = _command(
        "import json, os; print(json.dumps({k: v for k, v in os.environ.items()"
        " if k.startswith(('FORGE_', 'CUDA_'))}))"
    )
    launch = _launch(tmp_path, show).model_copy(
        update={"request": check.request, "device": check.device, "main_port": 4321}
    )
    with local_job(tmp_path, launch, gpus=check.candidates[1:]) as job:
        job.start()
        assert job.wait(_TIMEOUT) == 0
    assert json.loads((tmp_path / launch.attempt.directory / "log.txt").read_text()) == {
        "CUDA_VISIBLE_DEVICES": "GPU-b",
        "FORGE_CHECKPOINT_DIR": str(launch.checkpoint_dir),
        "FORGE_EXECUTION_KEY": _KEY,
        "FORGE_MAIN_ADDR": "127.0.0.1",
        "FORGE_MAIN_PORT": "4321",
        "FORGE_NODE_ADDRS": "127.0.0.1",
        "FORGE_NODE_RANK": "0",
        "FORGE_NUM_NODES": "1",
        "FORGE_PRECISION": "bf16",
        "FORGE_PROCS_PER_NODE": "1",
        "FORGE_WORLD_SIZE": "1",
    }
    receipt = accept_receipt(
        tmp_path, launch.attempt, launch.request, outputs={}, producer=launch.producer
    )
    assert receipt.state == "accepted"


def test_recovery_finds_a_process_with_an_empty_name() -> None:
    process = subprocess.Popen(
        ["", "-c", "import time; print('ready', flush=True); time.sleep(60)"],
        executable=sys.executable,
        env={EXECUTION_KEY_ENV: _KEY},
        start_new_session=True,
        stdout=subprocess.PIPE,
    )
    assert process.stdout is not None
    with process.stdout:
        try:
            assert _ready(process.stdout) == b"ready\n"
            assert recover_group(process.pid, f"{_KEY}-another").state == "ended"
            assert process.poll() is None
            assert recover_group(process.pid, _KEY).state == "ended"
            assert process.wait(_TIMEOUT) == -signal.SIGKILL
        finally:
            process.kill()
            process.wait(_TIMEOUT)


@contextmanager
def _on_exit(pid: int) -> Iterator[Callable[[], None]]:
    if sys.platform == "linux":
        fd = os.pidfd_open(pid)
        try:

            def wait_fd() -> None:
                assert select.select((fd,), (), (), _TIMEOUT)[0]

            yield wait_fd
        finally:
            os.close(fd)
    else:
        queue = select.kqueue()
        try:
            event = select.kevent(
                pid,
                filter=select.KQ_FILTER_PROC,
                flags=select.KQ_EV_ADD,
                fflags=select.KQ_NOTE_EXIT,
            )
            queue.control([event], 0)

            def wait_kqueue() -> None:
                assert queue.control(None, 1, _TIMEOUT)

            yield wait_kqueue
        finally:
            queue.close()


def _forge_process(root: Path, port: str, *, start: bool = True) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        (sys.executable, str(Path(__file__).resolve()), str(root), port, str(int(start))),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    )


@pytest.mark.parametrize("kill_wrapper", [False, True])
def test_forge_death(tmp_path: Path, kill_wrapper: bool) -> None:
    with _listener() as (listener, port):
        forge = _forge_process(tmp_path, port)
        assert forge.stdout is not None and forge.stdin is not None
        group = None
        try:
            wrapper, group = json.loads(_ready(forge.stdout))
            with _on_exit(wrapper) as wait_wrapper:
                conn, _ = listener.accept()
                with conn:
                    child = _pid_from(conn)
                    assert os.getpgid(child) == group
                    if kill_wrapper:
                        os.kill(wrapper, signal.SIGKILL)
                        assert _ready(forge.stdout) == b"wrapper exited\n"
                    forge.kill()
                    forge.wait(_TIMEOUT)
                    if kill_wrapper:
                        assert child in live_group(group)
                        assert recover_group(group, _key_of(forge.pid)).state == "ended"
                    assert conn.recv(1) == b""
                if not kill_wrapper:
                    wait_wrapper()
                    outcome = read_record(
                        tmp_path / f"attempts/{_key_of(forge.pid)}/gen-one/outcome.json", Outcome
                    ).record
                    assert outcome is not None
                    assert outcome.outcome_class == "infrastructure-failure"
                assert not live_group(group)
        finally:
            forge.stdin.close()
            forge.stdout.close()
            if forge.poll() is None:
                forge.kill()
                forge.wait(_TIMEOUT)
            if group is not None and live_group(group):
                _kill_group(group)


def test_forge_death_before_start(tmp_path: Path) -> None:
    with _listener() as (_, port):
        forge = _forge_process(tmp_path, port, start=False)
        assert forge.stdout is not None and forge.stdin is not None
        with forge.stdout, forge.stdin:
            wrapper, group = json.loads(_ready(forge.stdout))
            try:
                with _on_exit(wrapper) as wait_wrapper:
                    forge.kill()
                    forge.wait(_TIMEOUT)
                    wait_wrapper()
                assert not live_group(group)
            finally:
                if forge.poll() is None:
                    forge.kill()
                    forge.wait(_TIMEOUT)
                if live_group(group):
                    _kill_group(group)
    directory = tmp_path / f"attempts/{_key_of(forge.pid)}/gen-one"
    assert not (directory.parent / "start.json").exists()
    assert not (directory / "receipt.json").exists()


@pytest.mark.parametrize("case", ["matching", "unrelated", "unreadable"])
def test_recovery_after_leader_exit(case: str, monkeypatch: pytest.MonkeyPatch) -> None:
    matches = case != "unrelated"
    with _listener() as (listener, port):
        environment = {**os.environ, EXECUTION_KEY_ENV: _KEY if matches else f"{_KEY}-another"}
        # The unrelated child carries the key only in argv. Darwin must parse past argv.
        child_command = _command(_WAIT, port, f"{EXECUTION_KEY_ENV}={_KEY}")
        leader = subprocess.Popen(
            _command("import subprocess, sys; subprocess.Popen(sys.argv[1:])", *child_command),
            env=environment,
            start_new_session=True,
        )
        try:
            conn, _ = listener.accept()
            with conn:
                pid = _pid_from(conn)
                assert leader.wait(_TIMEOUT) == 0
                assert live_group(leader.pid) == (pid,)
                if case == "unreadable":

                    def deny_environment(*_: object) -> bytes:
                        raise PermissionError("The kernel denied the environment read")

                    if sys.platform == "linux":
                        original = recovery._proc_read

                        def read_other_fields(directory: int, name: str) -> bytes:
                            if name == "environ":
                                return deny_environment()
                            return original(directory, name)

                        monkeypatch.setattr(recovery, "_proc_read", read_other_fields)
                    else:
                        monkeypatch.setattr(
                            recovery._DarwinProcesses, "_environment", deny_environment
                        )
                result = recover_group(leader.pid, _KEY)
                assert result.state == ("unknown" if case == "unreadable" else "ended")
                if case == "unreadable":
                    assert result.pids == (pid,)
                if case == "matching":
                    assert conn.recv(1) == b""
                    assert not live_group(leader.pid)
                else:
                    assert live_group(leader.pid) == (pid,)
        finally:
            _kill_group(leader.pid)
            leader.wait(_TIMEOUT)


if __name__ == "__main__":
    folder = Path(sys.argv[1])
    trainer = _command(
        "import subprocess, sys; child = subprocess.Popen(sys.argv[1:]); child.wait()",
        *_command(_WAIT, sys.argv[2]),
    )
    with local_job(folder, _launch(folder, trainer)) as local:
        print(json.dumps([local.wrapper_pid, local.group]), flush=True)
        if sys.argv[3] == "1":
            local.start()
            local.wait(_TIMEOUT)
            print("wrapper exited", flush=True)
        sys.stdin.read(1)
