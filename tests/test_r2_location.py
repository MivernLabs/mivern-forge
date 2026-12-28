"""The R2 file location of the Forge machine against a loopback server. Nothing here reaches R2."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import cast
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest
from pydantic import ValidationError
from r2_standin import BUCKET, KEY_ID, SECRET, Fault, R2StandIn, Reply, serve_r2

from mivern_forge.compute import r2_objects
from mivern_forge.compute.copies import fetch_copy, holds_copy, upload_copy
from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.r2_credentials import ParentKey
from mivern_forge.compute.r2_objects import R2Bucket
from mivern_forge.compute.remote import (
    ComputeProvider,
    ProviderRefused,
    ProviderUnavailable,
    RemoteTarget,
)
from mivern_forge.datasets import TableExport
from mivern_forge.datasets import table as table_format
from mivern_forge.pipeline.artifacts import ArtifactDraft, ContractRegistry, Producer
from mivern_forge.pipeline.files import ArtifactLimits
from mivern_forge.pipeline.storage import FileArtifactStore

pytest.importorskip("boto3")

ACCOUNT = "0123456789abcdef0123456789abcdef"
PART = 100_000


@pytest.fixture
def r2(monkeypatch: pytest.MonkeyPatch) -> Iterator[R2StandIn]:
    monkeypatch.setattr(r2_objects, "_PART_BYTES", PART)
    with serve_r2() as server:
        monkeypatch.setattr(R2Bucket, "endpoint", server.endpoint)
        yield server


def location(root: str = "training", *, bucket: str = BUCKET, secret: str = SECRET) -> R2Location:
    return R2Location(
        R2Bucket(account=ACCOUNT, bucket=bucket, root=root), ParentKey(KEY_ID, secret)
    )


def content(size: int) -> bytes:
    return bytes(i * 7 % 251 for i in range(size))


@pytest.mark.parametrize("size", [0, 5, PART, PART + 1, 3 * PART, 3 * PART + 17])
def test_files_come_back_as_they_were(r2: R2StandIn, tmp_path: Path, size: int) -> None:
    files = location()
    data = content(size)
    source = tmp_path / "source"
    source.write_bytes(data)
    files.upload({"copies/a/payload/big file+é.bin": source, "copies/a/small": data[:9]})

    assert files.list("copies/a") == {
        "copies/a/payload/big file+é.bin": size,
        "copies/a/small": min(size, 9),
    }
    assert files.read("copies/a/payload/big file+é.bin") == data
    files.download("copies/a", tmp_path / "copy")
    assert (tmp_path / "copy/payload/big file+é.bin").read_bytes() == data
    assert sorted(path.name for path in (tmp_path / "copy").iterdir()) == ["payload", "small"]
    assert all(key.startswith("training/copies/a/") for key in r2.objects)
    assert r2.count("CompleteMultipartUpload") == (size > PART)
    assert not r2.uploads


def test_list_reads_every_page_of_its_folder_only(r2: R2StandIn, tmp_path: Path) -> None:
    files = location()
    names = {f"attempts/k/{number}": b"x" * number for number in range(7)}
    files.upload({**names, "attempts/k2/other": b"x", "attempts/k": b"x"})
    r2.objects["training/attempts/k/folder/"] = r2.objects["training/attempts/k/0"]
    r2.objects["training/attempts/k/../escape"] = r2.objects["training/attempts/k/0"]
    r2.page_size = 2

    assert files.list("attempts/k") == {name: len(data) for name, data in names.items()}
    assert files.list("nothing") == {}
    files.download("nothing", tmp_path)
    assert files.read("nothing") is None
    with pytest.raises(ValueError, match="normalized"):
        files.list("../elsewhere")

    files.remove("attempts/k", recursive=True)
    files.remove("attempts/k", recursive=True)
    assert sorted(r2.objects) == ["training/attempts/k", "training/attempts/k2/other"]
    files.remove("attempts/k")
    assert sorted(r2.objects) == ["training/attempts/k2/other"]


@pytest.mark.parametrize("size", [3, 2 * PART])
def test_upload_replaces_a_file_only_when_told_to(r2: R2StandIn, size: int) -> None:
    files = location()
    files.upload({"b": b"old"})
    with pytest.raises(FileExistsError, match="^b exists already"):
        files.upload({"a": b"new", "b": content(size), "c": b"new"})
    # The other files are saved, because the caller sends only what is still missing.
    assert [files.read(name) for name in "abc"] == [b"new", b"old", b"new"]
    assert not r2.uploads
    files.upload({"b": content(size)}, overwrite=True)
    assert files.read("b") == content(size)


@pytest.mark.parametrize("overwrite", [False, True])
@pytest.mark.parametrize(
    ("action", "size"),
    [
        ("PutObject", 3),
        ("CreateMultipartUpload", 2 * PART),
        ("UploadPart", 2 * PART),
        ("CompleteMultipartUpload", 2 * PART),
    ],
)
def test_a_lost_answer_is_not_a_file_of_somebody_else(
    r2: R2StandIn, action: str, size: int, overwrite: bool
) -> None:
    r2.faults = [Fault(action, "after")]
    location().upload({"a": content(size)}, overwrite=overwrite)
    assert r2.objects["training/a"].data == content(size)
    assert not r2.faults


@pytest.mark.parametrize("size", [3, 2 * PART])
def test_upload_loses_against_a_file_that_appears_meanwhile(
    r2: R2StandIn, size: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = "PutObject" if size == 3 else "CompleteMultipartUpload"
    reply = r2.reply

    def slow_reply(action: str, *rest: object) -> object:
        if action == last:
            monkeypatch.setattr(r2, "reply", reply)
            r2.objects["training/a"] = r2.objects["training/other"]
        return reply(action, *rest)  # type: ignore[arg-type]  # The arguments pass unchanged.

    location().upload({"other": b"theirs"})
    monkeypatch.setattr(r2, "reply", slow_reply)
    with pytest.raises(FileExistsError):
        location().upload({"a": content(size)})
    assert r2.objects["training/a"].data == b"theirs"
    assert not r2.uploads


def test_lost_refusal_at_the_completion_is_a_file_of_somebody_else(
    r2: R2StandIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    files, reply = location(), r2.reply
    files.upload({"other": b"theirs"})

    def appears(action: str, *rest: object) -> object:
        if action == "CompleteMultipartUpload":
            r2.objects["training/a"] = r2.objects["training/other"]
        return reply(action, *rest)  # type: ignore[arg-type]  # The arguments pass unchanged.

    monkeypatch.setattr(r2, "reply", appears)
    r2.faults = [Fault("CompleteMultipartUpload", "after")]
    with pytest.raises(FileExistsError):
        files.upload({"a": content(2 * PART)})
    assert r2.count("CompleteMultipartUpload") == 2 and not r2.faults
    assert r2.objects["training/a"].data == b"theirs"


def test_silence_ends_after_a_few_requests_and_leaves_no_parts(r2: R2StandIn) -> None:
    files = location()
    r2.faults = [Fault("CompleteMultipartUpload")] * 9
    with pytest.raises(ProviderUnavailable, match="CompleteMultipartUpload") as caught:
        files.upload({"a": content(2 * PART)})
    # An error of boto3 would keep the request with its signature.
    assert chain(caught.value) == [caught.value]
    assert r2.count("CompleteMultipartUpload") == 3
    assert not r2.uploads and not r2.objects

    r2.faults = [Fault("ListObjectsV2", status=503, code="ServiceUnavailable")] * 9
    with pytest.raises(ProviderUnavailable):
        files.list("a")
    assert r2.count("ListObjectsV2") == 3


@pytest.mark.parametrize(
    ("fault", "size"),
    [
        (Fault("PutObject", status=400, code="BadDigest"), 1),
        (Fault("UploadPart", status=400, code="BadDigest"), 2 * PART),
        (Fault("UploadPart", status=404, code="NoSuchUpload"), 2 * PART),
        (Fault("CompleteMultipartUpload", status=404, code="NoSuchUpload"), 2 * PART),
    ],
)
def test_damaged_upload_can_be_repeated(r2: R2StandIn, fault: Fault, size: int) -> None:
    r2.faults = [fault]
    with pytest.raises(ProviderUnavailable):
        location().upload({"a": content(size)})
    assert not r2.objects and not r2.uploads
    location().upload({"a": content(size)})
    assert r2.objects["training/a"].data == content(size)


def test_download_asks_again_after_a_broken_answer(r2: R2StandIn, tmp_path: Path) -> None:
    files = location()
    files.upload({"d/a": content(3 * PART)})
    r2.faults = [Fault("GetObject", "after", cut=10), Fault("GetObject", "after", cut=0)]
    files.download("d", tmp_path / "copy")
    assert (tmp_path / "copy/a").read_bytes() == content(3 * PART)
    r2.faults = [Fault("GetObject", "after", cut=10)]
    assert files.read("d/a") == content(3 * PART)

    r2.faults = [Fault("GetObject", "after", cut=10)] * 20
    with pytest.raises(ProviderUnavailable, match="whole file"):
        files.download("d", tmp_path / "other")
    assert not any((tmp_path / "other").iterdir())


def test_read_never_mixes_two_versions(r2: R2StandIn, monkeypatch: pytest.MonkeyPatch) -> None:
    files, reply = location(), r2.reply
    files.upload({"a": b"old version", "new": b"new"})

    def replaced(action: str, *rest: object) -> object:
        if r2.count("GetObject") == 2:
            r2.objects["training/a"] = r2.objects["training/new"]
        return reply(action, *rest)  # type: ignore[arg-type]  # The arguments pass unchanged.

    monkeypatch.setattr(r2, "reply", replaced)
    r2.faults = [Fault("GetObject", "after", cut=8)]
    assert files.read("a") == b"new"


def test_download_counts_the_bytes_of_each_part(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files, reply = location(), r2.reply
    files.upload({"d/a": content(2 * PART)})

    def short(action: str, *rest: object) -> Reply:
        answer = reply(action, *rest)  # type: ignore[arg-type]  # The arguments pass unchanged.
        if action == "GetObject":
            answer.body = answer.body[:-1]
        return answer

    monkeypatch.setattr(r2, "reply", short)
    with pytest.raises(ProviderUnavailable, match=f"{PART - 1} bytes of d/a and not {PART}"):
        files.download("d", tmp_path)
    assert not any(tmp_path.iterdir())


@pytest.mark.parametrize("size", [1000, 3 * PART])
@pytest.mark.parametrize("change", ["shorter", "same size"])
def test_source_that_changes_is_not_uploaded(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, size: int, change: str
) -> None:
    source = tmp_path / "source"
    source.write_bytes(content(size))
    os.utime(source, (1, 1))
    monkeypatch.setattr(r2_objects, "_THREADS", 1)
    md5, calls = r2_objects._Body.md5, []

    def md5_and_change(body: r2_objects._Body) -> str:
        def change_source() -> None:
            source.write_bytes(b"x" if change == "shorter" else bytes(size))

        calls.append(body)
        if size > PART and len(calls) == 2:
            change_source()  # Between two parts, so each part has the right digest.
        digest = md5(body)
        if size < PART:
            change_source()
        return digest

    monkeypatch.setattr(r2_objects._Body, "md5", md5_and_change)
    started = time.monotonic()
    with pytest.raises(ValueError, match="source of a changed during its upload") as caught:
        location().upload({"a": source})
    assert chain(caught.value) == [caught.value]
    assert time.monotonic() - started < 10
    assert not r2.objects and not r2.uploads


def test_request_ends_when_its_file_gets_shorter(r2: R2StandIn, tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.write_bytes(content(1000))
    upload = r2_objects._Source("a", source)
    source.write_bytes(b"x")
    objects = location()._objects
    with (
        r2_objects._Body(upload, 0, 1000, lambda: None) as body,
        pytest.raises(ValueError, match="changed during its upload"),
    ):
        objects._request("put_object", Key="a", Body=body, ContentLength=1000)
    assert not r2.objects


def test_download_never_mixes_two_versions(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = location()
    files.upload({"d/a": content(3 * PART), "new": bytes(3 * PART)})
    reply = r2.reply

    def replaced(action: str, *rest: object) -> object:
        if action == "GetObject" and r2.count("GetObject") == 2:
            r2.objects["training/d/a"] = r2.objects["training/new"]
        return reply(action, *rest)  # type: ignore[arg-type]  # The arguments pass unchanged.

    monkeypatch.setattr(r2, "reply", replaced)
    with pytest.raises(ProviderUnavailable, match="changed during its download"):
        files.download("d", tmp_path)
    assert not any(tmp_path.iterdir())


def test_download_does_not_follow_a_link_out_of_its_folder(r2: R2StandIn, tmp_path: Path) -> None:
    files = location()
    files.upload({"d/link/a": b"x"})
    (tmp_path / "target").mkdir()
    (tmp_path / "target/link").symlink_to(tmp_path)
    with pytest.raises(ValueError, match="leaves"):
        files.download("d", tmp_path / "target")
    assert not (tmp_path / "a").exists()


class Ended(Exception):
    pass


@pytest.mark.parametrize("action", ["UploadPart", "GetObject"])
def test_check_ends_a_transfer_between_its_parts(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    source, target = tmp_path / "source", tmp_path / "target/a"
    source.write_bytes(content(50 * PART))
    location().upload({"there": source})
    before, reply = r2.count(action), r2.reply

    def slow_reply(*arguments: object) -> object:
        time.sleep(0.03)
        return reply(*arguments)  # type: ignore[arg-type]  # The arguments pass unchanged.

    def check() -> None:
        if r2.count(action) >= before + 2:
            raise Ended

    monkeypatch.setattr(r2, "reply", slow_reply)
    objects = location()._objects
    with pytest.raises(Ended):
        if action == "UploadPart":
            objects.upload({"new": source}, check=check)
        else:
            objects.download({"there": target}, check=check)
    end = time.monotonic() + 10
    while any(thread.name.startswith("forge-r2") for thread in threading.enumerate()):
        assert time.monotonic() < end, "The threads of an ended transfer still run"
        time.sleep(0.01)
    assert r2.count(action) < before + 50
    assert list(r2.objects) == ["training/there"]
    assert r2.count("AbortMultipartUpload") == (action == "UploadPart")
    assert not target.parent.exists() or not any(target.parent.iterdir())


def test_no_part_starts_after_the_abort(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, reply = tmp_path / "source", r2.reply
    source.write_bytes(content(50 * PART))

    def slow_reply(action: str, *rest: object) -> object:
        if action == "UploadPart":
            time.sleep(0.03)
        return reply(action, *rest)  # type: ignore[arg-type]  # The arguments pass unchanged.

    def check() -> None:
        if r2.count("UploadPart") >= 2:
            raise Ended

    aborts: list[int] = []
    end = r2_objects._Transfer.end

    def note_end(transfer: r2_objects._Transfer) -> None:
        aborts.append(r2.count("AbortMultipartUpload"))
        end(transfer)

    monkeypatch.setattr(r2, "reply", slow_reply)
    monkeypatch.setattr(r2_objects._Transfer, "end", note_end)
    with pytest.raises(Ended):
        location()._objects.upload({"new": source}, check=check)
    assert aborts[0] == 0 and r2.count("AbortMultipartUpload") == 1


def test_a_stop_inside_of_boto3_is_not_repeated(
    r2: R2StandIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    stops = []

    def limit() -> Callable[[], None]:
        def check() -> None:
            # Over HTTPS, urllib3 is the first to read the body.
            if any("urllib3" in frame.filename for frame in traceback.extract_stack()):
                stops.append(1)
                raise ProviderUnavailable("The transfer to or from R2 is too slow")

        return check

    monkeypatch.setattr(r2_objects, "_time_limit", limit)
    with pytest.raises(ProviderUnavailable, match="too slow") as caught:
        location().upload({"a": b"x"})
    assert len(stops) == 1 and chain(caught.value) == [caught.value]
    assert not r2.objects


def test_a_slow_answer_meets_the_time_limit(r2: R2StandIn, monkeypatch: pytest.MonkeyPatch) -> None:
    files = location()
    files.upload({"a": content(PART), "b": content(5 * PART)}, overwrite=True)
    # The whole answer takes 4 seconds.
    r2.pause = 0.2
    monkeypatch.setattr(r2_objects, "_PART_SECONDS", 0.5)
    started = time.monotonic()
    with pytest.raises(ProviderUnavailable, match="too slow"):
        files.read("b")
    assert time.monotonic() - started < 2


def test_a_slow_transfer_has_a_time_limit(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = location()
    files.upload({"d/a": b"x"})
    monkeypatch.setattr(r2_objects, "_PART_SECONDS", -1.0)
    with pytest.raises(ProviderUnavailable, match="too slow"):
        files.upload({"b": b"x"})
    with pytest.raises(ProviderUnavailable, match="too slow"):
        files.download("d", tmp_path)


def chain(error: BaseException | None) -> list[BaseException]:
    found = []
    while error is not None:
        found.append(error)
        error = error.__cause__ or error.__context__
    return found


def refusal(files: R2Location, message: str) -> None:
    """Check that no request passes as a missing file or an outage, and that no secret shows."""
    calls: tuple[Callable[[], None], ...] = (
        lambda: files.upload({"b": b"x"}),
        lambda: files.upload({"b": content(2 * PART)}, overwrite=True),
        lambda: files.remove("a"),
    )
    for call in calls:
        with pytest.raises(ProviderRefused, match=message) as caught:
            call()
        for error in chain(caught.value):
            for private in (KEY_ID, SECRET, "Signature=", "private-response-text", "http"):
                assert private not in f"{error} {error!r} {vars(error)}"
        assert repr(BUCKET) in str(caught.value)


def test_refusals_name_the_bucket_and_the_action(r2: R2StandIn) -> None:
    files = location()
    files.upload({"a": b"x"})
    r2.can_write = False
    refusal(files, r"(PutObject|CreateMultipartUpload|DeleteObject) in bucket .*Read & Write")
    assert files.read("a") == b"x"
    wrong = location(secret="another secret")
    refusal(wrong, "SignatureDoesNotMatch. The secret access key does not belong")
    for read in (wrong.read, wrong.list):
        with pytest.raises(ProviderRefused, match="SignatureDoesNotMatch"):
            read("a")
    # One request each, because another one gets the same answer.
    assert r2.count("GetObject") == 2 and r2.count("ListObjectsV2") == 1


@pytest.mark.parametrize(
    ("status", "code", "message"),
    [
        (401, "Unauthorized", "Unauthorized.*not expired"),
        (403, "ExpiredRequest", "The credentials have expired"),
        (400, "ExpiredToken", "The credentials have expired"),
        (409, "ObjectLockedByBucketPolicy", "lock rule"),
        (400, "<b>odd</b>", "It answered status 400$"),
    ],
)
def test_a_refusal_says_why(r2: R2StandIn, status: int, code: str, message: str) -> None:
    # boto3 itself repeats a request after ExpiredToken.
    r2.faults = [Fault("GetObject", status=status, code=code)] * 3
    with pytest.raises(ProviderRefused, match=message):
        location().read("a")


@pytest.mark.parametrize("body", [b"", b"<Error><Message>private-response-text</Message></Error>"])
def test_an_answer_without_a_code_is_a_refusal(
    r2: R2StandIn, monkeypatch: pytest.MonkeyPatch, body: bytes
) -> None:
    monkeypatch.setattr(r2, "reply", lambda *_: Reply(body, status=400))
    refusal(location(), "It answered status 400|It answered 400")


def test_an_error_of_boto3_itself_stays_inside(r2: R2StandIn) -> None:
    with pytest.raises(RuntimeError, match="HeadObject in bucket .*ParamValidation") as caught:
        location()._objects._request("head_object", Key="")
    assert chain(caught.value) == [caught.value]
    assert not r2.requests


def test_only_a_missing_key_is_a_missing_file(r2: R2StandIn) -> None:
    files = location()
    assert files.read("a") is None
    r2.faults = [Fault("GetObject", status=404, code="NotFound")]
    with pytest.raises(ProviderRefused, match="GetObject in bucket .*NotFound"):
        files.read("a")


def test_a_file_that_r2_cannot_hold_is_a_wrong_value(r2: R2StandIn) -> None:
    r2.faults = [Fault("PutObject", status=400, code="InvalidObjectName")]
    with pytest.raises(ValueError, match="cannot save training/a"):
        location().upload({"a": b"x"})


def test_identity_is_the_name_of_an_existing_folder(r2: R2StandIn) -> None:
    fields = {"account": ACCOUNT, "bucket": BUCKET, "root": "training", "jurisdiction": "default"}
    files = location()
    assert files.identity == fields
    assert (files.kind, files.settle_seconds) == ("r2-bucket", 30)
    with pytest.raises(ValueError, match="no bucket 'other-files'"):
        _ = location(bucket="other-files").identity


def test_each_jurisdiction_has_its_endpoint() -> None:
    bucket = R2Bucket(account=ACCOUNT, bucket=BUCKET)
    assert bucket.endpoint == f"https://{ACCOUNT}.r2.cloudflarestorage.com"
    assert bucket.key("a/b") == "a/b"
    european = bucket.model_copy(update={"jurisdiction": "eu"})
    assert european.endpoint == f"https://{ACCOUNT}.eu.r2.cloudflarestorage.com"


@pytest.mark.parametrize(
    "change",
    [
        {"account": "evil.example/"},
        {"bucket": "a/b"},
        {"root": "/a"},
        {"root": "a/../b"},
        {"jurisdiction": "x"},
    ],
)
def test_a_name_that_could_lead_elsewhere_is_refused(change: dict[str, str]) -> None:
    with pytest.raises(ValidationError):
        R2Bucket.model_validate({"account": ACCOUNT, "bucket": BUCKET, **change})


def test_settings_for_aws_do_not_count(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = tmp_path / "broken"
    broken.write_text("this is no section")
    models = tmp_path / "models/s3/2099-01-01"
    models.mkdir(parents=True)
    (models / "service-2.json").write_text("{}")
    # As if they were in ~/.aws/models.
    monkeypatch.setattr("botocore.loaders.Loader.CUSTOMER_DATA_PATH", str(tmp_path / "models"))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as monitor:
        monitor.bind(("127.0.0.1", 0))
        monitor.settimeout(0.2)
        for name, value in {
            "AWS_PROFILE": "missing",
            "AWS_CONFIG_FILE": str(broken),
            "AWS_SHARED_CREDENTIALS_FILE": str(broken),
            "AWS_ACCESS_KEY_ID": "of-aws",
            "AWS_SECRET_ACCESS_KEY": "of-aws",
            "AWS_SESSION_TOKEN": "of-aws",
            "AWS_ENDPOINT_URL": "http://127.0.0.1:9",
            "AWS_USE_FIPS_ENDPOINT": "true",
            "AWS_USE_DUALSTACK_ENDPOINT": "true",
            "AWS_REQUEST_CHECKSUM_CALCULATION": "when_supported",
            "AWS_DEFAULTS_MODE": "wrong",
            "AWS_MAX_ATTEMPTS": "wrong",
            "AWS_CA_BUNDLE": " ",
            "AWS_DATA_PATH": str(tmp_path / "models"),
            "AWS_CSM_ENABLED": "true",
            "AWS_CSM_PORT": str(monitor.getsockname()[1]),
        }.items():
            monkeypatch.setenv(name, value)
        location().upload({"a": b"x"})
        with pytest.raises(TimeoutError):
            monitor.recv(1)
    assert r2.objects["training/a"].data == b"x"


def test_settings_of_the_machine_count(r2: R2StandIn, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("NO_PROXY", "no_proxy", "http_proxy"):
        monkeypatch.delenv(name, raising=False)
    # The server plays the proxy of a company network, the only way to the other host.
    monkeypatch.setattr(R2Bucket, "endpoint", "http://r2.invalid")
    monkeypatch.setenv("http_proxy", r2.endpoint)
    location().upload({"a": b"x"})
    assert r2.objects["training/a"].data == b"x"
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/missing/bundle.pem")
    monkeypatch.setattr(R2Bucket, "endpoint", r2.endpoint)
    client = location()._objects._client
    assert client._endpoint.http_session._verify == "/missing/bundle.pem"


def test_key_comes_from_two_variables() -> None:
    names = ("FORGE_R2_ACCESS_KEY_ID", "FORGE_R2_SECRET_ACCESS_KEY")
    environment = dict(zip(names, (KEY_ID, f"{SECRET}\n"), strict=True))
    assert ParentKey.from_environment(environment) == ParentKey(KEY_ID, SECRET)
    with pytest.raises(RuntimeError, match=f"{names[0]} and {names[1]} are not set"):
        ParentKey.from_environment({"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x"})
    with pytest.raises(RuntimeError, match=f"key, and {names[1]} is not set") as caught:
        ParentKey.from_environment({**environment, names[1]: " "})
    assert KEY_ID not in str(caught.value)


def test_a_missing_boto3_has_one_clear_error() -> None:
    code = f"""
import sys
sys.modules["boto3"] = None
import mivern_forge
from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.r2_credentials import ParentKey
from mivern_forge.compute.r2_objects import R2Bucket
assert "botocore" not in sys.modules
try:
    R2Location(R2Bucket(account={ACCOUNT!r}, bucket="files"), ParentKey("a", "b"))
except RuntimeError as error:
    assert str(error) == "Files in R2 need the boto3 package. Install mivern-forge[vast]"
else:
    raise SystemExit("no error")
"""
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)


def test_an_artifact_makes_the_round_trip(r2: R2StandIn, tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    (source / "weights.bin").write_bytes(content(2 * PART))
    contracts = ContractRegistry()
    contracts.register("example.weights/v1", lambda root, manifest: None)
    draft = ArtifactDraft(
        kind="weights",
        contract="example.weights/v1",
        files={"weights.bin": "application/octet-stream"},
    )
    producer = Producer(
        operation="example.weights@1",
        code_sha256="1" * 64,
        environment_sha256="2" * 64,
        task_key="3" * 64,
    )
    store = FileArtifactStore(tmp_path / "store", contracts)
    ref = store.publish(draft, source, producer, (), "first", "weights")
    folder, manifest = store.read(ref)

    files = location()
    copy = upload_copy(files, folder, ref, manifest, lambda: None)
    puts = len(r2.requests)
    assert upload_copy(files, folder, ref, manifest, lambda: None) == copy
    assert {action for action, _ in r2.requests[puts:]} == {"ListObjectsV2"}
    fetch_copy(files, tmp_path / "other", copy, manifest, lambda: None)
    assert holds_copy(tmp_path / "other", ref)

    damaged = r2.objects[f"training/{copy.path}/payload/weights.bin"]
    r2.objects[f"training/{copy.path}/payload/weights.bin"] = replace(
        damaged, data=bytes(len(damaged.data))
    )
    with pytest.raises(ValueError, match="digest"):
        fetch_copy(files, tmp_path / "third", copy, manifest, lambda: None)


def test_table_above_default_limit_makes_the_round_trip(
    r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    root = tmp_path.resolve()
    source = root / "source"
    source.mkdir()
    pq.write_table(pa.table({"id": [0, 1]}), source / "0000.parquet")
    monkeypatch.setattr(table_format, "MAX_TABLE_BYTES", 1)
    contracts = ContractRegistry()
    contracts.register(table_format.TABLE_CONTRACT, table_format.validate_table)
    draft = table_format.dump_table(
        TableExport(source), root / "table", root, limits=ArtifactLimits(max_bytes=1024**2)
    )
    producer = Producer(
        operation="example.table@1",
        code_sha256="1" * 64,
        environment_sha256="2" * 64,
        task_key="3" * 64,
    )
    store = FileArtifactStore(root / "store", contracts)
    ref = store.publish(draft, root / "table", producer, (), "first", "table")
    folder, manifest = store.read(ref)
    files = location()
    remote = upload_copy(files, folder, ref, manifest, lambda: None)
    assert f"training/{remote.path}/payload/table.json" in r2.objects

    returned = FileArtifactStore(root / "returned", contracts)
    copy = fetch_copy(files, returned.root, remote, manifest, lambda: None)
    payload, _ = returned.read(copy)
    assert table_format.open_table(payload).describe().rows == 2


def test_saved_location_has_no_secret(r2: R2StandIn) -> None:
    files = location()
    # A location needs no provider.
    saved = RemoteTarget(cast(ComputeProvider, None), files, 0).location
    assert (saved.kind, saved.fields) == ("r2-bucket", files.identity)
    for private in (KEY_ID, SECRET):
        assert private not in f"{saved!r} {files!r} {vars(files)} {ParentKey(KEY_ID, SECRET)!r}"


def _send(method: str, url: str, body: bytes | None = None) -> bytes:
    with urlopen(Request(url, body, method=method), timeout=10) as answer:
        found: bytes = answer.read()
        return found


def test_a_signed_address_works_for_its_file_and_method_only(r2: R2StandIn) -> None:
    files = location()
    files.upload({"one.txt": b"one", "two.txt": b"two"})
    get = files.sign_url("GET", "one.txt", timedelta(hours=1))
    put = files.sign_url("PUT", "one.txt", timedelta(days=7))
    assert SECRET not in get + put
    assert _send("GET", get) == b"one"
    for content in (b"new", b"newer"):
        _send("PUT", put, content)
        assert _send("GET", get) == content
    for method, url in (("PUT", get), ("GET", put), ("GET", get.replace("one.txt", "two.txt"))):
        with pytest.raises(HTTPError) as refused:
            _send(method, url, b"x" if method == "PUT" else None)
        assert refused.value.code == 403
        refused.value.close()
    assert files.read("two.txt") == b"two"


def test_a_signed_address_expires(r2: R2StandIn, monkeypatch: pytest.MonkeyPatch) -> None:
    files = location()
    files.upload({"one.txt": b"one"})
    url = files.sign_url("GET", "one.txt", timedelta(minutes=1))
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now + 61)
    with pytest.raises(HTTPError) as refused:
        _send("GET", url)
    assert refused.value.code == 403
    refused.value.close()


@pytest.mark.parametrize(
    "expires", [timedelta(0), timedelta(milliseconds=500), timedelta(days=7, seconds=1)]
)
def test_a_lifetime_that_r2_refuses_is_a_wrong_value(r2: R2StandIn, expires: timedelta) -> None:
    with pytest.raises(ValueError, match="1 s to 7 days"):
        location().sign_url("GET", "one.txt", expires)
