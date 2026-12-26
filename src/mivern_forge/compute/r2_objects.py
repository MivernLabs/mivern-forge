"""Send the requests for the objects of one R2 bucket.

No error of boto3 leaves this module, not even as the cause of another one. Such an error keeps the
request or the answer, and both can repeat the credentials.
"""

from __future__ import annotations

import base64
import hashlib
import io
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from contextlib import suppress
from functools import partial
from pathlib import Path
from threading import Event
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, TypeVar

from pydantic import Field, field_validator

from mivern_forge.compute.r2_credentials import ParentKey
from mivern_forge.compute.records import ComputeRecord
from mivern_forge.compute.remote import Content, ProviderRefused, ProviderUnavailable
from mivern_forge.pipeline.artifacts import relative_path

if TYPE_CHECKING:
    from _typeshed import WriteableBuffer

T = TypeVar("T")

_CONNECT_SECONDS = 10
_ANSWER_SECONDS = 60
# How often boto3 sends a request that got no answer or a temporary error.
_ATTEMPTS = 3
# How long one file or part may take, with its repeats. A slower link than about 110 KB/s for each
# of the threads cannot finish a part in that time.
_PART_SECONDS = 600.0
_THREADS = 8
_POLL_SECONDS = 0.1
_CHUNK_BYTES = 1024 * 1024
# A larger file goes in parts of this size. R2 takes at most 10,000 parts, all of one size but the
# last, so the parts of a file above 625 GiB are larger.
_PART_BYTES = 64 * 1024 * 1024
_MAX_PARTS = 10_000
# Each upload gets an ID of its own, which tells a write without an answer from one of another client.
_WRITE_ID = "forge-write-id"

_REASONS = {
    "ExpiredRequest": "The credentials have expired",
    "ExpiredToken": "The credentials have expired",
    "NotEntitled": "The account has no R2 subscription",
    "ObjectLockedByBucketPolicy": "A lock rule of the bucket protects the file",
    "RequestTimeTooSkewed": "The clock of this machine is wrong",
    "SignatureDoesNotMatch": "The secret access key does not belong to the access key ID",
}
_NO_RIGHT = "This needs an Object Read & Write key for the bucket that has not expired"
# The transfer was damaged or cut, or its parts are gone, so a new upload can work.
_TEMPORARY = ("BadDigest", "ClientDisconnect", "IncompleteBody", "NoSuchUpload", "RequestTimeout")
_BAD_FILE = ("EntityTooLarge", "InvalidObjectName", "KeyTooLongError")


class R2Bucket(ComputeRecord):
    """A folder of a bucket. Another account, jurisdiction, bucket or root is another location."""

    account: str = Field(pattern=r"^[0-9a-f]{32}$")
    bucket: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$")
    root: str = ""
    jurisdiction: Literal["default", "eu", "us", "fedramp"] = "default"

    @field_validator("root")
    @classmethod
    def root_is_a_folder(cls, value: str) -> str:
        return relative_path(value) if value else value

    @property
    def endpoint(self) -> str:
        place = "" if self.jurisdiction == "default" else f".{self.jurisdiction}"
        return f"https://{self.account}{place}.r2.cloudflarestorage.com"

    def key(self, path: str) -> str:
        path = relative_path(path)
        return f"{self.root}/{path}" if self.root else path


class _ConditionFailed(Exception):
    """An object with this key exists, or the object is not the expected one any more."""


class _UploadGone(Exception):
    """R2 has completed or aborted this multipart upload."""


class _Stopped(Exception):
    """The transfer of this request has ended."""


class _Object(NamedTuple):
    size: int
    etag: str
    write_id: str | None


def _time_limit() -> Callable[[], None]:
    end = time.monotonic() + _PART_SECONDS

    def check() -> None:
        if time.monotonic() > end:
            raise ProviderUnavailable("The transfer to or from R2 is too slow")

    return check


class _Transfer:
    """Run the requests of one upload or download on a few threads, and end them together.

    An exception from ``check`` ends the transfer. The threads then stop within their files or
    parts, and nobody waits for them.
    """

    def __init__(self, check: Callable[[], None] | None) -> None:
        self._check = check
        self._ended = Event()
        self._threads = ThreadPoolExecutor(_THREADS, thread_name_prefix="forge-r2")

    def __enter__(self) -> _Transfer:
        self.check()
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self._ended.set()
        self._threads.shutdown(wait=False, cancel_futures=True)

    def check(self) -> None:
        if self._check is not None:
            self._check()

    def run(self, tasks: Iterable[Callable[[], T]]) -> list[T]:
        """Return the results in order. The first exception ends the wait."""
        futures = [self._threads.submit(task) for task in tasks]
        pending = set(futures)
        while pending:
            done, pending = wait(pending, _POLL_SECONDS, FIRST_EXCEPTION)
            for future in done:
                future.result()
            self.check()
        return [future.result() for future in futures]

    def limit(self) -> Callable[[], None]:
        """Return a check for one file or part, whose time starts now."""
        in_time = _time_limit()

        def check() -> None:
            if self._ended.is_set():
                raise _Stopped
            in_time()

        return check


class _Body(io.RawIOBase):
    """A part of a file as the body of a request, which can be sent again."""

    def __init__(self, source: Content, start: int, size: int, limit: Callable[[], None]) -> None:
        self._file = io.BytesIO(source) if isinstance(source, bytes) else source.open("rb")
        self._start = start
        self._size = size
        self._limit = limit
        self.seek(0)

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._file.tell() - self._start

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.tell(), io.SEEK_END: self._size}[whence]
        return self._file.seek(self._start + base + offset) - self._start

    def readinto(self, buffer: WriteableBuffer) -> int:
        self._limit()
        view = memoryview(buffer).cast("B")
        return self._file.readinto(view[: max(0, self._size - self.tell())])

    def md5(self) -> str:
        """Return the digest that R2 compares with the bytes that it received."""
        digest = hashlib.md5(usedforsecurity=False)
        while chunk := self.read(_CHUNK_BYTES):
            digest.update(chunk)
        self.seek(0)
        return base64.b64encode(digest.digest()).decode()

    def close(self) -> None:
        self._file.close()
        super().close()


class R2Objects:
    """The files below the root of one bucket, by their path from it.

    Every method raises ProviderUnavailable if R2 does not answer, ProviderRefused if the key may
    not do the request, and ValueError if there is no such bucket.
    """

    def __init__(self, bucket: R2Bucket, key: ParentKey) -> None:
        self._bucket = bucket
        self._client = _open_client(bucket, key)

    def check_bucket(self) -> None:
        self._request("list_objects_v2", MaxKeys=1)

    def list(self, path: str) -> dict[str, int]:
        """Return the size of each file below a folder. A key that is no normal path is no file."""
        root = f"{self._bucket.root}/" if self._bucket.root else ""
        found = {}
        for key, size in self._keys(path):
            with suppress(ValueError):
                found[relative_path(key.removeprefix(root))] = size
        return found

    def read(self, path: str) -> bytes | None:
        content = io.BytesIO()
        try:
            self._receive(content, _time_limit(), Key=self._bucket.key(path))
        except FileNotFoundError:
            return None
        return content.getvalue()

    def upload(
        self,
        files: Mapping[str, Content],
        *,
        overwrite: bool = False,
        check: Callable[[], None] | None = None,
    ) -> None:
        """Save files. Without ``overwrite``, save those that are new and then raise FileExistsError.

        A file appears whole or not at all. R2 compares the MD5 of each request with its content.
        """
        small, large = {}, {}
        with _Transfer(check) as transfer:
            for path, source in files.items():
                size = len(source) if isinstance(source, bytes) else source.stat().st_size
                if size > _PART_BYTES:
                    large[path] = (source, size)
                else:
                    small[path] = partial(self._put, transfer, path, source, size, overwrite)
            saved = dict(zip(small, transfer.run(small.values()), strict=True))
            # The parts of one file keep all threads busy, so the large files go one by one.
            for path, (source, size) in large.items():
                saved[path] = self._put_in_parts(transfer, path, source, size, overwrite)
        for path, new in saved.items():
            if not new:
                raise FileExistsError(f"{path} exists already")

    def download(
        self, files: Mapping[str, Path], *, check: Callable[[], None] | None = None
    ) -> None:
        """Copy each file to its local path. They appear when all of them are complete."""
        temporary = {
            path: target.with_name(f".{uuid.uuid4().hex}") for path, target in files.items()
        }
        try:
            with _Transfer(check) as transfer:
                found = transfer.run([partial(self._head, path) for path in files])
                parts = []
                for (path, local), item in zip(temporary.items(), found, strict=True):
                    local.parent.mkdir(parents=True, exist_ok=True)
                    with local.open("xb") as output:
                        output.truncate(item.size)
                    parts += [
                        partial(self._get_part, transfer, path, item.etag, local, start, size)
                        for start, size in _parts(item.size)
                    ]
                transfer.run(parts)
            for path, target in files.items():
                temporary[path].replace(target)
        finally:
            for local in temporary.values():
                local.unlink(missing_ok=True)

    def remove(self, path: str) -> None:
        self._delete(self._bucket.key(path))

    def remove_folder(self, path: str) -> None:
        with _Transfer(None) as transfer:
            transfer.run([partial(self._delete, key) for key, _ in self._keys(path)])

    def _delete(self, key: str) -> None:
        with suppress(FileNotFoundError):
            self._request("delete_object", Key=key)

    def _keys(self, path: str) -> Iterator[tuple[str, int]]:
        arguments = {"Prefix": f"{self._bucket.key(path)}/"}
        while True:
            page = self._request("list_objects_v2", **arguments)
            for item in page.get("Contents", ()):
                yield item["Key"], item["Size"]
            if not page["IsTruncated"]:
                return
            arguments["ContinuationToken"] = page["NextContinuationToken"]

    def _head(self, path: str) -> _Object:
        found = self._request("head_object", Key=self._bucket.key(path))
        return _Object(found["ContentLength"], found["ETag"], found["Metadata"].get(_WRITE_ID))

    def _put(
        self, transfer: _Transfer, path: str, source: Content, size: int, overwrite: bool
    ) -> bool:
        """Upload a file in one request. Return False if another write made it before."""
        write_id = uuid.uuid4().hex
        with _Body(source, 0, size, transfer.limit()) as body:
            try:
                self._request(
                    "put_object",
                    Key=self._bucket.key(path),
                    Body=body,
                    ContentLength=size,
                    ContentMD5=body.md5(),
                    Metadata={_WRITE_ID: write_id},
                    **_condition(overwrite),
                )
            except _ConditionFailed:
                return self._is_ours(path, write_id)
        return True

    def _put_in_parts(
        self, transfer: _Transfer, path: str, source: Content, size: int, overwrite: bool
    ) -> bool:
        write_id = uuid.uuid4().hex
        key = self._bucket.key(path)
        if not overwrite:
            # This saves the upload of the parts. Only the condition at the end counts for a file
            # that appears in the meantime.
            with suppress(FileNotFoundError):
                self._head(path)
                return False
        answer = self._request("create_multipart_upload", Key=key, Metadata={_WRITE_ID: write_id})
        upload_id = answer["UploadId"]
        try:
            tags = transfer.run(
                partial(self._put_part, transfer, key, upload_id, number, source, start, length)
                for number, (start, length) in enumerate(_parts(size), 1)
            )
            parts = [{"PartNumber": number, "ETag": tag} for number, tag in enumerate(tags, 1)]
            try:
                self._request(
                    "complete_multipart_upload",
                    Key=key,
                    UploadId=upload_id,
                    MultipartUpload={"Parts": parts},
                    **_condition(overwrite),
                )
            except _ConditionFailed:
                return self._is_ours(path, write_id)
            except _UploadGone:
                # The first completion can have worked without an answer.
                if not self._is_ours(path, write_id):
                    raise ProviderUnavailable(f"R2 did not save {path}") from None
            return True
        except BaseException:
            # R2 removes the parts of a killed process itself, after 7 days by default.
            with suppress(Exception):
                self._request("abort_multipart_upload", Key=key, UploadId=upload_id)
            raise

    def _put_part(
        self,
        transfer: _Transfer,
        key: str,
        upload_id: str,
        number: int,
        source: Content,
        start: int,
        size: int,
    ) -> str:
        with _Body(source, start, size, transfer.limit()) as body:
            answer = self._request(
                "upload_part",
                Key=key,
                UploadId=upload_id,
                PartNumber=number,
                Body=body,
                ContentLength=size,
                ContentMD5=body.md5(),
            )
        return str(answer["ETag"])

    def _is_ours(self, path: str, write_id: str) -> bool:
        try:
            return self._head(path).write_id == write_id
        except FileNotFoundError:
            raise ProviderUnavailable(f"{path} was removed during its upload") from None

    def _get_part(
        self, transfer: _Transfer, path: str, etag: str, local: Path, start: int, size: int
    ) -> None:
        # Another thread can have ended the transfer and removed the file, so do not create it.
        with local.open("r+b") as output:
            try:
                self._receive(
                    output,
                    transfer.limit(),
                    start,
                    Key=self._bucket.key(path),
                    IfMatch=etag,
                    Range=f"bytes={start}-{start + size - 1}",
                )
            except _ConditionFailed:
                raise ProviderUnavailable(f"{path} changed during its download") from None

    def _receive(
        self,
        output: io.BytesIO | io.BufferedRandom,
        limit: Callable[[], None],
        start: int = 0,
        **arguments: object,
    ) -> None:
        """Write an object to ``output``. boto3 does not repeat a request whose content broke off."""
        from botocore.exceptions import BotoCoreError
        from urllib3.exceptions import HTTPError

        for _ in range(_ATTEMPTS):
            limit()
            body = self._request("get_object", **arguments)["Body"]
            output.seek(start)
            try:
                while chunk := body.read(_CHUNK_BYTES):
                    limit()
                    output.write(chunk)
                output.flush()
                return
            except (BotoCoreError, HTTPError):
                pass
            finally:
                body.close()
        raise ProviderUnavailable("R2 did not send a whole file")

    def _request(self, action: str, **arguments: object) -> Any:  # boto3 has no types.
        from botocore import exceptions as sdk
        from botocore.parsers import ResponseParserError

        try:
            return getattr(self._client, action)(Bucket=self._bucket.bucket, **arguments)
        except sdk.ClientError as error:
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            code = str(error.response["Error"]["Code"])
        except (sdk.ConnectionError, sdk.HTTPClientError, ResponseParserError):
            status, code = 0, ""
        # Outside of the handlers, so that the new error does not keep the one of boto3.
        raise self._failure(action, status, code, arguments.get("Key"))

    def _failure(self, action: str, status: int, code: str, key: object) -> Exception:
        """Translate an answer. Only its code is safe to show."""
        name = "".join(word.capitalize() for word in action.split("_"))
        place = f"{name} in bucket {self._bucket.bucket!r}"
        if status == 412:
            return _ConditionFailed()
        if code == "NoSuchUpload" and action == "complete_multipart_upload":
            return _UploadGone()
        if code == "NoSuchBucket":
            return ValueError(f"R2 has no bucket {self._bucket.bucket!r} in this account")
        if status in (0, 408, 429) or status >= 500 or code in _TEMPORARY:
            return ProviderUnavailable(f"R2 did not confirm {place}")
        if status == 404:  # The answer to a HEAD has no code.
            return FileNotFoundError(f"R2 has no file {key}")
        if code in _BAD_FILE:
            return ValueError(f"R2 cannot save {key}. Its name is too long or it is too large")
        answer = code if code.isalnum() else f"status {status}"
        reason = _REASONS.get(code, _NO_RIGHT if status in (401, 403) else None)
        message = f"R2 refused {place}. It answered {answer}"
        return ProviderRefused(message if reason is None else f"{message}. {reason}")


def _condition(overwrite: bool) -> dict[str, str]:
    return {} if overwrite else {"IfNoneMatch": "*"}


def _parts(size: int) -> list[tuple[int, int]]:
    """Return the start and the size of each part of a file. An empty file has none."""
    length = max(_PART_BYTES, -(-size // _MAX_PARTS))
    return [(start, min(length, size - start)) for start in range(0, size, length)]


def _open_client(bucket: R2Bucket, key: ParentKey) -> Any:  # boto3 has no types.
    try:
        from boto3.session import Session
        from botocore.config import Config
        from botocore.session import Session as Settings
    except ModuleNotFoundError as error:
        raise RuntimeError(
            "Files in R2 need the boto3 package. Install mivern-forge[vast]"
        ) from error
    # The settings of the user for AWS, such as a profile or another endpoint, do not count here.
    nothing = (None, None, None, None)
    settings = Settings(session_vars={"profile": nothing, "config_file": nothing})
    return Session(botocore_session=settings).client(
        "s3",
        endpoint_url=bucket.endpoint,
        region_name="auto",
        aws_access_key_id=key.access_key_id,
        aws_secret_access_key=key.secret_access_key,
        config=Config(
            connect_timeout=_CONNECT_SECONDS,
            read_timeout=_ANSWER_SECONDS,
            retries={"mode": "standard", "total_max_attempts": _ATTEMPTS},
            max_pool_connections=2 * _THREADS,
            s3={"addressing_style": "path"},
            use_dualstack_endpoint=False,
            use_fips_endpoint=False,
            # Otherwise boto3 adds a CRC32 after a chunked body, which R2 does not document. The
            # MD5 of each upload is documented.
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
