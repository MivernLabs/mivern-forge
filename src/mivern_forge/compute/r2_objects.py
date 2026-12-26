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
from datetime import timedelta
from functools import partial
from pathlib import Path
from threading import Event
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, TypeVar

from pydantic import Field, field_validator

from mivern_forge.compute.r2_credentials import ParentKey, SignedKey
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
# The time limit is checked after each piece of an answer, so a slow answer needs small ones.
_PIECE_BYTES = 64 * 1024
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
_NOT_SIGNED = "The temporary key of this attempt does not cover the request, or it has expired"
# The transfer was damaged or cut, or its parts are gone, so a new upload can work.
_TEMPORARY = ("BadDigest", "ClientDisconnect", "IncompleteBody", "NoSuchUpload", "RequestTimeout")
# The longest lifetime of a signed address that R2 accepts.
_LONGEST_URL = timedelta(days=7)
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


class _BodyFailed(BaseException):
    """Carry an error out of the body of a request. boto3 repeats a request after any Exception."""

    def __init__(self, error: Exception) -> None:
        self.error = error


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
    parts, and nobody waits for them. R2 can still finish a write that it has received by then.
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
        self.end()

    def end(self) -> None:
        """Drop the requests that wait, and stop those that run."""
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


class _Source:
    """A file to upload, which has to stay as it is now until the upload ends."""

    def __init__(self, path: str, content: Content) -> None:
        self.path = path
        self._content = content
        self._state = self._now()
        self.size = self._state[0]

    def _now(self) -> tuple[int, int]:
        if isinstance(self._content, bytes):
            return len(self._content), 0
        found = self._content.stat()
        return found.st_size, found.st_mtime_ns

    def open(self) -> io.BytesIO | io.BufferedReader:
        content = self._content
        return io.BytesIO(content) if isinstance(content, bytes) else content.open("rb")

    def check(self) -> None:
        if self._now() != self._state:
            raise self.changed()

    def changed(self) -> ValueError:
        return ValueError(f"The source of {self.path} changed during its upload")


class _Body(io.RawIOBase):
    """A part of a file as the body of a request, which can be sent again."""

    def __init__(self, source: _Source, start: int, size: int, limit: Callable[[], None]) -> None:
        self._source = source
        self._file = source.open()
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
        try:
            return self._read(buffer)
        except Exception as error:  # noqa: BLE001 - boto3 must not see any error of the body
            raise _BodyFailed(error) from None

    def _read(self, buffer: WriteableBuffer) -> int:
        self._limit()
        view = memoryview(buffer).cast("B")[: max(0, self._size - self.tell())]
        count = self._file.readinto(view)
        if view and not count:
            raise self._source.changed()
        return count

    def md5(self) -> str:
        """Return the digest that R2 compares with the bytes that it received."""
        digest = hashlib.md5(usedforsecurity=False)
        chunk = memoryview(bytearray(_CHUNK_BYTES))
        while count := self._read(chunk):
            digest.update(chunk[:count])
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

    def __init__(self, bucket: R2Bucket, key: ParentKey | SignedKey) -> None:
        self._bucket = bucket
        self._no_right, self._reasons = _NO_RIGHT, _REASONS
        if isinstance(key, SignedKey):
            self._no_right = _NOT_SIGNED
            # R2 also says this when a temporary key has expired.
            self._reasons = {**_REASONS, "SignatureDoesNotMatch": _NOT_SIGNED}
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
            size = self._receive(content, _time_limit(), Key=self._bucket.key(path))
        except FileNotFoundError:
            return None
        # A longer answer that broke off can have left its bytes behind the ones of the last.
        return content.getvalue()[:size]

    def upload(
        self,
        files: Mapping[str, Content],
        *,
        overwrite: bool = False,
        check: Callable[[], None] | None = None,
    ) -> None:
        """Save files. Without ``overwrite``, save those that are new and then raise FileExistsError.

        A file appears whole or not at all. R2 compares the MD5 of each request with its content.
        Raise ValueError if a source changes during its upload.

        An upload that ends with an exception can have saved some files. One whose request R2 had
        received by then can still appear after the return.
        """
        sources = [_Source(path, content) for path, content in files.items()]
        small = [source for source in sources if source.size <= _PART_BYTES]
        large = [source for source in sources if source.size > _PART_BYTES]
        with _Transfer(check) as transfer:
            new = transfer.run(partial(self._put, transfer, item, overwrite) for item in small)
            # The parts of one file keep all threads busy, so the large files go one by one.
            new += [self._put_in_parts(transfer, item, overwrite) for item in large]
        saved = {item.path: is_new for item, is_new in zip((*small, *large), new, strict=True)}
        for path, is_new in saved.items():
            if not is_new:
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

    def sign_url(self, method: Literal["GET", "PUT"], path: str, expires: timedelta) -> str:
        """Return an address that gets or replaces one file without a key, until it expires."""
        if not timedelta(seconds=1) <= expires <= _LONGEST_URL:
            raise ValueError(f"An address for a file in R2 works for 1 s to 7 days, not {expires}")
        address: str = self._client.generate_presigned_url(
            {"GET": "get_object", "PUT": "put_object"}[method],
            Params={"Bucket": self._bucket.bucket, "Key": self._bucket.key(path)},
            ExpiresIn=int(expires.total_seconds()),
        )
        return address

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

    def _put(self, transfer: _Transfer, source: _Source, overwrite: bool) -> bool:
        """Upload a file in one request. Return False if another write made it before."""
        write_id = uuid.uuid4().hex
        with _Body(source, 0, source.size, transfer.limit()) as body:
            digest = body.md5()
            source.check()
            try:
                self._request(
                    "put_object",
                    Key=self._bucket.key(source.path),
                    Body=body,
                    ContentLength=source.size,
                    ContentMD5=digest,
                    Metadata={_WRITE_ID: write_id},
                    **_condition(overwrite),
                )
            except _ConditionFailed:
                return self._is_ours(source.path, write_id)
        return True

    def _put_in_parts(self, transfer: _Transfer, source: _Source, overwrite: bool) -> bool:
        write_id = uuid.uuid4().hex
        path = source.path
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
                for number, (start, length) in enumerate(_parts(source.size), 1)
            )
            source.check()
            parts = [{"PartNumber": number, "ETag": tag} for number, tag in enumerate(tags, 1)]
            try:
                self._request(
                    "complete_multipart_upload",
                    Key=key,
                    UploadId=upload_id,
                    MultipartUpload={"Parts": parts},
                    **_condition(overwrite),
                )
            except (_ConditionFailed, _UploadGone):
                # A completion without an answer can have worked or failed. boto3 then sent it
                # again, and the upload was gone.
                if self._is_ours(path, write_id):
                    return True
                if overwrite:
                    raise ProviderUnavailable(f"R2 did not save {path}") from None
                return False
            return True
        except BaseException:
            transfer.end()  # A part that starts after the abort would stay in the bucket.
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
        source: _Source,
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
            raise ProviderUnavailable(f"R2 has no file {path} after its upload") from None

    def _get_part(
        self, transfer: _Transfer, path: str, etag: str, local: Path, start: int, size: int
    ) -> None:
        # Another thread can have ended the transfer and removed the file, so do not create it.
        with local.open("r+b") as output:
            try:
                received = self._receive(
                    output,
                    transfer.limit(),
                    start,
                    Key=self._bucket.key(path),
                    IfMatch=etag,
                    Range=f"bytes={start}-{start + size - 1}",
                )
            except _ConditionFailed:
                raise ProviderUnavailable(f"{path} changed during its download") from None
        if received != size:
            raise ProviderUnavailable(f"R2 sent {received} bytes of {path} and not {size}")

    def _receive(
        self,
        output: io.BytesIO | io.BufferedRandom,
        limit: Callable[[], None],
        start: int = 0,
        **arguments: object,
    ) -> int:
        """Write an object to ``output`` from ``start``, and return its size.

        boto3 does not repeat a request whose content broke off.
        """
        from botocore.exceptions import BotoCoreError
        from urllib3.exceptions import HTTPError

        for _ in range(_ATTEMPTS):
            limit()
            body = self._request("get_object", **arguments)["Body"]
            output.seek(start)
            try:
                while chunk := body.read(_PIECE_BYTES):
                    limit()
                    output.write(chunk)
                output.flush()
                return output.tell() - start
            except (BotoCoreError, HTTPError):
                pass
            finally:
                body.close()
        raise ProviderUnavailable("R2 did not send a whole file")

    def _request(self, action: str, **arguments: object) -> Any:  # boto3 has no types.
        from botocore import exceptions as sdk
        from botocore.parsers import ResponseParserError

        failure: Exception
        try:
            return getattr(self._client, action)(Bucket=self._bucket.bucket, **arguments)
        except _BodyFailed as stopped:
            failure = stopped.error
        except sdk.ClientError as error:
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            code = str(error.response.get("Error", {}).get("Code", ""))
            failure = self._failure(action, status, code, arguments.get("Key"))
        except (sdk.ConnectionError, sdk.HTTPClientError, ResponseParserError):
            failure = self._failure(action, 0, "", arguments.get("Key"))
        except Exception as error:  # noqa: BLE001 - any error of boto3 can repeat the request
            name = type(error).__name__
            failure = RuntimeError(f"boto3 cannot send {self._place(action)}. {name}")
        # Outside of the handlers, so that the new error does not keep the one of boto3.
        raise failure

    def _place(self, action: str) -> str:
        name = "".join(word.capitalize() for word in action.split("_"))
        return f"{name} in bucket {self._bucket.bucket!r}"

    def _failure(self, action: str, status: int, code: str, key: object) -> Exception:
        """Translate an answer. Only its code is safe to show."""
        place = self._place(action)
        if status == 412:
            return _ConditionFailed()
        if code == "NoSuchUpload" and action == "complete_multipart_upload":
            return _UploadGone()
        if code == "NoSuchBucket":
            return ValueError(f"R2 has no bucket {self._bucket.bucket!r} in this account")
        if status in (0, 408, 429) or status >= 500 or code in _TEMPORARY:
            return ProviderUnavailable(f"R2 did not confirm {place}")
        # The answer to a HEAD has no code.
        if code == "NoSuchKey" or (action == "head_object" and status == 404):
            return FileNotFoundError(f"R2 has no file {key}")
        if code in _BAD_FILE:
            return ValueError(f"R2 cannot save {key}. Its name is too long or it is too large")
        answer = code if code.isalnum() else f"status {status}"
        reason = self._reasons.get(code, self._no_right if status in (401, 403) else None)
        message = f"R2 refused {place}. It answered {answer}"
        return ProviderRefused(message if reason is None else f"{message}. {reason}")


def _condition(overwrite: bool) -> dict[str, str]:
    return {} if overwrite else {"IfNoneMatch": "*"}


def _parts(size: int) -> list[tuple[int, int]]:
    """Return the start and the size of each part of a file. An empty file has none."""
    length = max(_PART_BYTES, -(-size // _MAX_PARTS))
    return [(start, min(length, size - start)) for start in range(0, size, length)]


def _open_client(bucket: R2Bucket, key: ParentKey | SignedKey) -> Any:  # boto3 has no types.
    try:
        from boto3.session import Session
        from botocore.config import Config
        from botocore.configprovider import ConfigValueStore, ConstantProvider
        from botocore.loaders import Loader
        from botocore.session import Session as Settings
    except ModuleNotFoundError as error:
        raise RuntimeError(
            "Files in R2 need the boto3 package. Install mivern-forge[vast]"
        ) from error
    # The settings of the user for AWS do not count here. Each one has its default value, whatever
    # the variables and files for AWS say, and no such file is read. The settings of the machine for
    # every program stay valid, because a company network needs them. These are HTTPS_PROXY,
    # NO_PROXY and REQUESTS_CA_BUNDLE.
    settings = Settings()
    values = {name: default for name, (_, _, default, _) in Settings.SESSION_VARIABLES.items()}
    values.update(config_file=None, credentials_file=None)
    constants = {name: ConstantProvider(value) for name, value in values.items()}
    settings.register_component("config_store", ConfigValueStore(constants))
    builtin = Loader([Loader.BUILTIN_DATA_PATH], include_default_search_paths=False)
    settings.register_component("data_loader", builtin)
    return Session(botocore_session=settings).client(
        "s3",
        endpoint_url=bucket.endpoint,
        region_name="auto",
        aws_access_key_id=key.access_key_id,
        aws_secret_access_key=key.secret_access_key,
        aws_session_token=key.session_token if isinstance(key, SignedKey) else None,
        config=Config(
            connect_timeout=_CONNECT_SECONDS,
            read_timeout=_ANSWER_SECONDS,
            retries={"mode": "standard", "total_max_attempts": _ATTEMPTS},
            max_pool_connections=2 * _THREADS,
            s3={"addressing_style": "path"},
            # Otherwise boto3 adds a CRC32 after a chunked body, which R2 does not document. The
            # MD5 of each upload is documented.
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
