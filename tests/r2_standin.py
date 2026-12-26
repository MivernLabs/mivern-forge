"""A loopback server with the part of R2's S3 API that Forge uses.

It exists to check the requests of Forge, so it knows one bucket and refuses what Forge does not
send. It checks the signature of each request and the rights of a temporary key. A fault makes one
request go wrong.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import islice
from threading import Lock, Thread
from typing import Any, Literal
from urllib.parse import parse_qsl, quote, unquote, urlsplit
from xml.etree import ElementTree
from xml.sax.saxutils import escape

BUCKET = "forge-files"
KEY_ID = "0a1b2c3d4e5f60718293a4b5c6d7e8f9"
SECRET = "5ec2e7" * 10 + "abcd"
_META = "x-amz-meta-"
_READS = ("GetObject", "HeadObject", "ListObjectsV2")


@dataclass(frozen=True)
class Fault:
    """What happens to one request. Without a code or a cut the connection ends without an answer."""

    action: str
    # Whether the request had its effect.
    moment: Literal["before", "after"] = "before"
    status: int = 0
    code: str = ""
    # How many bytes of the answer arrive.
    cut: int | None = None


@dataclass(frozen=True)
class Stored:
    data: bytes
    etag: str
    metadata: dict[str, str]


class Refused(Exception):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status, self.code = status, code


@dataclass
class Reply:
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    status: int = 200


class R2StandIn:
    def __init__(self) -> None:
        self.endpoint = ""
        self.objects: dict[str, Stored] = {}
        self.uploads: dict[str, tuple[str, dict[str, str], dict[int, bytes]]] = {}
        # The action and the key of each request, in the order of their arrival.
        self.requests: list[tuple[str, str]] = []
        self.faults: list[Fault] = []
        self.can_write = True
        self.page_size = 1000
        # How long the server waits after each twentieth of an answer.
        self.pause = 0.0
        self.lock = Lock()

    def count(self, action: str) -> int:
        return sum(name == action for name, _ in self.requests)

    def fault(self, action: str, moment: str) -> Fault | None:
        for fault in self.faults:
            if (fault.action, fault.moment) == (action, moment):
                self.faults.remove(fault)
                return fault
        return None

    def reply(
        self, action: str, key: str, query: dict[str, str], headers: Mapping[str, str], body: bytes
    ) -> Reply:
        if action not in _READS and not self.can_write:
            raise Refused(403, "AccessDenied")
        if "content-md5" in headers:
            found = base64.b64encode(hashlib.md5(body).digest()).decode()
            if headers["content-md5"] != found:
                raise Refused(400, "BadDigest")
        elif action in ("PutObject", "UploadPart") and "X-Amz-Signature" not in query:
            raise Refused(400, "MissingDigest")
        stored = self.objects.get(key)
        if action == "CompleteMultipartUpload":
            self._upload(query)
        if headers.get("if-none-match") == "*" and stored is not None:
            self.uploads.pop(query.get("uploadId", ""), None)
            raise Refused(412, "PreconditionFailed")
        metadata = {name: value for name, value in headers.items() if name.startswith(_META)}
        match action:
            case "PutObject":
                self.objects[key] = Stored(body, _md5(body), metadata)
                return Reply(headers={"ETag": self.objects[key].etag})
            case "CreateMultipartUpload":
                upload = f"upload-{len(self.requests)}"
                self.uploads[upload] = (key, metadata, {})
                return Reply(_xml("InitiateMultipartUploadResult", UploadId=upload))
            case "UploadPart":
                self._upload(query)[2][int(query["partNumber"])] = body
                return Reply(headers={"ETag": _md5(body)})
            case "CompleteMultipartUpload":
                return self._complete(key, query, body)
            case "AbortMultipartUpload":
                self.uploads.pop(query["uploadId"], None)
                return Reply(status=204)
            case "DeleteObject":
                self.objects.pop(key, None)
                return Reply(status=204)
            case "ListObjectsV2":
                return self._list(query)
        if stored is None:
            raise Refused(404, "NoSuchKey")
        if headers.get("if-match", stored.etag) != stored.etag:
            raise Refused(412, "PreconditionFailed")
        reply = Reply(stored.data, {"ETag": stored.etag, **stored.metadata})
        if "range" in headers:
            first, last = map(int, headers["range"].removeprefix("bytes=").split("-"))
            reply.body, reply.status = stored.data[first : last + 1], 206
        return reply

    def _upload(self, query: dict[str, str]) -> tuple[str, dict[str, str], dict[int, bytes]]:
        if query["uploadId"] not in self.uploads:
            raise Refused(404, "NoSuchUpload")
        return self.uploads[query["uploadId"]]

    def _complete(self, key: str, query: dict[str, str], body: bytes) -> Reply:
        _, metadata, parts = self._upload(query)
        names = [node.text for node in ElementTree.fromstring(body).iter() if "ETag" in node.tag]
        content = [parts[number] for number in range(1, len(names) + 1)]
        if names != [_md5(part) for part in content]:
            raise Refused(400, "InvalidPart")
        if len({len(part) for part in content[:-1]}) > 1:
            raise Refused(400, "InvalidPart")
        del self.uploads[query["uploadId"]]
        etag = f'"{hashlib.md5(b"".join(content)).hexdigest()}-{len(content)}"'
        self.objects[key] = Stored(b"".join(content), etag, metadata)
        return Reply(_xml("CompleteMultipartUploadResult", ETag=etag))

    def _list(self, query: dict[str, str]) -> Reply:
        after, prefix = query.get("continuation-token", ""), query.get("prefix", "")
        names = [name for name in sorted(self.objects) if name.startswith(prefix) and name > after]
        page = list(islice(names, min(self.page_size, int(query.get("max-keys", 1000)))))
        more = len(page) < len(names)
        entries = "".join(
            f"<Contents><Key>{quote(name)}</Key><Size>{len(self.objects[name].data)}</Size>"
            "</Contents>"
            for name in page
        )
        token = f"<NextContinuationToken>{escape(page[-1])}</NextContinuationToken>" if more else ""
        return Reply(
            f"<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>{str(more).lower()}"
            f"</IsTruncated>{entries}{token}</ListBucketResult>".encode()
        )


def _md5(content: bytes) -> str:
    return f'"{hashlib.md5(content).hexdigest()}"'


def _xml(name: str, **fields: str) -> bytes:
    inside = "".join(f"<{field}>{escape(value)}</{field}>" for field, value in fields.items())
    return f"<{name}>{inside}</{name}>".encode()


def _action(method: str, key: str, query: dict[str, str]) -> str:
    if not key:
        assert (method, query["list-type"]) == ("GET", "2")
        return "ListObjectsV2"
    if "uploadId" in query:
        return {
            "PUT": "UploadPart",
            "POST": "CompleteMultipartUpload",
            "DELETE": "AbortMultipartUpload",
        }[method]
    return {
        "GET": "GetObject",
        "HEAD": "HeadObject",
        "PUT": "PutObject",
        "POST": "CreateMultipartUpload",
        "DELETE": "DeleteObject",
    }[method]


def _claims(token: str) -> dict[str, Any]:
    """Check a session token of the format that Cloudflare documents for local signing."""
    kind, _, jwt = base64.b64decode(token, validate=True).decode().partition("/")
    content, _, signature = jwt.rpartition(".")
    expected = base64.urlsafe_b64encode(hmac.digest(SECRET.encode(), content.encode(), "sha256"))
    if kind != "jwt" or signature != expected.decode().rstrip("="):
        raise Refused(403, "AccessDenied")
    claims: dict[str, Any] = json.loads(base64.urlsafe_b64decode(content.partition(".")[2] + "=="))
    if claims["exp"] <= time.time():
        raise Refused(403, "SignatureDoesNotMatch")  # As the real R2 answers.
    return claims


def _check_rights(token: str, action: str, bucket: str, key: str, query: dict[str, str]) -> None:
    claims = _claims(token)
    place = query.get("prefix", "") if action == "ListObjectsV2" else key
    allowed = any(place.startswith(prefix) for prefix in claims["paths"]["prefixPaths"])
    if claims["bucket"] != bucket or action not in claims["actions"] or not allowed:
        raise Refused(403, "AccessDenied")


def _check_signature(method: str, target: str, headers: Mapping[str, str], body: bytes) -> None:
    """Sign the request again, as AWS Signature Version 4 describes."""
    parts = urlsplit(target)
    values = dict(parse_qsl(parts.query, keep_blank_values=True))
    if signature := values.pop("X-Amz-Signature", ""):  # A signed address, without a header.
        key_id, _, scope = values["X-Amz-Credential"].partition("/")
        names, date = values["X-Amz-SignedHeaders"], values["X-Amz-Date"]
        digest = "UNSIGNED-PAYLOAD"
        signed = datetime.strptime(date, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC).timestamp()
        if not signed - 60 < time.time() < signed + int(values["X-Amz-Expires"]):
            raise Refused(403, "ExpiredRequest")
    else:
        found = re.fullmatch(
            r"AWS4-HMAC-SHA256 Credential=([^/]+)/(.+), SignedHeaders=(.+), Signature=(.+)",
            headers.get("authorization", ""),
        )
        if found is None:
            raise Refused(400, "InvalidArgument")
        key_id, scope, names, signature = found.groups()
        date, digest = headers["x-amz-date"], headers["x-amz-content-sha256"]
        assert digest in ("UNSIGNED-PAYLOAD", hashlib.sha256(body).hexdigest())
    if key_id != KEY_ID:
        raise Refused(401, "Unauthorized")
    query = sorted(
        (quote(name, safe="-_.~"), quote(value, safe="-_.~")) for name, value in values.items()
    )
    canonical = "\n".join(
        (
            method,
            parts.path,
            "&".join(f"{name}={value}" for name, value in query),
            *(f"{name}:{headers[name].strip()}" for name in names.split(";")),
            "",
            names,
            digest,
        )
    )
    key = SECRET
    if token := headers.get("x-amz-security-token"):
        assert "x-amz-security-token" in names.split(";")
        key = hashlib.sha256(base64.b64decode(token).removeprefix(b"jwt/")).hexdigest()
    secret = f"AWS4{key}".encode()
    for part in scope.split("/"):
        secret = hmac.digest(secret, part.encode(), "sha256")
    text = "\n".join(
        (
            "AWS4-HMAC-SHA256",
            date,
            scope,
            hashlib.sha256(canonical.encode()).hexdigest(),
        )
    )
    if hmac.digest(secret, text.encode(), "sha256").hex() != signature:
        raise Refused(403, "SignatureDoesNotMatch")


@contextmanager
def serve_r2() -> Iterator[R2StandIn]:
    r2 = R2StandIn()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:
            pass

        def handle_request(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            parts = urlsplit(self.path)
            headers = {name.lower(): value for name, value in self.headers.items()}
            query = dict(parse_qsl(parts.query, keep_blank_values=True))
            _, bucket, *rest = unquote(parts.path).split("/", 2)
            key = rest[0] if rest else ""
            action = _action(self.command, key, query)
            with r2.lock:
                r2.requests.append((action, key))
                fault = r2.fault(action, "before")
                try:
                    if fault is not None:
                        raise Refused(fault.status, fault.code)
                    _check_signature(self.command, self.path, headers, body)
                    if token := headers.get("x-amz-security-token"):
                        _check_rights(token, action, bucket, key, query)
                    if bucket != BUCKET:
                        raise Refused(404, "NoSuchBucket")
                    reply = r2.reply(action, key, query, headers, body)
                    fault = r2.fault(action, "after")
                except Refused as error:
                    fault = fault or r2.fault(action, "after")
                    # S3 repeats what it knows of the request, which Forge must not show.
                    answer = _xml(
                        "Error",
                        Code=error.code,
                        Message=f"private-response-text {KEY_ID}",
                        AWSAccessKeyId=KEY_ID,
                        StringToSign=headers.get("authorization", ""),
                    )
                    reply = Reply(answer, status=error.status)
            if fault is not None and not fault.code and fault.cut is None:
                self.close_connection = True
                return
            self.send_response(reply.status)
            for name, value in reply.headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(reply.body)))
            self.end_headers()
            if self.command != "HEAD":
                cut = None if fault is None else fault.cut
                self.close_connection = cut is not None
                content = reply.body[:cut]
                step = len(content) // 20 + 1 if r2.pause else len(content) or 1
                for start in range(0, len(content), step):
                    self.wfile.write(content[start : start + step])
                    time.sleep(r2.pause)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = handle_request

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, request: object, client_address: object) -> None:
            """A client that ends a transfer closes its connection. That is part of a test."""

    with Server(("127.0.0.1", 0), Handler) as server:
        r2.endpoint = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            yield r2
        finally:
            server.shutdown()
            thread.join(timeout=5)
