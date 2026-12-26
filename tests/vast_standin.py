"""A loopback server with the part of Vast.ai's API that Forge uses.

It follows the documentation of Vast.ai and the source of its command line. It checks the requests
of Forge and refuses what Forge does not send. It does not show how Vast.ai itself behaves. A fault
makes one request go wrong.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread
from typing import Any, Literal
from urllib.parse import parse_qsl, urlsplit

KEY = "4f1a" * 16
# Vast.ai's answers can repeat parts of a request, which Forge must not show.
PRIVATE = "private-response-text"
_CREATE_FIELDS = {
    "image",
    "label",
    "disk",
    "env",
    "runtype",
    "args",
    "onstart",
    "target_state",
    "cancel_unavail",
}
_SCHEDULE_FIELDS = {
    "start_time",
    "end_time",
    "api_endpoint",
    "request_method",
    "request_body",
    "day_of_the_week",
    "hour_of_the_day",
    "frequency",
    "instance_id",
}
# What the command line of Vast.ai shows of a schedule. The request method is not there.
_LISTED_FIELDS = (
    "id",
    "instance_id",
    "api_endpoint",
    "start_time",
    "end_time",
    "day_of_the_week",
    "hour_of_the_day",
    "min_of_the_hour",
    "frequency",
)
_ACTIONS = {
    ("POST", r"/api/v0/bundles/"): "search",
    ("PUT", r"/api/v0/asks/(\d+)/"): "create",
    ("GET", r"/api/v0/instances/(\d+)/"): "show",
    ("GET", r"/api/v1/instances/"): "list",
    ("DELETE", r"/api/v0/instances/(\d+)/"): "destroy",
    ("PUT", r"/api/v0/instances/(\d+)/"): "stop",
    ("POST", r"/api/v0/commands/schedule_job/"): "schedule",
    ("GET", r"/api/v0/commands/schedule_job/"): "schedules",
    ("DELETE", r"/api/v0/commands/schedule_job/(\d+)/"): "unschedule",
}


@dataclass(frozen=True)
class Fault:
    """What happens to one request. Without a status the connection ends without an answer."""

    action: str
    # Whether the request had its effect.
    moment: Literal["before", "after"] = "before"
    status: int = 0
    body: bytes = b"{}"
    headers: Mapping[str, str] = field(default_factory=dict)
    # Keep the connection open without an answer.
    silent: bool = False
    # Begin an answer with these bytes, and go on with one byte at a time for at least 5 seconds.
    slow: bytes = b""


@dataclass(frozen=True)
class Received:
    action: str
    number: int
    query: dict[str, str]
    body: dict[str, Any]


# What the real Vast.ai answered with HTTP 400 for an offer that was gone.
NO_SUCH_ASK = "error 404/3603: no_such_ask  Instance type by id 0 is not available."


class Refused(Exception):
    def __init__(self, status: int, code: str = "invalid_args", message: str = "") -> None:
        super().__init__(code)
        self.status, self.code, self.message = status, code, message


def offer(number: int, **changes: object) -> dict[str, object]:
    return {
        "id": number,
        "gpu_name": "Tesla T4",
        "num_gpus": 1,
        "gpu_ram": 15360,
        "dph_total": 0.096,
        "inet_up_cost": 0.01,
        "inet_down_cost": 0.005,
        "duration": 1234567.89,
        "verification": "verified",
        "hosting_type": 1,
        "geolocation": "Quebec, CA",
        "hostname": None,
        **changes,
    }


class VastStandIn:
    def __init__(self) -> None:
        self.endpoint = ""
        self.key = KEY
        self.offers: list[dict[str, object]] = []
        self.instances: dict[int, dict[str, Any]] = {}
        self.schedules: dict[int, dict[str, Any]] = {}
        self.requests: list[Received] = []
        self.faults: list[Fault] = []
        # Whether a list follows its filter for labels.
        self.filters = True
        self.listed_fields: tuple[str, ...] = _LISTED_FIELDS
        # What a new instance shows other than its request.
        self.new_instance: dict[str, object] = {}
        # Instances that the list does not have, and those that Vast.ai does not find by their ID.
        self.unlisted: set[int] = set()
        self.unshown: set[int] = set()
        # Instances that stay after Vast.ai took the request to destroy them.
        self.keep: set[int] = set()
        self.lock = Lock()
        self.closing = Event()
        self._next_id = 38249

    def count(self, action: str) -> int:
        return sum(request.action == action for request in self.requests)

    def new_id(self) -> int:
        self._next_id += 1
        return self._next_id

    def add_instance(self, label: object, **changes: object) -> int:
        number = self.new_id()
        self.instances[number] = {
            "id": number,
            "label": label,
            "actual_status": None,
            "dph_total": 0.096,
            "extra_env": [["FORGE_JOB", PRIVATE]],
            "jupyter_token": PRIVATE,
            **changes,
        }
        return number

    def add_schedule(self, instance: int, method: str = "DELETE") -> int:
        number = self.new_id()
        self.schedules[number] = {
            "id": number,
            "instance_id": instance,
            "api_endpoint": f"/api/v0/instances/{instance}/",
            "request_method": method,
        }
        return number

    def fault(self, action: str, moment: str) -> Fault | None:
        for fault in self.faults:
            if (fault.action, fault.moment) == (action, moment):
                self.faults.remove(fault)
                return fault
        return None

    def reply(self, request: Received) -> object:
        body, number = request.body, request.number
        match request.action:
            case "search":
                return {"offers": self.offers}
            case "create":
                assert set(body) == _CREATE_FIELDS, set(body) ^ _CREATE_FIELDS
                if number not in {item["id"] for item in self.offers}:
                    raise Refused(400, message=NO_SUCH_ASK)
                instance = self.add_instance(**{"label": body["label"], **self.new_instance})
                return {"success": True, "new_contract": instance}
            case "show":
                assert request.query == {"owner": "me"}
                shown = None if number in self.unshown else self.instances.get(number)
                return {"instances": shown}
            case "list":
                return self._list(request.query)
            case "destroy":
                if number not in self.instances:
                    raise Refused(404, "not_found")
                if number not in self.keep:
                    del self.instances[number]
                return {"success": True}
            case "stop":
                assert body == {"state": "stopped"}
                self.instances[number]["actual_status"] = "exited"
                return {"success": True}
            case "schedule":
                assert set(body) == _SCHEDULE_FIELDS, set(body) ^ _SCHEDULE_FIELDS
                if any(body[name] % 1 for name in ("start_time", "end_time")):
                    raise Refused(400, "invalid_unix_timestamp_format")
                if any(item["instance_id"] == body["instance_id"] for item in self._scheduled()):
                    raise Refused(422)
                number = self.new_id()
                self.schedules[number] = {"id": number, "min_of_the_hour": 0, **body}
                return {"success": True}
            case "schedules":
                return [
                    {name: item[name] for name in self.listed_fields if name in item}
                    for item in self._scheduled()
                ]
            case "unschedule":
                if self.schedules.pop(number, None) is None:
                    raise Refused(404, "not_found")
                return {"success": True}
        raise AssertionError(request.action)

    def _scheduled(self) -> list[dict[str, Any]]:
        return list(self.schedules.values())

    def _list(self, query: dict[str, str]) -> object:
        assert json.loads(query["order_by"]) == [{"col": "id", "dir": "asc"}]
        label = json.loads(query.get("select_filters", "{}")).get("label", {}).get("eq")
        after = int(query.get("after_token", 0))
        listed = {
            number: item for number, item in self.instances.items() if number not in self.unlisted
        }
        rows = [
            {name: item.get(name) for name in json.loads(query["select_cols"])}
            for number, item in sorted(listed.items())
            if number > after and (label in (None, item["label"]) or not self.filters)
        ]
        page = rows[: min(25, int(query["limit"]))]
        token = str(page[-1]["id"]) if len(page) < len(rows) else None
        total = sum(label in (None, item["label"]) for item in listed.values())
        return {
            "success": True,
            "instances": page,
            "instances_found": len(page),
            "total_instances": total if self.filters else len(listed),
            "next_token": token,
        }


def _received(method: str, target: str, content: bytes) -> Received:
    parts = urlsplit(target)
    for (expected, pattern), action in _ACTIONS.items():
        if method == expected and (match := re.fullmatch(pattern, parts.path)):
            number = int(match[1]) if match.groups() else 0
            query = dict(parse_qsl(parts.query, keep_blank_values=True))
            return Received(action, number, query, json.loads(content or b"{}"))
    raise AssertionError((method, target))


@contextmanager
def serve_vast() -> Iterator[VastStandIn]:
    vast = VastStandIn()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def handle_request(self) -> None:
            content = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            request = _received(self.command, self.path, content)
            status, headers = 200, {}
            with vast.lock:
                vast.requests.append(request)
                fault = vast.fault(request.action, "before")
                if fault is None:
                    try:
                        if self.headers["Authorization"] != f"Bearer {vast.key}":
                            # The documentation has another answer to a wrong key for a search.
                            raise Refused(404 if request.action == "search" else 401, "")
                        answer = json.dumps(vast.reply(request)).encode()
                    except Refused as error:
                        status = error.status
                        message = f"{error.message} {PRIVATE} {self.headers['Authorization']}"
                        answer = json.dumps({"error": error.code, "msg": message}).encode()
                    fault = vast.fault(request.action, "after")
            if fault is not None:
                if fault.silent:
                    vast.closing.wait(10)
                if fault.slow:
                    self.close_connection = True
                    self.wfile.write(fault.slow)
                    for _ in range(1000):
                        if vast.closing.wait(0.005):
                            break
                        self.wfile.write(b"1")
                if not fault.status:
                    self.close_connection = True
                    return
                status, answer, headers = fault.status, fault.body, dict(fault.headers)
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        do_GET = do_POST = do_PUT = do_DELETE = handle_request

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, request: object, client_address: object) -> None:
            """A client that stops waiting closes its connection. That is part of a test."""

    with Server(("127.0.0.1", 0), Handler) as server:
        vast.endpoint = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            yield vast
        finally:
            vast.closing.set()
            server.shutdown()
            thread.join(timeout=5)
