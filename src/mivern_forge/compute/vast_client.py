"""Talk to the REST API of Vast.ai with the API key of the user."""

from __future__ import annotations

import json
import os
import re
import socket
import ssl
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from http.client import HTTPConnection, HTTPMessage, HTTPResponse, HTTPSConnection
from io import BufferedReader, RawIOBase
from pathlib import Path
from types import SimpleNamespace
from typing import IO, Annotated, Any, NamedTuple, TypeVar
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPHandler, HTTPRedirectHandler, HTTPSHandler, Request, build_opener

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable

ENDPOINT = "https://console.vast.ai"
API_KEY_ENV = "VAST_API_KEY"
# For a whole call, with the waits before it is repeated.
TIMEOUT_SECONDS = 60.0
# Vast.ai documents a shortest time between two calls of one endpoint, without its length.
BUSY_WAIT_SECONDS = 5.0
BUSY_WAITS = 3
_PAGE_SIZE = 25

# With these answers to a create request, Vast.ai has not rented anything. 429 is a used-up quota.
_NOTHING_RENTED = (400, 401, 403, 404, 410, 429)
_OFFER_GONE = (404, 410)
# Vast.ai says this with HTTP 400 when somebody else rented the offer first.
_NO_OFFER = "no_such_ask"

Clock = Callable[[], float]
Wait = Callable[[float], None]
Id = Annotated[int, Field(gt=0, strict=True)]
# Strict, because Pydantic otherwise reads true as 1.
Number = Annotated[float, Field(strict=True, allow_inf_nan=False)]


class VastRefused(ProviderRefused):
    """Vast.ai answered with a refusal. For a create request, it has rented nothing."""

    def __init__(self, message: str, *, status: int, code: str = "") -> None:
        super().__init__(message)
        self.status, self.code = status, code


class OfferGone(VastRefused):
    """Somebody else rented the offer, or it cannot start now. Another offer can work."""


class VastBusy(ProviderUnavailable):
    """Vast.ai turned a call away because of its rate limit, so the call had no effect."""


class _NeverConnected(ProviderUnavailable):
    """The connection failed before Vast.ai could read the request."""


class NothingRented(OSError):
    """A create request did not reach Vast.ai or was turned away, so no instance exists."""


@dataclass(frozen=True)
class VastKey:
    """The API key of the user. It stays on the Forge machine and out of messages and records."""

    value: str = field(repr=False)

    def __post_init__(self) -> None:
        # The HTTP library repeats a header that it cannot send in its error, with the key.
        if re.fullmatch(r"[!-~]+", self.value) is None:
            raise ValueError(
                "A Vast.ai API key cannot be empty or have a space, a line break or a character "
                "outside of ASCII"
            )

    @classmethod
    def find(cls, environment: Mapping[str, str] = os.environ, home: Path | None = None) -> VastKey:
        """Read the key from the variable or the file that Vast.ai's own command line uses.

        Raise RuntimeError that names the places without a value.
        """
        for place, value in saved_keys(environment, home):
            return cls._found(value, place)
        raise RuntimeError(
            f"Vast.ai needs an API key. Set {API_KEY_ENV}, or save the key with "
            f"'vastai set api-key', which writes {_key_files(environment, home)[0]}"
        )

    @classmethod
    def _found(cls, value: str, place: str) -> VastKey:
        try:
            return cls(value)
        except ValueError as error:
            raise RuntimeError(f"{place} does not hold a Vast.ai API key. {error}") from error


def saved_keys(
    environment: Mapping[str, str] = os.environ, home: Path | None = None
) -> Iterator[tuple[str, str]]:
    """Return each place that holds an API key, with its value. The first one counts."""
    if value := environment.get(API_KEY_ENV, "").strip():
        yield API_KEY_ENV, value
    for path in _key_files(environment, home):
        try:
            value = path.read_text(encoding="ascii", errors="replace").strip()
        except FileNotFoundError:
            continue
        if value:
            yield str(path), value


def _key_files(environment: Mapping[str, str], home: Path | None) -> tuple[Path, Path]:
    home = Path.home() if home is None else home
    config = Path(environment.get("XDG_CONFIG_HOME") or home / ".config")
    return config / "vastai" / "vast_api_key", home / ".vast_api_key"


class _Answer(BaseModel):
    """A part of an answer. An error about it does not repeat what Vast.ai sent."""

    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)


class VastOffer(_Answer):
    """A machine to rent. Prices are in USD, and ``dph_total`` includes the disk of the search."""

    id: Id
    gpu_name: str
    num_gpus: int = Field(strict=True)
    # In MB, for one GPU.
    gpu_ram: Number
    dph_total: Number
    inet_up_cost: Number
    inet_down_cost: Number
    # How many seconds the machine can still be rented.
    duration: Number
    # "verified", "unverified" or "deverified".
    verification: str | None = None
    # 1 for a datacenter.
    hosting_type: JsonValue = None
    geolocation: str | None = None


class VastInstance(_Answer):
    """A rented machine, without its environment, which holds the job of an attempt."""

    id: Id
    label: str | None = None
    # None until the machine has reported for the first time.
    actual_status: str | None = None
    # What Docker says on the machine. It can hold an address with a signature, so never show it.
    status_msg: str | None = Field(default=None, repr=False, exclude=True)
    dph_total: Number | None = None


class _Schedule(_Answer):
    id: Id
    api_endpoint: str | None = None
    # The source of Vast.ai's command line does not show this one in a list.
    request_method: JsonValue = None
    instance_id: JsonValue = None
    frequency: JsonValue = None
    day_of_the_week: JsonValue = None
    hour_of_the_day: JsonValue = None
    end_time: Number | None = None


class _Offers(_Answer):
    offers: tuple[JsonValue, ...]


class _Created(_Answer):
    new_contract: Id


class _Shown(_Answer):
    # Vast.ai names one instance so, and sends null when there is none.
    instances: VastInstance | None


class _Listed(_Answer):
    instances: tuple[VastInstance, ...]
    next_token: str | None = None
    # How many instances this page has.
    instances_found: int | None = None
    # How many instances match on all pages.
    total_instances: int | None = None


class _Schedules(_Answer):
    schedules: tuple[_Schedule, ...]


AnswerT = TypeVar("AnswerT", bound=_Answer)


@dataclass(frozen=True)
class InstanceRequest:
    """What a new instance runs. ``args`` go to the entrypoint, and ``onstart`` may replace it."""

    image: str
    label: str
    disk_gb: float
    args: Sequence[str]
    onstart: str
    environment: Mapping[str, str] = field(repr=False)


class _Reply(NamedTuple):
    status: int
    content: bytes
    retry_after: str | None = None


class _TimedReader(RawIOBase):
    """Read from a socket until ``left`` raises, however slowly the bytes arrive."""

    def __init__(self, connected: socket.socket, left: Clock) -> None:
        self._socket = connected
        self._raw: Any = connected.makefile("rb", buffering=0)  # Its type has no readinto.
        self._left = left

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int | None:
        self._socket.settimeout(self._left())
        count: int | None = self._raw.readinto(buffer)
        return count

    def close(self) -> None:
        self._raw.close()
        super().close()


class _TimedConnections(HTTPHandler, HTTPSHandler):
    """Open connections whose answers, with their first line and headers, end in time."""

    def __init__(self, left: Clock) -> None:
        HTTPSHandler.__init__(self)
        self._left = left

    def http_open(self, req: Request) -> HTTPResponse:
        return self.do_open(self._timed(HTTPConnection), req)

    def https_open(self, req: Request) -> HTTPResponse:
        return self.do_open(self._timed(HTTPSConnection), req)

    def _timed(self, kind: type[HTTPConnection]) -> Any:
        def answer(connected: socket.socket, **options: Any) -> HTTPResponse:
            reader = BufferedReader(_TimedReader(connected, self._left))
            source: Any = SimpleNamespace(makefile=lambda mode: reader)
            return HTTPResponse(source, **options)

        def connect(host: str, **options: Any) -> HTTPConnection:
            connection: Any = kind(host, **options)
            connection.response_class = answer
            return connection  # type: ignore[no-any-return]  # Its type has no response_class.

        return connect


class _NoRedirects(HTTPRedirectHandler):
    """Report a redirect as an answer, because urllib would send the key to the new address."""

    def redirect_request(
        self, req: Request, fp: IO[bytes], code: int, msg: str, headers: HTTPMessage, newurl: str
    ) -> None:
        return None


class VastClient:
    """Each method is one call, which is repeated only when Vast.ai turned it away as too frequent.

    A method raises VastRefused for a refusal and ProviderUnavailable without a usable answer. The
    call may then have had an effect. The errors of the HTTP library, the JSON reader and Pydantic
    are not a cause or context of these, because they can hold an answer with parts of the job.

    ``timeout_seconds`` limits a whole call by ``clock``, with its waits and the reading of the
    answer. ``wait`` is what passes the time before a repeated call.
    """

    def __init__(
        self,
        key: VastKey,
        *,
        endpoint: str = ENDPOINT,
        timeout_seconds: float = TIMEOUT_SECONDS,
        clock: Clock = time.monotonic,
        wait: Wait = time.sleep,
    ) -> None:
        self._key = key
        self._endpoint = endpoint
        self._timeout_seconds = timeout_seconds
        self._clock = clock
        self._wait = wait

    def search_offers(self, query: Mapping[str, JsonValue]) -> tuple[VastOffer, ...]:
        """Return the offers for a query of Vast.ai's search, in the order of its answer.

        An offer without a usable price, size or duration cannot be compared, so it is left out.
        """
        try:
            answer = self._call("POST", "/api/v0/bundles/", "search for offers", query)
        except VastRefused as error:
            if error.status != 404:
                raise
            raise VastRefused(_refusal("search for offers", 401, ""), status=401) from error
        found: list[VastOffer] = []
        for item in _decode(_Offers, answer, "search for offers").offers:
            with suppress(ValidationError):
                found.append(VastOffer.model_validate(item))
        return tuple(found)

    def create_instance(self, offer_id: int, request: InstanceRequest) -> int:
        """Rent an offer once, and return the ID of the instance.

        Raise OfferGone, another VastRefused or NothingRented if certainly no instance exists. With
        ProviderUnavailable one can exist, so look for its label and do not call this again.
        """
        action = "rent an offer"
        body: dict[str, JsonValue] = {
            "image": request.image,
            "label": request.label,
            "disk": request.disk_gb,
            "env": dict(request.environment),
            "runtype": "args",
            "args": list(request.args),
            "onstart": request.onstart,
            "target_state": "running",
            # Without this, an instance that cannot start now waits and is charged for its disk.
            "cancel_unavail": True,
        }
        try:
            answer = self._call("PUT", f"/api/v0/asks/{offer_id}/", action, body)
        except VastRefused as error:
            offer_taken = error.status == 400 and error.code == _NO_OFFER
            if error.status in _OFFER_GONE or offer_taken:
                raise OfferGone(str(error), status=error.status) from error
            if error.status in _NOTHING_RENTED:
                raise
            raise ProviderUnavailable(
                f"{error}. Forge does not know whether an instance exists"
            ) from error
        except (VastBusy, _NeverConnected) as error:
            raise NothingRented(str(error)) from error
        return _decode(_Created, answer, action).new_contract

    def show_instance(self, instance_id: int) -> VastInstance | None:
        """Return an instance, or None if Vast.ai says that there is none.

        Its documentation does not say how it answers then, so null and "not found" count.
        """
        action = f"show instance {instance_id}"
        try:
            answer = self._call("GET", f"/api/v0/instances/{instance_id}/?owner=me", action)
        except VastRefused as error:
            if error.status != 404:
                raise
            return None
        shown = _decode(_Shown, answer, action).instances
        if shown is not None and shown.id != instance_id:
            raise ProviderUnavailable(
                f"Vast.ai sent another instance after the request to {action}"
            )
        return shown

    def list_instances(self, label: str | None = None) -> tuple[VastInstance, ...]:
        """Return all instances of the account, or those with a label.

        Raise ProviderUnavailable for a list with a gap, because a missing instance counts as gone.
        """
        action = "list the instances"
        query = {
            "limit": str(_PAGE_SIZE),
            "order_by": json.dumps([{"col": "id", "dir": "asc"}]),
            # The other columns hold the environment, so Vast.ai must not send them.
            "select_cols": json.dumps(list(VastInstance.model_fields)),
        }
        if label is not None:
            query["select_filters"] = json.dumps({"label": {"eq": label}})
        found: dict[int, VastInstance] = {}
        tokens: set[str] = set()
        while True:
            path = f"/api/v1/instances/?{urlencode(query)}"
            page = _decode(_Listed, self._call("GET", path, action), action)
            if page.instances_found not in (None, len(page.instances)):
                raise ProviderUnavailable(
                    "Vast.ai sent an incomplete page of the list of instances"
                )
            found.update((item.id, item) for item in page.instances)
            token = page.next_token
            if not token:
                break
            if token in tokens:
                raise ProviderUnavailable("Vast.ai sent a page of the list of instances twice")
            tokens.add(token)
            query["after_token"] = token
        if len(found) < (total := page.total_instances or 0):
            raise ProviderUnavailable(f"Vast.ai sent {len(found)} of {total} instances")
        return tuple(item for item in found.values() if label in (None, item.label))

    def destroy_instance(self, instance_id: int) -> bool:
        """Destroy an instance. Return False if Vast.ai does not find it.

        Vast.ai also says "not found" to a wrong key in some calls. Only together with a list of
        instances does False show that the instance is gone.
        """
        return self._delete(f"/api/v0/instances/{instance_id}/", f"destroy instance {instance_id}")

    def schedule_destroy(self, instance_id: int, *, start: datetime, end: datetime) -> int:
        """Let Vast.ai destroy an instance itself, once an hour from ``start`` to ``end``.

        Return the ID of the schedule after reading it back. An instance that already has this
        schedule keeps it, so a call without an answer can be repeated with the same ``end``.
        """
        action = f"schedule the end of instance {instance_id}"
        endpoint = f"/api/v0/instances/{instance_id}/"
        body: dict[str, JsonValue] = {
            "start_time": int(start.timestamp()),  # Vast.ai refuses a fraction.
            "end_time": int(end.timestamp()),
            "api_endpoint": endpoint,
            "request_method": "DELETE",
            # As the calls that Vast.ai's command line schedules.
            "request_body": {"instance_id": instance_id},
            "day_of_the_week": None,
            "hour_of_the_day": None,
            "frequency": "HOURLY",
            "instance_id": instance_id,
        }
        try:
            self._call("POST", "/api/v0/commands/schedule_job/", action, body)
        except VastRefused as error:
            if error.status != 422:  # Vast.ai says so when the instance has a schedule.
                raise
        for schedule in self._schedules():
            if _is_schedule(schedule, body):
                return schedule.id
        raise ProviderUnavailable(
            f"Vast.ai does not list the schedule after the request to {action}"
        )

    def _schedules(self) -> tuple[_Schedule, ...]:
        action = "list the schedules"
        answer = self._call("GET", "/api/v0/commands/schedule_job/", action)
        return _decode(_Schedules, {"schedules": answer}, action).schedules

    def delete_schedule(self, schedule_id: int) -> bool:
        """Delete a schedule. Return False if Vast.ai does not find it."""
        path = f"/api/v0/commands/schedule_job/{schedule_id}/"
        return self._delete(path, f"delete schedule {schedule_id}")

    def _delete(self, path: str, action: str) -> bool:
        try:
            answer = self._call("DELETE", path, action, {})
        except VastRefused as error:
            if error.status != 404:
                raise
            return False
        _decode(_Answer, answer, action)
        return True

    def _call(
        self, method: str, path: str, action: str, body: Mapping[str, JsonValue] | None = None
    ) -> object:
        """Send a request and return the JSON of its answer."""
        request = Request(
            self._endpoint + path,
            data=None if body is None else json.dumps(dict(body)).encode(),
            headers={
                "Authorization": f"Bearer {self._key.value}",
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": "mivern-forge",
            },
            method=method,
        )
        end = self._clock() + self._timeout_seconds
        waits = 0
        while True:
            reply = self._send(request, action, end)
            if reply.status < 300:
                break
            code = _error_code(reply.content)
            if reply.status != 429:
                raise _problem(action, reply.status, code)
            if code == "search_quota_exceeded":
                raise VastRefused(
                    "Vast.ai allows no more searches today. The limit ends at midnight UTC",
                    status=429,
                )
            seconds = _busy_wait(reply.retry_after)
            if waits == BUSY_WAITS or self._clock() + seconds >= end:
                raise VastBusy(
                    f"Vast.ai did not {action}, because it got too many requests. Try again later"
                )
            waits += 1
            self._wait(seconds)
        answer = _read_json(reply.content)
        if answer is None:
            raise ProviderUnavailable(_unreadable(action))
        if isinstance(answer, dict) and answer.get("success") is False:
            raise ProviderUnavailable(f"Vast.ai did not {action}")
        return answer

    def _send(self, request: Request, action: str, end: float) -> _Reply:
        """Send a request once, and read its answer until ``end``."""

        def left() -> float:
            seconds = end - self._clock()
            if seconds <= 0:
                raise TimeoutError
            return seconds

        try:
            opener = build_opener(_TimedConnections(left), _NoRedirects)
            with opener.open(request, timeout=left()) as response:
                return _Reply(response.status, response.read())
        except HTTPError as error:
            content = b""
            with error, suppress(Exception):  # The status alone says what happened.
                content = error.read()
            return _Reply(error.code, content, error.headers.get("Retry-After"))
        except Exception as error:  # noqa: BLE001 - after any error, Vast.ai can have the request
            kind = _NeverConnected if _never_connected(error) else ProviderUnavailable
            failure = kind(f"Vast.ai did not answer the request to {action} ({_reason(error)})")
        # Outside of the handler, so that the new error does not keep the one with the answer.
        raise failure


def _is_schedule(schedule: _Schedule, body: Mapping[str, JsonValue]) -> bool:
    """Tell whether a schedule is the one of a request. A field that is not listed is no reason."""
    end, expected = schedule.end_time, _Schedule.model_validate({"id": schedule.id, **body})
    fields = (
        "request_method",
        "instance_id",
        "frequency",
        "day_of_the_week",
        "hour_of_the_day",
    )
    return (
        schedule.api_endpoint == expected.api_endpoint
        and all(getattr(schedule, name) in (None, getattr(expected, name)) for name in fields)
        # Vast.ai may keep whole seconds.
        and (end is None or expected.end_time is None or abs(end - expected.end_time) < 1)
    )


def _busy_wait(retry_after: str | None) -> float:
    """Return how long to wait. The documentation says that Vast.ai does not send this header."""
    if retry_after is None or re.fullmatch(r"[0-9]{1,9}(\.[0-9]+)?", retry_after) is None:
        return BUSY_WAIT_SECONDS
    return max(float(retry_after), BUSY_WAIT_SECONDS)


def _read_json(content: bytes) -> object:
    """Return the value, or None for null and for what is not JSON."""
    try:
        value: object = json.loads(content)
    except (ValueError, RecursionError):
        return None
    return value


def _error_code(content: bytes) -> str:
    """Return Vast.ai's short code for an error. Its message can repeat parts of the request."""
    answer = _read_json(content)
    if not isinstance(answer, dict):
        return ""
    code = answer.get("error")
    # A general code can have this one in its message, as "error 404/3603: no_such_ask  ...".
    exact = re.match(rf"error \d+/\d+: {_NO_OFFER}(\s|$)", str(answer.get("msg")))
    if code == "invalid_args" and exact is not None:
        return _NO_OFFER
    return code if isinstance(code, str) and re.fullmatch(r"[a-z_]{1,40}", code) else ""


def _problem(action: str, status: int, code: str) -> VastRefused | ProviderUnavailable:
    if 400 <= status < 500:
        return VastRefused(_refusal(action, status, code), status=status, code=code)
    return ProviderUnavailable(f"Vast.ai did not {action} (HTTP {status})")


def _refusal(action: str, status: int, code: str) -> str:
    if status == 401:
        return f"Vast.ai refused to {action}, because it does not know the API key"
    detail = f"HTTP {status}, {code}" if code else f"HTTP {status}"
    hint = ". The API key may lack a permission" if status == 403 else ""
    return f"Vast.ai refused to {action} ({detail}){hint}"


def _reason(error: Exception) -> str:
    cause = error.reason if isinstance(error, URLError) else error
    return type(cause).__name__ if isinstance(cause, Exception) else type(error).__name__


def _never_connected(error: Exception) -> bool:
    cause = error.reason if isinstance(error, URLError) else None
    return isinstance(
        cause, (ConnectionRefusedError, socket.gaierror, ssl.SSLCertVerificationError)
    )


def _unreadable(action: str) -> str:
    return f"Forge cannot read the answer of Vast.ai to the request to {action}"


def _decode(model: type[AnswerT], answer: object, action: str) -> AnswerT:
    try:
        return model.model_validate(answer)
    except ValidationError:
        pass
    raise ProviderUnavailable(_unreadable(action))
