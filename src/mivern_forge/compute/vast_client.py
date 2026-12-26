"""Talk to the REST API of Vast.ai with the API key of the user."""

from __future__ import annotations

import json
import os
import re
import socket
import ssl
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from http.client import HTTPException, HTTPMessage
from pathlib import Path
from typing import IO, Annotated, TypeVar
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, JsonValue, ValidationError

from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable

ENDPOINT = "https://console.vast.ai"
API_KEY_ENV = "VAST_API_KEY"
TIMEOUT_SECONDS = 30.0
# Vast.ai documents a shortest time between two calls of one endpoint, without its length.
BUSY_WAIT_SECONDS = 5.0
BUSY_WAITS = 3
LONGEST_BUSY_WAIT_SECONDS = 30.0
_PAGE_SIZE = 25

# With these answers to a create request, Vast.ai has not rented anything.
_NOTHING_RENTED = (400, 401, 403, 404, 410)
_OFFER_GONE = (404, 410)

Wait = Callable[[float], None]
Id = Annotated[int, Field(gt=0, strict=True)]


class VastRefused(ProviderRefused):
    """Vast.ai answered with a refusal. For a create request, it has rented nothing."""

    def __init__(self, message: str, *, status: int) -> None:
        super().__init__(message)
        self.status = status


class OfferGone(VastRefused):
    """Somebody else rented the offer, or it cannot start now. Another offer can work."""


class VastBusy(ProviderUnavailable):
    """Vast.ai turned a call away because of its rate limit, so the call had no effect."""


class NothingRented(OSError):
    """A create request did not reach Vast.ai or was turned away, so no instance exists."""


@dataclass(frozen=True)
class VastKey:
    """The API key of the user. It stays on the Forge machine and out of messages and records."""

    value: str = field(repr=False)

    @classmethod
    def find(cls, environment: Mapping[str, str] = os.environ, home: Path | None = None) -> VastKey:
        """Read the key from the variable or the file that Vast.ai's own command line uses.

        Raise RuntimeError that names the places without a value.
        """
        home = Path.home() if home is None else home
        config = Path(environment.get("XDG_CONFIG_HOME") or home / ".config")
        files = (config / "vastai" / "vast_api_key", home / ".vast_api_key")
        if value := environment.get(API_KEY_ENV, "").strip():
            return cls._checked(value, API_KEY_ENV)
        for path in files:
            try:
                value = path.read_text(encoding="ascii", errors="replace").strip()
            except FileNotFoundError:
                continue
            if value:
                return cls._checked(value, str(path))
        raise RuntimeError(
            f"Vast.ai needs an API key. Set {API_KEY_ENV}, or save the key with "
            f"'vastai set api-key', which writes {files[0]}"
        )

    @classmethod
    def _checked(cls, value: str, place: str) -> VastKey:
        # The HTTP library repeats a header that it cannot send in its error, with the key.
        if re.fullmatch(r"[!-~]+", value) is None:
            raise RuntimeError(
                f"{place} does not hold a Vast.ai API key, because it has a space, a line break or "
                "another character that a key cannot have"
            )
        return cls(value)


class _Answer(BaseModel):
    """A part of an answer. An error about it does not repeat what Vast.ai sent."""

    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)


class VastOffer(_Answer):
    """A machine to rent. Prices are in USD, and ``dph_total`` includes the disk of the search."""

    id: Id
    gpu_name: str
    num_gpus: int
    # In MB, for one GPU and for all of them.
    gpu_ram: FiniteFloat
    gpu_total_ram: FiniteFloat
    dph_total: FiniteFloat
    inet_up_cost: FiniteFloat
    inet_down_cost: FiniteFloat
    # How many seconds the machine can still be rented.
    duration: FiniteFloat
    geolocation: str | None = None


class VastInstance(_Answer):
    """A rented machine, without its environment, which holds the job of an attempt."""

    id: Id
    label: str | None = None
    # None until the machine has reported for the first time.
    actual_status: str | None = None
    dph_total: FiniteFloat | None = None


class _Schedule(_Answer):
    id: Id
    api_endpoint: str | None = None
    request_method: str | None = None


class _Offers(_Answer):
    offers: tuple[VastOffer, ...]


class _Created(_Answer):
    new_contract: Id


class _Shown(_Answer):
    # Vast.ai names one instance so, and sends null when there is none.
    instances: VastInstance | None


class _Listed(_Answer):
    instances: tuple[VastInstance, ...]
    next_token: str | None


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


class _NoRedirects(HTTPRedirectHandler):
    """Report a redirect as an answer, because urllib would send the key to the new address."""

    def redirect_request(
        self, req: Request, fp: IO[bytes], code: int, msg: str, headers: HTTPMessage, newurl: str
    ) -> None:
        return None


class VastClient:
    """Each method is one call, which is repeated only when Vast.ai turned it away as too frequent.

    A method raises VastRefused for a refusal and ProviderUnavailable without a usable answer. The
    call may then have had an effect. ``wait`` is what passes the time before a repeated call.
    """

    def __init__(
        self,
        key: VastKey,
        *,
        endpoint: str = ENDPOINT,
        timeout_seconds: float = TIMEOUT_SECONDS,
        wait: Wait = time.sleep,
    ) -> None:
        self._key = key
        self._endpoint = endpoint
        self._timeout_seconds = timeout_seconds
        self._wait = wait
        self._opener = build_opener(_NoRedirects)

    def search_offers(self, query: Mapping[str, JsonValue]) -> tuple[VastOffer, ...]:
        """Return the offers for a query of Vast.ai's search, in the order of its answer."""
        try:
            answer = self._call("POST", "/api/v0/bundles/", "search for offers", query)
        except VastRefused as error:
            if error.status != 404:
                raise
            raise VastRefused(_refusal("search for offers", 401, ""), status=401) from error
        return _decode(_Offers, answer, "search for offers").offers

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
            if error.status in _OFFER_GONE:
                raise OfferGone(str(error), status=error.status) from error
            if error.status in _NOTHING_RENTED:
                raise
            raise ProviderUnavailable(
                f"{error}. Forge does not know whether an instance exists"
            ) from error
        except VastBusy as error:
            raise NothingRented(str(error)) from error
        except ProviderUnavailable as error:
            if _never_connected(error.__cause__):
                raise NothingRented(str(error)) from error
            raise
        return _decode(_Created, answer, action).new_contract

    def show_instance(self, instance_id: int) -> VastInstance | None:
        """Return an instance, or None if Vast.ai says that there is none."""
        action = f"show instance {instance_id}"
        answer = self._call("GET", f"/api/v0/instances/{instance_id}/?owner=me", action)
        return _decode(_Shown, answer, action).instances

    def list_instances(self, label: str | None = None) -> tuple[VastInstance, ...]:
        """Return all instances of the account, or those with a label."""
        action = "list the instances"
        query = {
            "limit": str(_PAGE_SIZE),
            "order_by": json.dumps([{"col": "id", "dir": "asc"}]),
            # The other columns hold the environment, so Vast.ai must not send them.
            "select_cols": json.dumps(list(VastInstance.model_fields)),
        }
        if label is not None:
            query["select_filters"] = json.dumps({"label": {"eq": label}})
        found: list[VastInstance] = []
        while True:
            path = f"/api/v1/instances/?{urlencode(query)}"
            page = _decode(_Listed, self._call("GET", path, action), action)
            found.extend(item for item in page.instances if label in (None, item.label))
            if not page.next_token:
                return tuple(found)
            query["after_token"] = page.next_token

    def destroy_instance(self, instance_id: int) -> bool:
        """Destroy an instance. Return False if Vast.ai does not find it.

        Vast.ai also says "not found" to a wrong key in some calls. Only together with a list of
        instances does False show that the instance is gone.
        """
        return self._delete(f"/api/v0/instances/{instance_id}/", f"destroy instance {instance_id}")

    def schedule_destroy(self, instance_id: int, *, start: datetime, end: datetime) -> int:
        """Let Vast.ai destroy an instance itself, once an hour from ``start`` to ``end``.

        Return the ID of the schedule after reading it back. An instance that already has this
        schedule keeps it, so a call without an answer can be repeated.
        """
        action = f"schedule the end of instance {instance_id}"
        endpoint = f"/api/v0/instances/{instance_id}/"
        body: dict[str, JsonValue] = {
            "start_time": start.timestamp(),
            "end_time": end.timestamp(),
            "api_endpoint": endpoint,
            "request_method": "DELETE",
            "request_body": {},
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
            if schedule.api_endpoint == endpoint and schedule.request_method in (None, "DELETE"):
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
        if isinstance(answer, dict) and answer.get("success") is False:
            raise ProviderUnavailable(f"Vast.ai did not {action}")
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
        waits = 0
        while True:
            try:
                with self._opener.open(request, timeout=self._timeout_seconds) as response:
                    content: bytes = response.read()
                break
            except HTTPError as error:
                code = _error_code(error)
                if error.code != 429:
                    raise _problem(action, error.code, code) from error
                if code == "search_quota_exceeded":
                    raise VastRefused(
                        "Vast.ai allows no more searches today. The limit ends at midnight UTC",
                        status=429,
                    ) from error
                seconds = _busy_wait(error.headers.get("Retry-After"))
                if waits == BUSY_WAITS or seconds > LONGEST_BUSY_WAIT_SECONDS:
                    raise VastBusy(
                        f"Vast.ai did not {action}, because it got too many requests. Try again "
                        "later"
                    ) from error
            except (OSError, HTTPException) as error:
                raise ProviderUnavailable(
                    f"Vast.ai did not answer the request to {action} ({_reason(error)})"
                ) from error
            waits += 1
            self._wait(seconds)
        try:
            answer: object = json.loads(content)
        except ValueError as error:
            raise ProviderUnavailable(_unreadable(action)) from error
        return answer


def _busy_wait(retry_after: str | None) -> float:
    """Return how long to wait. The documentation says that Vast.ai does not send this header."""
    if retry_after is None or re.fullmatch(r"[0-9]{1,9}(\.[0-9]+)?", retry_after) is None:
        return BUSY_WAIT_SECONDS
    return max(float(retry_after), BUSY_WAIT_SECONDS)


def _error_code(error: HTTPError) -> str:
    """Return Vast.ai's short code for an error. Its message can repeat parts of the request."""
    try:
        with error:
            answer = json.loads(error.read())
    except (OSError, HTTPException, ValueError):
        return ""
    code = answer.get("error") if isinstance(answer, dict) else None
    return code if isinstance(code, str) and re.fullmatch(r"[a-z_]{1,40}", code) else ""


def _problem(action: str, status: int, code: str) -> VastRefused | ProviderUnavailable:
    if 400 <= status < 500:
        return VastRefused(_refusal(action, status, code), status=status)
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


def _never_connected(error: BaseException | None) -> bool:
    """Tell whether an error came before Vast.ai could read the request."""
    cause = error.reason if isinstance(error, URLError) else None
    return isinstance(
        cause, (ConnectionRefusedError, socket.gaierror, ssl.SSLCertVerificationError)
    )


def _unreadable(action: str) -> str:
    return f"Forge cannot read the answer of Vast.ai to the request to {action}"


def _decode(model: type[AnswerT], answer: object, action: str) -> AnswerT:
    try:
        return model.model_validate(answer)
    except ValidationError as error:
        raise ProviderUnavailable(_unreadable(action)) from error
