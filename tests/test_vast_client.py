"""The client of Vast.ai's API, against a loopback server that follows its documentation."""

from __future__ import annotations

import json
import socket
import ssl
import time
import traceback
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import JsonValue
from vast_standin import KEY, PRIVATE, Fault, VastStandIn, offer, serve_vast

from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable
from mivern_forge.compute.vast_client import (
    InstanceRequest,
    NothingRented,
    OfferGone,
    VastBusy,
    VastClient,
    VastKey,
    VastRefused,
)

LABEL = "forge-57892799d2f74a1c941f6213011a87d2-1798326022"
REQUEST = InstanceRequest(
    image="example.com/step@sha256:" + "0" * 64,
    label=LABEL,
    disk_gb=32,
    args=("python3", "-c", "pass"),
    onstart="env",
    environment={"FORGE_JOB": "private-job"},
)
START = datetime(2026, 12, 26, 18, 0, tzinfo=UTC)
END = START + timedelta(hours=24)

Call = Callable[[VastClient], object]
CALLS: dict[str, Call] = {
    "search": lambda client: client.search_offers({}),
    "create": lambda client: client.create_instance(1, REQUEST),
    "show": lambda client: client.show_instance(1),
    "list": lambda client: client.list_instances(),
    "destroy": lambda client: client.destroy_instance(1),
    "schedule": lambda client: client.schedule_destroy(1, start=START, end=END),
    "schedules": lambda client: client.schedule_destroy(1, start=START, end=END),
    "unschedule": lambda client: client.delete_schedule(1),
}


@pytest.fixture
def vast() -> Iterator[VastStandIn]:
    with serve_vast() as server:
        server.offers = [offer(1), offer(2)]
        yield server


@pytest.fixture
def waits() -> list[float]:
    return []


@pytest.fixture
def client(vast: VastStandIn, waits: list[float]) -> VastClient:
    """A client whose waits pass at once and are written down."""
    return VastClient(VastKey(KEY), endpoint=vast.endpoint, wait=waits.append)


def chain(error: BaseException | None) -> list[BaseException]:
    """Return an error with all of its causes and contexts."""
    if error is None:
        return []
    return [error, *chain(error.__cause__), *chain(error.__context__)]


def assert_own_errors(error: BaseException) -> None:
    """Check that no error of a library is kept, because it can hold what Vast.ai sent."""
    kinds = {type(item).__module__ for item in chain(error)}
    assert kinds <= {"mivern_forge.compute.vast_client", "mivern_forge.compute.remote"}


def test_the_key_comes_from_the_places_of_the_command_line_of_vast(tmp_path: Path) -> None:
    default, moved = tmp_path / ".config", tmp_path / "moved"
    old = tmp_path / ".vast_api_key"
    old.write_text("old\n")
    assert VastKey.find({}, tmp_path).value == "old"
    for folder in (default, moved):
        (folder / "vastai").mkdir(parents=True)
        (folder / "vastai" / "vast_api_key").write_text(f"{folder.name}\n")
    assert VastKey.find({"VAST_API_KEY": " "}, tmp_path).value == ".config"
    assert VastKey.find({"XDG_CONFIG_HOME": str(moved)}, tmp_path).value == "moved"
    found = VastKey.find({"VAST_API_KEY": " variable\n"}, tmp_path)
    assert found.value == "variable"
    assert "variable" not in repr(found)


def test_a_missing_key_names_the_places(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match=r"Set VAST_API_KEY, or .*\.config/vastai/vast_api_key"):
        VastKey.find({}, tmp_path)


@pytest.mark.parametrize("value", ["two words", "two\nlines", "a\x00b", "clé"])
def test_a_key_that_cannot_be_sent_is_refused_without_its_value(tmp_path: Path, value: str) -> None:
    (tmp_path / ".vast_api_key").write_text(value, encoding="utf-8")
    for environment in ({}, {"VAST_API_KEY": value}):
        with pytest.raises(RuntimeError, match="does not hold a Vast.ai API key") as caught:
            VastKey.find(environment, tmp_path)
        assert all(value not in repr(error) for error in chain(caught.value))


@pytest.mark.parametrize("value", ["", "two words", "two\nlines", "a\x00b", "clé"])
def test_every_key_is_checked(value: str) -> None:
    with pytest.raises(ValueError, match="cannot be empty or have a space") as caught:
        VastKey(value)
    assert not value or value not in str(caught.value)


def test_a_search_sends_the_query_and_returns_the_offers(
    vast: VastStandIn, client: VastClient
) -> None:
    query: dict[str, JsonValue] = {"num_gpus": {"eq": 1}, "type": "on-demand"}
    found = client.search_offers(query)
    assert [item.id for item in found] == [1, 2]
    assert (found[0].gpu_name, found[0].dph_total, found[0].geolocation) == (
        "Tesla T4",
        0.096,
        "Quebec, CA",
    )
    assert vast.requests[0].body == query


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("dph_total", None),
        ("dph_total", True),
        ("dph_total", "0.1"),
        ("gpu_ram", None),
        ("gpu_ram", False),
        ("num_gpus", True),
        ("inet_up_cost", None),
        ("inet_down_cost", None),
        ("duration", None),
        ("duration", False),
    ],
)
def test_an_offer_without_a_usable_number_is_left_out(
    vast: VastStandIn, client: VastClient, name: str, value: object
) -> None:
    missing = offer(4)
    del missing[name]
    vast.offers = [offer(1), offer(3, **{name: value}), missing, offer(2)]
    assert [item.id for item in client.search_offers({})] == [1, 2]


def test_a_new_instance_gets_the_whole_request(vast: VastStandIn, client: VastClient) -> None:
    number = client.create_instance(2, REQUEST)
    assert vast.instances[number]["label"] == LABEL
    (request,) = vast.requests
    assert request.number == 2
    assert request.body == {
        "image": REQUEST.image,
        "label": LABEL,
        "disk": 32,
        "env": {"FORGE_JOB": "private-job"},
        "runtype": "args",
        "args": ["python3", "-c", "pass"],
        "onstart": "env",
        "target_state": "running",
        "cancel_unavail": True,
    }
    assert "private-job" not in repr(REQUEST)


def test_an_offer_that_is_gone_comes_with_a_general_code(
    vast: VastStandIn, client: VastClient
) -> None:
    vast.offers = []
    with pytest.raises(OfferGone, match=r"\(HTTP 400, no_such_ask\)$"):
        client.create_instance(5, REQUEST)
    for message in (
        "error 400/1: private_text  no_such_ask",
        "error 404/3603: no_such_ask-private_text",
        "no_such_ask",
        5,
    ):
        body = json.dumps({"error": "invalid_args", "msg": message}).encode()
        vast.faults = [Fault("create", status=400, body=body)]
        with pytest.raises(VastRefused, match=r"\(HTTP 400, invalid_args\)$") as caught:
            client.create_instance(5, REQUEST)
        assert type(caught.value) is VastRefused
    # Only HTTP 400 is known to come with this code. After another one a machine can exist.
    body = json.dumps({"error": "no_such_ask"}).encode()
    vast.faults = [Fault("create", status=422, body=body)]
    with pytest.raises(ProviderUnavailable, match="does not know whether an instance exists"):
        client.create_instance(5, REQUEST)


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (400, VastRefused),
        (401, VastRefused),
        (403, VastRefused),
        (404, OfferGone),
        (410, OfferGone),
        (302, ProviderUnavailable),
        (409, ProviderUnavailable),
        (500, ProviderUnavailable),
        (502, ProviderUnavailable),
        (503, ProviderUnavailable),
        (504, ProviderUnavailable),
    ],
)
def test_an_error_after_a_create_request_says_whether_an_instance_can_exist(
    vast: VastStandIn, client: VastClient, status: int, expected: type[Exception]
) -> None:
    vast.faults = [Fault("create", status=status)]
    with pytest.raises(Exception) as caught:
        client.create_instance(1, REQUEST)
    assert type(caught.value) is expected
    assert vast.count("create") == 1


@pytest.mark.parametrize(
    "fault",
    [
        Fault("create", "after"),
        Fault("create", "after", status=200, body=b"<html>"),
        Fault("create", "after", status=200, body=b"[]"),
        Fault("create", "after", status=200, body=b'{"success": false}'),
        Fault("create", "after", status=200, body=b'{"success": false, "new_contract": 5}'),
        Fault("create", "after", status=200, body=b"[" * 200_000),
        Fault("create", "after", status=302, headers={"Location": "http://["}),
        Fault("create", "after", status=200, body=b'{"new_contract": true}'),
        Fault("create", "after", status=502),
        Fault("create", "after", silent=True),
    ],
)
def test_a_lost_answer_leaves_an_instance_that_the_label_finds(
    vast: VastStandIn, fault: Fault
) -> None:
    client = VastClient(VastKey(KEY), endpoint=vast.endpoint, timeout_seconds=0.5)
    vast.faults = [fault]
    vast.add_instance("another-tool")
    with pytest.raises(ProviderUnavailable):
        client.create_instance(1, REQUEST)
    assert vast.count("create") == 1
    (found,) = client.list_instances(LABEL)
    assert vast.instances[found.id]["label"] == LABEL


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (ConnectionRefusedError(), NothingRented),
        (socket.gaierror(8, "unknown name"), NothingRented),
        (ssl.SSLCertVerificationError(), NothingRented),
        (TimeoutError(), ProviderUnavailable),
        (ConnectionResetError(), ProviderUnavailable),
    ],
)
def test_only_a_failed_connection_shows_that_nothing_was_rented(
    client: VastClient,
    monkeypatch: pytest.MonkeyPatch,
    error: OSError,
    expected: type[Exception],
) -> None:
    def fail(*args: object, **options: object) -> None:
        raise error

    monkeypatch.setattr(socket, "create_connection", fail)
    with pytest.raises(expected):
        client.create_instance(1, REQUEST)
    with pytest.raises(ProviderUnavailable):
        client.list_instances()


def test_a_call_that_comes_too_early_waits_and_is_repeated(
    vast: VastStandIn, client: VastClient, waits: list[float]
) -> None:
    plain = Fault("create", status=429, body=b"API requests too frequent")
    vast.faults = [plain, Fault("create", status=429, headers={"Retry-After": "12"}), plain]
    client.create_instance(1, REQUEST)
    assert waits == [5, 12, 5]
    assert len(vast.instances) == 1


def test_a_busy_service_ends_the_call_after_three_waits(
    vast: VastStandIn, client: VastClient, waits: list[float]
) -> None:
    vast.faults = [Fault(action, status=429) for action in ("create", "destroy") for _ in range(4)]
    with pytest.raises(NothingRented, match="too many requests"):
        client.create_instance(1, REQUEST)
    with pytest.raises(VastBusy):
        client.destroy_instance(1)
    assert waits == [5] * 6
    assert (vast.count("create"), vast.count("destroy")) == (4, 4)


def test_all_waits_of_a_call_have_one_limit(vast: VastStandIn) -> None:
    now, waits = [100.0], []

    def wait(seconds: float) -> None:
        waits.append(seconds)
        now[0] += seconds

    client = VastClient(
        VastKey(KEY), endpoint=vast.endpoint, timeout_seconds=60, clock=lambda: now[0], wait=wait
    )
    vast.faults = [Fault("list", status=429, headers={"Retry-After": "25"})] * 3
    with pytest.raises(VastBusy):
        client.list_instances()
    assert (waits, vast.count("list")) == ([25, 25], 3)


@pytest.mark.parametrize(
    ("slow", "expected"),
    [
        (b"HTTP/1.1 ", ProviderUnavailable),
        (b"HTTP/1.1 200 OK\r\nX-Slow: ", ProviderUnavailable),
        (b"HTTP/1.1 200 OK\r\nContent-Length: 60000\r\n\r\n", ProviderUnavailable),
        # The status says enough without the rest of the answer.
        (b"HTTP/1.1 403 No\r\nContent-Length: 60000\r\n\r\n", VastRefused),
    ],
)
def test_an_answer_that_arrives_byte_by_byte_ends(
    vast: VastStandIn, slow: bytes, expected: type[Exception]
) -> None:
    now = [0.0]

    def clock() -> float:
        now[0] += 1  # Each look at the clock comes a second later.
        return now[0]

    client = VastClient(VastKey(KEY), endpoint=vast.endpoint, timeout_seconds=20, clock=clock)
    vast.faults = [Fault("destroy", slow=slow)]
    started = time.monotonic()
    with pytest.raises(expected):
        client.destroy_instance(7)
    assert time.monotonic() - started < 5
    assert now[0] > 20


def test_a_used_up_search_quota_is_not_repeated(
    vast: VastStandIn, client: VastClient, waits: list[float]
) -> None:
    vast.faults = [Fault("search", status=429, body=b'{"error": "search_quota_exceeded"}')]
    with pytest.raises(VastRefused, match="midnight UTC"):
        client.search_offers({})
    assert (waits, vast.count("search")) == ([], 1)


def test_a_used_up_quota_at_a_create_request_means_that_nothing_was_rented(
    vast: VastStandIn, client: VastClient
) -> None:
    vast.faults = [Fault("create", status=429, body=b'{"error": "search_quota_exceeded"}')]
    with pytest.raises(VastRefused):
        client.create_instance(1, REQUEST)
    assert vast.instances == {}


@pytest.mark.parametrize(
    "page",
    [
        {"instances": [{"id": 5}], "next_token": "again"},
        {"instances": [{"id": 5}], "total_instances": 2},
        {"instances": [{"id": 5}, {"id": 5}], "total_instances": 2, "next_token": None},
        {"instances": [], "total_instances": 1, "next_token": ""},
        {"instances": [], "instances_found": 1},
        {"success": False, "instances": []},
    ],
)
def test_a_list_with_a_gap_is_no_list(
    vast: VastStandIn, client: VastClient, page: dict[str, object]
) -> None:
    vast.faults = [Fault("list", status=200, body=json.dumps(page).encode())] * 3
    with pytest.raises(ProviderUnavailable):
        client.list_instances(LABEL)
    assert vast.count("list") <= 2


@pytest.mark.parametrize("rest", [{}, {"next_token": None}, {"total_instances": None}])
def test_a_list_without_a_token_ends(
    vast: VastStandIn, client: VastClient, rest: dict[str, object]
) -> None:
    body = json.dumps({"instances": [{"id": 5}], **rest}).encode()
    vast.faults = [Fault("list", status=200, body=body)]
    assert [item.id for item in client.list_instances()] == [5]


def test_a_list_has_every_page_and_no_environment(vast: VastStandIn, client: VastClient) -> None:
    numbers = [vast.add_instance(f"label-{index}") for index in range(60)]
    found = client.list_instances()
    assert [item.id for item in found] == numbers
    assert vast.count("list") == 3
    assert PRIVATE not in repr(found)
    columns = {"id", "label", "actual_status", "status_msg", "dph_total"}
    assert all(set(json.loads(item.query["select_cols"])) == columns for item in vast.requests)


@pytest.mark.parametrize("filters", [True, False])
def test_a_label_finds_only_its_own_instances(
    vast: VastStandIn, client: VastClient, filters: bool
) -> None:
    vast.filters = filters
    for label in (None, "", LABEL + "0", "another-tool"):
        vast.add_instance(label)
    assert client.list_instances(LABEL) == ()
    number = vast.add_instance(LABEL)
    assert [item.id for item in client.list_instances(LABEL)] == [number]


def test_an_instance_that_is_gone_shows_as_none(vast: VastStandIn, client: VastClient) -> None:
    number = vast.add_instance(LABEL, actual_status="running")
    shown = client.show_instance(number)
    assert shown is not None
    assert (shown.id, shown.label, shown.actual_status, shown.dph_total) == (
        number,
        LABEL,
        "running",
        0.096,
    )
    assert PRIVATE not in repr(shown)
    assert client.show_instance(number + 1) is None
    vast.faults = [Fault("show", status=404)]
    assert client.show_instance(number) is None


@pytest.mark.parametrize(
    "body",
    [b'{"instances": {"id": 8}}', b'{"success": false, "instances": null}', b"{}", b"null"],
)
def test_an_answer_about_something_else_does_not_say_that_an_instance_is_gone(
    vast: VastStandIn, client: VastClient, body: bytes
) -> None:
    vast.faults = [Fault("show", status=200, body=body)]
    with pytest.raises(ProviderUnavailable):
        client.show_instance(7)


def test_a_call_changes_only_the_instance_and_the_schedule_that_it_names(
    vast: VastStandIn, client: VastClient
) -> None:
    other = vast.add_instance("another-tool")
    # A schedule that starts the instance has the same address as one that destroys it.
    kept = {vast.add_schedule(other), vast.add_schedule(other, "PUT")}
    number = client.create_instance(1, REQUEST)
    schedule = client.schedule_destroy(number, start=START, end=END)
    assert schedule not in kept
    assert client.delete_schedule(schedule)
    assert client.destroy_instance(number)
    assert (set(vast.instances), set(vast.schedules)) == ({other}, kept)
    assert not client.delete_schedule(schedule)
    assert not client.destroy_instance(number)
    assert (set(vast.instances), set(vast.schedules)) == ({other}, kept)


def test_a_deletion_that_vast_did_not_do_is_an_error(vast: VastStandIn, client: VastClient) -> None:
    failed = b'{"success": false}'
    vast.faults = [Fault(action, status=200, body=failed) for action in ("destroy", "unschedule")]
    with pytest.raises(ProviderUnavailable, match="did not destroy instance 7"):
        client.destroy_instance(7)
    with pytest.raises(ProviderUnavailable, match="did not delete schedule 8"):
        client.delete_schedule(8)


@pytest.mark.parametrize("body", [b"[]", b"true", b'"gone"', b"null", b""])
def test_only_an_object_confirms_a_deletion(
    vast: VastStandIn, client: VastClient, body: bytes
) -> None:
    vast.faults = [Fault("destroy", status=200, body=body)]
    with pytest.raises(ProviderUnavailable, match="cannot read the answer"):
        client.destroy_instance(7)


def test_a_schedule_asks_for_a_deletion_every_hour(vast: VastStandIn, client: VastClient) -> None:
    number = client.schedule_destroy(7, start=START, end=END)
    assert vast.schedules[number] == {
        "id": number,
        "min_of_the_hour": 0,
        "start_time": START.timestamp(),
        "end_time": END.timestamp(),
        "api_endpoint": "/api/v0/instances/7/",
        "request_method": "DELETE",
        "request_body": {"instance_id": 7},
        "day_of_the_week": None,
        "hour_of_the_day": None,
        "frequency": "HOURLY",
        "instance_id": 7,
    }


def test_a_schedule_starts_at_a_whole_second(vast: VastStandIn, client: VastClient) -> None:
    fraction = timedelta(milliseconds=250)
    number = client.schedule_destroy(7, start=START + fraction, end=END + fraction)
    assert vast.schedules[number]["end_time"] == END.timestamp()
    assert client.schedule_destroy(7, start=START + fraction, end=END + fraction) == number


def test_a_schedule_with_a_lost_answer_is_found_again(
    vast: VastStandIn, client: VastClient
) -> None:
    vast.faults = [Fault("schedule", "after")]
    with pytest.raises(ProviderUnavailable):
        client.schedule_destroy(7, start=START, end=END)
    (number,) = vast.schedules
    assert client.schedule_destroy(7, start=START, end=END) == number


def test_a_schedule_counts_only_when_vast_lists_it(vast: VastStandIn, client: VastClient) -> None:
    vast.faults = [Fault("schedule", status=200)]
    with pytest.raises(ProviderUnavailable, match="does not list the schedule"):
        client.schedule_destroy(7, start=START, end=END)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("api_endpoint", "/api/v0/instances/8/"),
        ("request_method", "PUT"),
        ("instance_id", 8),
        ("frequency", "DAILY"),
        ("day_of_the_week", 0),
        ("hour_of_the_day", 0),
        ("end_time", END.timestamp() + 3600),
        ("end_time", END.timestamp() - 1),
    ],
)
def test_a_listed_schedule_that_differs_is_not_ours(
    vast: VastStandIn, client: VastClient, name: str, value: object
) -> None:
    vast.listed_fields += ("request_method",)
    number = client.schedule_destroy(7, start=START, end=END)
    vast.schedules[number][name] = value
    vast.faults = [Fault("schedule", status=422)]
    with pytest.raises(ProviderUnavailable, match="does not list the schedule"):
        client.schedule_destroy(7, start=START, end=END)


def test_a_field_that_vast_does_not_list_is_no_reason_against_a_schedule(
    vast: VastStandIn, client: VastClient
) -> None:
    end = END + timedelta(microseconds=600_000)
    number = client.schedule_destroy(7, start=START, end=end)
    vast.schedules[number]["end_time"] = int(end.timestamp())
    assert client.schedule_destroy(7, start=START, end=end) == number
    vast.listed_fields = ("id", "api_endpoint")
    assert client.schedule_destroy(7, start=START, end=end) == number


@pytest.mark.parametrize("action", CALLS)
def test_a_wrong_key_is_a_refusal_and_never_a_missing_instance(
    vast: VastStandIn, client: VastClient, action: str
) -> None:
    vast.key = "another key"
    with pytest.raises(VastRefused, match="does not know the API key") as caught:
        CALLS[action](client)
    assert isinstance(caught.value, ProviderRefused)


@pytest.mark.parametrize(
    ("action", "status"),
    [
        *((action, status) for action in CALLS for status in (403, 418, 500)),
        # Forge reads the content of these answers.
        *((action, 200) for action in ("search", "create", "show", "list", "schedules")),
    ],
)
def test_an_error_shows_neither_the_key_nor_the_answer(
    vast: VastStandIn, client: VastClient, action: str, status: int
) -> None:
    body = json.dumps(
        {
            "error": f"{PRIVATE} {KEY}",
            "msg": f"{PRIVATE} {KEY}",
            **dict.fromkeys(("offers", "instances", "new_contract"), f"{PRIVATE} {KEY}"),
        }
    ).encode()
    vast.faults = [Fault(action, status=status, body=body)]
    with pytest.raises((ProviderRefused, ProviderUnavailable)) as caught:
        CALLS[action](client)
    shown = "".join(traceback.format_exception(caught.value))
    assert PRIVATE not in shown
    assert KEY not in shown
    assert_own_errors(caught.value)


@pytest.mark.parametrize("action", CALLS)
def test_an_answer_that_is_not_http_stays_out_of_the_error(
    vast: VastStandIn, client: VastClient, action: str
) -> None:
    vast.faults = [Fault(action, slow=f"{PRIVATE}\r\n".encode())]
    with pytest.raises(ProviderUnavailable, match="BadStatusLine") as caught:
        CALLS[action](client)
    assert_own_errors(caught.value)


def test_the_code_of_a_refusal_is_shown(vast: VastStandIn, client: VastClient) -> None:
    vast.faults = [Fault("destroy", status=403, body=b'{"error": "invalid_args"}')]
    message = r"refused to destroy instance 7 \(HTTP 403, invalid_args\)\. The API key may lack"
    with pytest.raises(VastRefused, match=message):
        client.destroy_instance(7)


def test_a_redirect_does_not_get_the_key(vast: VastStandIn, client: VastClient) -> None:
    with serve_vast() as other:
        for action, call in CALLS.items():
            address = {"Location": f"{other.endpoint}/api/v1/instances/"}
            vast.faults = [Fault(action, status=302, headers=address)]
            with pytest.raises(ProviderUnavailable, match="HTTP 302"):
                call(client)
        assert other.requests == []
