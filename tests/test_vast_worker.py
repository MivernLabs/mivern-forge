"""The live log of a worker on a rented machine."""

from __future__ import annotations

import os
import time
from collections.abc import Iterator
from contextlib import suppress
from threading import Event

import pytest
from test_remote_worker import until

from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable
from mivern_forge.compute.vast_worker import CopiedOutput, LogPieces

LOST = ProviderUnavailable("The answer was lost")


class Saved:
    """What the bucket has, and what the next saves do. ``LOST`` saves and then fails."""

    def __init__(self, *errors: Exception | None) -> None:
        self.files: dict[str, bytes] = {}
        self.errors = list(errors)

    def __call__(self, path: str, content: bytes) -> None:
        error = self.errors.pop(0) if self.errors else None
        if error is not None and error is not LOST:
            raise error
        if path in self.files:
            raise FileExistsError(path)
        self.files[path] = content
        if error is not None:
            raise error


@pytest.fixture
def full_pipe() -> Iterator[int]:
    """Return an output that takes nothing, because nobody reads it."""
    reader, writer = os.pipe()
    os.set_blocking(writer, False)
    with suppress(BlockingIOError):
        while True:
            os.write(writer, b"x" * 512)
    os.set_blocking(writer, True)
    yield writer
    os.close(reader)
    os.close(writer)


def test_new_output_becomes_the_next_piece() -> None:
    saved = Saved()
    pieces = LogPieces(saved, "live/one", seconds=0.01)
    pieces.start()
    pieces.add(b"first\n")
    until(lambda: len(saved.files) == 1)
    time.sleep(0.05)  # Without new output there is no new piece.
    pieces.add(b"second\n")
    until(lambda: len(saved.files) == 2)
    pieces.add(b"the end")
    pieces.end(5)
    assert saved.files == {
        "live/one/000001.txt": b"first\n",
        "live/one/000002.txt": b"second\n",
        "live/one/000003.txt": b"the end",
    }


def test_a_piece_keeps_its_number_and_content_until_it_is_saved() -> None:
    saved = Saved(ProviderUnavailable(), ProviderRefused(), RuntimeError(), None, LOST)
    pieces = LogPieces(saved, "live/one", seconds=0.01)
    pieces.add(b"first\n")
    pieces.start()
    until(lambda: len(saved.errors) < 5)
    pieces.add(b"second\n")
    until(lambda: not saved.errors)
    pieces.add(b"third\n")
    pieces.end(5)
    assert saved.files == {
        "live/one/000001.txt": b"first\n",
        "live/one/000002.txt": b"second\n",
        "live/one/000003.txt": b"third\n",
    }


def test_output_that_is_too_fast_leaves_out_the_oldest() -> None:
    saved = Saved()
    pieces = LogPieces(saved, "live/one", seconds=60, piece_bytes=300)
    for number in range(100):
        pieces.add(f"line {number:04}\n".encode())
    pieces.start()
    pieces.end(5)
    (content,) = saved.files.values()
    assert len(content) <= 300
    assert content.startswith(b"\nforge: 800 bytes are left out here. log.txt has them\n")
    assert content.endswith(b"line 0098\nline 0099\n")


@pytest.mark.parametrize("error", [None, KeyboardInterrupt])
def test_a_save_that_hangs_holds_up_nothing(error: type[BaseException] | None) -> None:
    hangs, goes_on = Event(), Event()

    def save(path: str, content: bytes) -> None:
        hangs.set()
        goes_on.wait(30)

    pieces = LogPieces(save, "live/one", seconds=0.01)
    started = time.monotonic()
    try:
        with CopiedOutput(pieces):
            os.write(1, b"x")
            assert hangs.wait(5)
            for _ in range(100):  # More than a pipe holds.
                os.write(1, b"y" * 64 * 1024)
            printed = time.monotonic() - started
            if error is not None:
                raise error
    except KeyboardInterrupt:
        pass
    assert printed < 3
    assert time.monotonic() - started < printed + (6.5 if error is None else 2.5)
    goes_on.set()


def test_the_output_still_goes_where_it_went(capfd: pytest.CaptureFixture[str]) -> None:
    saved = Saved()
    with CopiedOutput(LogPieces(saved, "live/one", seconds=60)):
        os.write(1, "eins é\n".encode())
    os.write(1, b"after\n")
    assert capfd.readouterr().out == "eins é\nafter\n"
    assert b"".join(saved.files.values()).decode() == "eins é\n"


def test_an_output_that_nobody_reads_costs_no_piece(full_pipe: int) -> None:
    saved = Saved()
    before = os.dup(1)
    os.dup2(full_pipe, 1)
    started = time.monotonic()
    try:
        with CopiedOutput(LogPieces(saved, "live/one", seconds=60)):
            for number in range(5):
                os.write(1, f"line {number}\n".encode() * 4000)
    finally:
        os.dup2(before, 1)
        os.close(before)
    assert time.monotonic() - started < 3
    text = b"".join(saved.files.values()).decode()
    assert text.count("line ") == 20_000
