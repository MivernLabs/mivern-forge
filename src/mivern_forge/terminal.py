"""Line-oriented layout and styling for Forge's console streams."""

from __future__ import annotations

import codecs
import os
import re
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TextIO

BOLD = "1"
DIM = "2"
RED = "31"
GREEN = "32"
YELLOW = "33"
CYAN = "36"

_STATES = {
    "succeeded": GREEN,
    "done": GREEN,
    "reused": GREEN,
    "published": GREEN,
    "failed": RED,
    "invalid": RED,
    "stopped": RED,
    "interrupted": YELLOW,
    "retrying": YELLOW,
    "cancelled": YELLOW,
    "cancelling": YELLOW,
    "unresolved": YELLOW,
    "unknown": YELLOW,
}
_SYMBOLS = {
    GREEN: ("✓", "ok"),
    RED: ("✗", "x"),
    YELLOW: ("!", "!"),
    CYAN: ("→", "->"),
    "": ("·", "-"),
}
# Discard complete CSI and OSC sequences before removing individual control characters.
_ANSI = re.compile(
    r"(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]|(?:\x1b\]|\x9d)[^\x07\x1b\x9c]*(?:\x07|\x1b\\|\x9c)"
)


def clean_text(text: str) -> str:
    """Keep saved text on Forge's own line and remove terminal controls."""
    text = _ANSI.sub("", text).translate(str.maketrans("\n\r\t", "   "))
    return "".join(ch for ch in text if unicodedata.category(ch) != "Cc")


def visible_text(text: str) -> str:
    """Join what is left without controls, line breaks and characters of no width."""
    text = _ANSI.sub("", text)
    return "".join(ch for ch in text if unicodedata.category(ch) not in {"Cc", "Cf"})


def width(text: str) -> int:
    """Count cells for plain text, including wide and combining characters."""
    return sum(
        2 if unicodedata.east_asian_width(ch) in {"W", "F"} else 1
        for ch in text
        if unicodedata.category(ch) not in {"Mn", "Me", "Cf"}
    )


@dataclass(frozen=True)
class Cell:
    text: str
    style: str = ""


class Terminal:
    def __init__(self, stream: TextIO, color: bool | None = None) -> None:
        self.stream = stream
        self.interactive = stream.isatty()
        self.color = self._use_color(color)
        self.utf8 = codecs.lookup(stream.encoding or "ascii").name == "utf-8"
        self.columns = 80
        if self.interactive:
            try:
                self.columns = os.get_terminal_size(stream.fileno()).columns or 80
            except OSError:
                pass
        self.today = datetime.now().astimezone().date()

    def _use_color(self, option: bool | None) -> bool:
        if option is not None:
            return option
        if os.environ.get("NO_COLOR"):
            return False
        forced = os.environ.get("FORCE_COLOR")
        if forced:
            return forced.lower() not in {"0", "false"}
        return self.interactive and os.environ.get("TERM") != "dumb"

    def paint(self, text: str, style: str = "") -> str:
        return f"\x1b[{style}m{text}\x1b[0m" if text and style and self.color else text

    def mark(self, text: str, style: str) -> Cell:
        symbol = _SYMBOLS[style][0 if self.utf8 else 1]
        return Cell(f"{symbol} {text}", style)

    def state(self, name: str) -> Cell:
        return self.mark(name, _STATES.get(name, ""))

    def write(self, line: str = "") -> None:
        self.stream.write(line + "\n")

    def clock(self, value: str) -> str:
        instant = _timestamp(value)
        if self.interactive:
            return f"{instant.astimezone():%H:%M:%S}"
        return f"{instant.astimezone(UTC):%H:%M:%S}Z"

    def stamp(self, value: str | None) -> str:
        if value is None:
            return ""
        try:
            instant = _timestamp(value).astimezone()
        except ValueError:
            return clean_text(value)
        date = "today" if instant.date() == self.today else instant.date().isoformat()
        return f"{date} {instant:%H:%M}"

    def paragraph(self, text: str, *, indent: str = "", style: str = "") -> None:
        """Fold Forge's own words. Write saved text, which can hold a path, with `write`."""
        text = clean_text(text)
        if not self.interactive or width(indent + text) <= self.columns:
            self.write(indent + self.paint(text, style))
            return
        # Split only at spaces between words. Long IDs and paths can exceed the screen width.
        line = ""
        for word in re.findall(r"\S+", text):
            joined = f"{line} {word}" if line else word
            if line and width(indent + joined) > self.columns:
                self.write(indent + self.paint(line, style))
                joined = word
            line = joined
        if line:
            self.write(indent + self.paint(line, style))

    def table(
        self,
        headers: Sequence[str],
        rows: Sequence[Sequence[Cell]],
        *,
        indent: str = "",
        optional: Mapping[int, int] | None = None,
        after_row: Callable[[int], None] | None = None,
    ) -> None:
        headings = tuple(clean_text(header) for header in headers)
        cells = [[Cell(clean_text(cell.text), cell.style) for cell in row] for row in rows]
        widths = [
            max(width(value) for value in (label, *(r[i].text for r in cells)))
            for i, label in enumerate(headings)
        ]
        optional = optional or {}
        required = [i for i in range(len(headings)) if i not in optional]
        columns = [i for i in range(len(headings)) if self.columns >= optional.get(i, 0)]
        available = self.columns - width(indent)

        def fits(indices: Sequence[int]) -> bool:
            return sum(widths[i] for i in indices) + 2 * (len(indices) - 1) <= available

        while columns != required and not fits(columns):
            priority = max(optional[i] for i in columns if i in optional)
            columns = [i for i in columns if optional.get(i) != priority]
        stacked = self.columns < 60 or not fits(columns)

        def row_line(row: Sequence[Cell]) -> str:
            fields = [
                self.paint(row[i].text, row[i].style) + " " * (widths[i] - width(row[i].text))
                for i in columns
            ]
            return indent + "  ".join(fields).rstrip()

        if not stacked or not cells:
            self.write(row_line([Cell(name, BOLD) for name in headings]))
        for index, row in enumerate(cells):
            if stacked:
                if index:
                    self.write()
                for i in columns:
                    if row[i].text:
                        label = self.paint(headings[i], BOLD)
                        self.write(f"{indent}{label}  {self.paint(row[i].text, row[i].style)}")
            else:
                self.write(row_line(row))
            if after_row is not None:
                after_row(index)


def _timestamp(value: str) -> datetime:
    instant = datetime.fromisoformat(value)
    return instant if instant.tzinfo is not None else instant.replace(tzinfo=UTC)


def duration(start: str, end: str | None) -> str:
    if end is None:
        return ""
    try:
        seconds = max(0, (_timestamp(end) - _timestamp(start)).total_seconds())
    except ValueError:
        return ""
    if seconds < 1:
        return f"{seconds:.2f}s"
    minutes, whole_seconds = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    parts = [f"{hours}h"] if hours else []
    if minutes:
        parts.append(f"{minutes}m")
    parts.append(f"{whole_seconds}s")
    return " ".join(parts)
