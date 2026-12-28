"""Remove controls from text read from users and saved records."""

import re
import unicodedata

# Discard complete CSI and OSC sequences before removing individual control characters.
_ANSI = re.compile(
    r"(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]|(?:\x1b\]|\x9d)[^\x07\x1b\x9c]*(?:\x07|\x1b\\|\x9c)"
)


def counted(number: int, noun: str) -> str:
    """Write a number with its noun, such as ``1 part`` or ``2,000 parts``."""
    return f"{number:,} {noun}" if number == 1 else f"{number:,} {noun}s"


def clean_text(text: str) -> str:
    """Keep saved text on Forge's own line and remove terminal controls."""
    text = _ANSI.sub("", text).translate(str.maketrans("\n\r\t", "   "))
    return "".join(ch for ch in text if unicodedata.category(ch) != "Cc")


def visible_text(text: str) -> str:
    """Join what is left without controls, line breaks and characters of no width."""
    text = _ANSI.sub("", text)
    return "".join(ch for ch in text if unicodedata.category(ch) not in {"Cc", "Cf"})


class TerminalText:
    """Remove terminal controls from text while preserving layout and handling split sequences."""

    def __init__(self) -> None:
        self.state = ""

    def strip_controls(self, text: str) -> str:
        # A sequence can go on in the next read, so its state stays. A line break always ends
        # it, because an unfinished one must not hide the lines after it.
        visible: list[str] = []
        for char in text:
            if char in "\n\r\t":
                self.state = ""
                visible.append(char)
            elif char == "\x1b":
                self.state = "escape"
            elif self.state == "escape":
                if char == "[":
                    self.state = "csi"
                elif char in "]PX^_":
                    self.state = "string"
                elif not " " <= char <= "/":
                    self.state = ""
            elif self.state == "csi":
                if not " " <= char <= "?":
                    self.state = ""
            elif self.state == "string":
                if char in "\x07\x18\x1a":
                    self.state = ""
            elif unicodedata.category(char) != "Cc":
                visible.append(char)
        return "".join(visible)


def encodable_text(text: str, encoding: str | None) -> str:
    """Keep the characters the stream supports and replace the rest."""
    if encoding is None:
        return text
    return text.encode(encoding, errors="replace").decode(encoding)
