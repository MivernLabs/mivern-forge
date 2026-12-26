"""Remove controls from text read from users and saved records."""

import re
import unicodedata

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
