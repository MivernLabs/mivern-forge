"""Registry image references shared by the compute and serial Modal profiles."""

import re
from typing import Annotated

from pydantic import AfterValidator


def _pinned(image: str) -> str:
    if len(image) > 512 or not re.fullmatch(r"\S+@sha256:[0-9a-f]{64}", image):
        raise ValueError("Write a registry image pinned with @sha256: and 64 lowercase hex digits")
    return image


PinnedImage = Annotated[str, AfterValidator(_pinned)]


def image_digest(image: str) -> str:
    """Return what identifies a pinned image. A mirror has another name for the same image."""
    return image.rpartition("@")[2]
