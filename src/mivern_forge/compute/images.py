"""Registry image references of compute requests and profiles."""

import re
from collections.abc import Mapping
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidatorFunctionWrapHandler,
    WrapValidator,
)


def _pinned(image: str) -> str:
    if len(image) > 512 or not re.fullmatch(r"\S+@sha256:[0-9a-f]{64}", image):
        raise ValueError("Write a registry image pinned with @sha256: and 64 lowercase hex digits")
    return image


PinnedImage = Annotated[str, AfterValidator(_pinned)]


LOCKED_KEY = r"locked:[a-f0-9]{64}"


def image_digest(image: str) -> str:
    """Return what identifies a pinned image. A mirror has another name for the same image."""
    return image if re.fullmatch(LOCKED_KEY, image) else image.rpartition("@")[2]


class LockedImage(BaseModel):
    """A uv project and dependency selections for a Modal image."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid", hide_input_in_errors=True)

    project: str = Field(min_length=1)
    python: Literal["3.11", "3.12", "3.13", "3.14"]
    extras: tuple[str, ...] = Field(default=(), strict=False)
    groups: tuple[str, ...] = Field(default=(), strict=False)


_registry_image = TypeAdapter(PinnedImage, config=ConfigDict(strict=True))
_locked_image = TypeAdapter(LockedImage)


def _parse_image(value: object, handler: ValidatorFunctionWrapHandler) -> str | LockedImage:
    if isinstance(value, Mapping):
        return _locked_image.validate_python(dict(value))
    if isinstance(value, LockedImage):
        return value
    return _registry_image.validate_python(value)


ImageSpec = Annotated[PinnedImage | LockedImage, WrapValidator(_parse_image)]
