"""Load the profile for planning individual compute steps on Modal."""

import re
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import Field, ValidationError, field_validator

from mivern_forge.compute.images import PinnedImage
from mivern_forge.compute.records import ComputeRecord, Duration, Placement

_ModalName = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")]
_ModalObjectName = Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,64}$")]


class ModalPlacement(Placement, extra="forbid"):
    pass


class ModalProfile(ComputeRecord, extra="forbid"):
    provider: Literal["modal"]
    volume: _ModalObjectName
    environment: _ModalName | None = None
    image: PinnedImage | None = None
    registry_secret: _ModalObjectName | None = None
    placement: ModalPlacement | None = None
    preemptible: bool = True
    max_queue_time: Duration = 3600.0

    @field_validator("environment")
    @classmethod
    def environment_name(cls, value: str | None) -> str | None:
        if value is not None and value.lower().startswith("en-"):
            raise ValueError("Write an environment name. Modal keeps the en- prefix for its IDs")
        return value

    @field_validator("volume", "registry_secret")
    @classmethod
    def object_name(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"ap-[A-Za-z0-9]{22}", value):
            raise ValueError("Write a Modal object name that does not conflict with an App ID")
        return value


def load_profile(path: str | Path) -> ModalProfile:
    """Read and validate a YAML profile without importing the provider SDK.

    Raise ValueError if the profile is invalid.
    """
    from mivern_forge.compute.provider_rules import MODAL_RULES, provider_rules
    from mivern_forge.config import _UniqueKeyLoader

    path = Path(path)
    try:
        raw: object = yaml.load(path.read_text(encoding="utf-8"), Loader=_UniqueKeyLoader)
    except (OSError, UnicodeError, ValueError, yaml.YAMLError) as error:
        raise ValueError(f"{path}: write a valid YAML profile. {error}") from error
    provider = raw.get("provider") if isinstance(raw, dict) else None
    rules = provider_rules(provider) if isinstance(provider, str) else None
    rules = rules or MODAL_RULES  # Keep the literal-field validation for invalid provider values.
    try:
        return rules.profile_type.model_validate(raw)
    except ValidationError as error:
        problems = []
        for detail in error.errors(include_url=False, include_input=False):
            field = ".".join(map(str, detail["loc"])) or "profile"
            message = detail["msg"]
            if detail["type"] == "extra_forbidden":
                message = "Remove this unknown field"
            elif detail["type"] == "string_pattern_mismatch":
                message = "Write the Modal name using up to 64 letters, digits, dots, _ or -"
                if field == "environment":
                    message += ", with a letter or digit first"
            elif detail["type"] == "value_error":
                message = message.removeprefix("Value error, ")
            problems.append(f"  {field}: {message}")
        raise ValueError(
            f"{path}: invalid {rules.label} profile\n" + "\n".join(problems)
        ) from error
