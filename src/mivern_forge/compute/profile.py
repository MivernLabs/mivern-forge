"""Load the profile that says where steps with a compute request run."""

import re
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import AfterValidator, Field, FiniteFloat, ValidationError, field_validator

from mivern_forge.compute.images import ImageSpec, LockedImage, PinnedImage
from mivern_forge.compute.r2_objects import R2Bucket
from mivern_forge.compute.records import ComputeRecord, Duration, Placement

_ModalName = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")]


def _object_name(value: str) -> str:
    if re.fullmatch(r"ap-[A-Za-z0-9]{22}", value):
        raise ValueError("Write a Modal object name that does not conflict with an App ID")
    return value


_ModalObjectName = Annotated[
    str, Field(pattern=r"^[A-Za-z0-9_.-]{1,64}$"), AfterValidator(_object_name)
]


class ModalPlacement(Placement, extra="forbid"):
    pass


class ModalProfile(ComputeRecord, extra="forbid"):
    provider: Literal["modal"]
    volume: _ModalObjectName
    environment: _ModalName | None = None
    image: ImageSpec | None = None
    registry_secret: _ModalObjectName | None = None
    # Modal puts the variables of these Secrets into the containers of every step of the profile.
    secrets: tuple[_ModalObjectName, ...] = Field(default=(), strict=False)
    placement: ModalPlacement | None = None
    preemptible: bool = True
    max_queue_time: Duration = 3600.0

    @field_validator("environment")
    @classmethod
    def environment_name(cls, value: str | None) -> str | None:
        if value is not None and value.lower().startswith("en-"):
            raise ValueError("Write an environment name. Modal keeps the en- prefix for its IDs")
        return value

    @field_validator("secrets")
    @classmethod
    def secrets_are_different(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if len(set(value)) != len(value):
            raise ValueError("Write each Modal Secret once")
        return value


class VastStorage(R2Bucket, extra="forbid"):
    kind: Literal["r2"]

    @property
    def location(self) -> R2Bucket:
        return R2Bucket.model_validate(self.model_dump(exclude={"kind"}))


class VastPlacement(ComputeRecord, extra="forbid"):
    region: str | None = None


class VastProfile(ComputeRecord, extra="forbid"):
    """Where a step runs at Vast.ai, and what it may cost. Prices are in USD."""

    provider: Literal["vast"]
    # For the GPUs and the disk together.
    max_price_per_hour: FiniteFloat = Field(gt=0)
    # For the transfer in each direction.
    max_price_per_gb: FiniteFloat = Field(ge=0)
    storage: VastStorage
    image: PinnedImage | None = None
    max_queue_time: Duration = 1200.0
    datacenter: bool = True
    placement: VastPlacement | None = None
    min_cuda: FiniteFloat | None = Field(default=None, gt=0)
    preemptible: Literal[False] = False

    @field_validator("image", mode="before")
    @classmethod
    def registry_image_only(cls, value: object) -> object:
        if isinstance(value, (dict, LockedImage)):
            raise ValueError(
                "Use a digest-pinned registry image for Vast.ai or use a Modal profile"
            )
        return value


ComputeProfile = ModalProfile | VastProfile


def load_profile(path: str | Path) -> ComputeProfile:
    """Read and validate a YAML profile without importing the provider SDK.

    Raise ValueError if the profile is invalid.
    """
    from mivern_forge.compute.provider_rules import MODAL_RULES, PROVIDER_NAMES, provider_rules
    from mivern_forge.config import _UniqueKeyLoader

    path = Path(path)
    try:
        raw: object = yaml.load(path.read_text(encoding="utf-8"), Loader=_UniqueKeyLoader)
    except (OSError, UnicodeError, ValueError, yaml.YAMLError) as error:
        raise ValueError(f"{path}: write a valid YAML profile. {error}") from error
    provider = raw.get("provider") if isinstance(raw, dict) else None
    rules = provider_rules(provider) if isinstance(provider, str) else None
    known = rules is not None
    rules = rules or MODAL_RULES  # Say what else is wrong beside an invalid provider.
    try:
        profile: ComputeProfile = rules.profile_type.model_validate(raw)
    except ValidationError as error:
        problems = []
        for detail in error.errors(include_url=False, include_input=False):
            field = ".".join(map(str, detail["loc"])) or "profile"
            message = detail["msg"]
            if field == "provider":
                message = f"Write {' or '.join(PROVIDER_NAMES)}"
            elif field in rules.field_advice:
                message = rules.field_advice[field]
            elif detail["type"] == "extra_forbidden":
                message = "Remove this unknown field"
            elif detail["type"] == "value_error":
                message = message.removeprefix("Value error, ")
            elif detail["type"] == "string_pattern_mismatch":
                message = "Write the Modal name using up to 64 letters, digits, dots, _ or -"
                if field == "environment":
                    message += ", with a letter or digit first"
            problems.append(f"  {field}: {message}")
        label = f"{rules.label} profile" if known else "profile"
        raise ValueError(f"{path}: invalid {label}\n" + "\n".join(problems)) from error
    if isinstance(profile, ModalProfile) and isinstance(profile.image, LockedImage):
        image = profile.image.model_copy(
            update={"project": str(path.resolve().parent / profile.image.project)}
        )
        return profile.model_copy(update={"image": image})
    return profile
