"""The keys with which the Forge machine and a worker reach Cloudflare R2."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field

from pydantic import ConfigDict, Field

from mivern_forge.compute.records import ComputeRecord

ACCESS_KEY_ID_ENV = "FORGE_R2_ACCESS_KEY_ID"
SECRET_ACCESS_KEY_ENV = "FORGE_R2_SECRET_ACCESS_KEY"


@dataclass(frozen=True)
class ParentKey:
    """The R2 key of the user. It stays on the Forge machine and out of every message and record."""

    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)

    @classmethod
    def from_environment(cls, environment: Mapping[str, str] = os.environ) -> ParentKey:
        """Read the key, or raise RuntimeError that names the variables without a value."""
        names = (ACCESS_KEY_ID_ENV, SECRET_ACCESS_KEY_ENV)
        values = [environment.get(name, "").strip() for name in names]
        missing = [name for name, value in zip(names, values, strict=True) if not value]
        if missing:
            raise RuntimeError(
                f"Files in R2 need a key, and {' and '.join(missing)} "
                f"{'is' if len(missing) == 1 else 'are'} not set. Create an R2 API token with "
                "Object Read & Write for the bucket, and set both variables to its access key ID "
                "and secret access key"
            )
        return cls(*values)


class SignedKey(ComputeRecord):
    """A temporary key for some actions on some folders of a bucket. It goes to a worker."""

    model_config = ConfigDict(hide_input_in_errors=True)

    access_key_id: str = Field(repr=False)
    secret_access_key: str = Field(repr=False)
    session_token: str = Field(repr=False)
