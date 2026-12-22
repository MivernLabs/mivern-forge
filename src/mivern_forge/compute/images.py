"""Registry image references shared by the compute and serial Modal profiles."""

from typing import Annotated

from pydantic import StringConstraints

PinnedImage = Annotated[
    str, StringConstraints(pattern=r"^\S+@sha256:[0-9a-f]{64}$", max_length=512)
]
