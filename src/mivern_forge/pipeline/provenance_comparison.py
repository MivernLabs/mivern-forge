"""Compare code and environment provenance from two pipeline plans."""

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass

from pydantic import JsonValue

from mivern_forge.compute.locked_image import ImageIdentity
from mivern_forge.pipeline.artifacts import Record, canonical_bytes
from mivern_forge.pipeline.provenance import ProvenanceDetails


class DetailChange(Record):
    name: str
    before: JsonValue
    after: JsonValue


@dataclass(frozen=True)
class ProvenanceChanges:
    source_files: tuple[DetailChange, ...] | None = None
    packages: tuple[DetailChange, ...] | None = None
    python: DetailChange | None = None
    system: DetailChange | None = None


# A longer list, such as the values of ``each``, prints only as its length.
_LONG_LIST = 400


def short_value(value: JsonValue) -> str:
    if value is None:
        return "(absent)"
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True)
    if isinstance(value, list) and len(text) > _LONG_LIST:
        return f"(a list of {len(value)} values)"
    return re.sub(r"\b([0-9a-f]{12})[0-9a-f]{28,}\b", r"\1", text)


def provenance_lines(part: str, changes: ProvenanceChanges) -> tuple[tuple[str, ...], bool]:
    """Describe a changed identity part and say whether the lines explain its digest change."""
    if part == "code_sha256":
        details = changes.source_files
        what = "source files"
    else:
        details = changes.packages
        labels = tuple(change for change in (changes.python, changes.system) if change is not None)
        if labels:
            details = (*labels, *(details or ()))
        # Forge does not know the packages of a registry image.
        what = "packages" if details is None else "packages on this machine"
    if details:
        return (
            tuple(
                f"{change.name}  {short_value(change.before)} to {short_value(change.after)}"
                for change in details
            ),
            True,
        )
    state = "were not recorded for both runs" if details is None else "did not change"
    return (f"The {what} {state}.",), False


def changed_parts(
    before: Mapping[str, JsonValue], after: Mapping[str, JsonValue]
) -> tuple[str, ...]:
    return tuple(
        name
        for name in sorted(before.keys() | after.keys())
        if name not in before
        or name not in after
        or canonical_bytes(before[name]) != canonical_bytes(after[name])
    )


def _files(
    details: ProvenanceDetails | None, step: str, *, code: bool
) -> dict[str, JsonValue] | None:
    """Return the digest of each file, or with ``code`` of the part of it that counts."""
    if details and details.step_sources is not None:
        for source in details.step_sources:
            if source.step == step and source.files:
                return {
                    file.path: file.code_sha256 if code else file.sha256 for file in source.files
                }
    return None


def _packages(details: ProvenanceDetails | None, *, origins: bool) -> dict[str, JsonValue] | None:
    if details is None or details.distributions is None:
        return None
    versions: dict[str, set[str]] = {}
    for package in details.distributions:
        name = re.sub(r"[-_.]+", "-", package.name).lower()
        origin = f" ({package.origin})" if origins and package.origin is not None else ""
        versions.setdefault(name, set()).add(package.version + origin)
    return {name: list[JsonValue](sorted(values)) for name, values in versions.items()}


def _python(details: ProvenanceDetails | None) -> str | None:
    if details is None or details.python_version is None:
        return None
    label = details.python_version
    if details.python_implementation not in {None, "cpython"}:
        label = f"{details.python_implementation} {label}"
    return f"{label} -{'O' * details.python_optimize}" if details.python_optimize else label


def _system(details: ProvenanceDetails | None) -> str | None:
    """Return the system and machine. The release between them is not part of a result key."""
    if details is None or details.platform is None:
        return None
    system, *_, machine = details.platform.split(" ")
    return f"{system} {machine}"


def _label_change(name: str, before: str | None, after: str | None) -> DetailChange | None:
    if before is None or after is None or before == after:
        return None
    return DetailChange(name=name, before=before, after=after)


def _detail_changes(
    before: Mapping[str, JsonValue] | None, after: Mapping[str, JsonValue] | None
) -> tuple[DetailChange, ...] | None:
    if before is None or after is None:
        return None
    return tuple(
        DetailChange(name=name, before=before.get(name), after=after.get(name))
        for name in changed_parts(before, after)
    )


def compare_provenance(
    before: ProvenanceDetails | None,
    after: ProvenanceDetails | None,
    *,
    before_step: str,
    step: str,
    changed: tuple[str, ...],
    traced: bool = True,
    images: tuple[ImageIdentity | None, ImageIdentity | None] = (None, None),
) -> ProvenanceChanges:
    files = packages = python = system = None
    if "code_sha256" in changed:
        files = _detail_changes(
            _files(before, before_step, code=traced), _files(after, step, code=traced)
        )
    if "environment_sha256" in changed and any(image is not None for image in images):
        a, b = images
        if a is not None and b is not None:
            before_wheels = {wheel.name: wheel for wheel in a.wheels}
            after_wheels = {wheel.name: wheel for wheel in b.wheels}
            wheel_changes: list[DetailChange] = []
            for name in sorted(before_wheels.keys() | after_wheels.keys()):
                old, new = before_wheels.get(name), after_wheels.get(name)
                if old == new:
                    continue
                if old is not None and new is not None and old.version == new.version:
                    wheel_changes.append(
                        DetailChange(name=f"{name} wheel", before=old.sha256, after=new.sha256)
                    )
                else:
                    wheel_changes.append(
                        DetailChange(
                            name=name,
                            before=old.version if old else None,
                            after=new.version if new else None,
                        )
                    )
            packages = tuple(wheel_changes)
            python = _label_change("Python", a.python, b.python)
    elif "environment_sha256" in changed:
        packages = _detail_changes(
            _packages(before, origins=traced), _packages(after, origins=traced)
        )
        python = _label_change("Python", _python(before), _python(after))
        system = _label_change("System", _system(before), _system(after))
    return ProvenanceChanges(files, packages, python, system)
