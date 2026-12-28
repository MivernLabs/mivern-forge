"""Resolve an offline uv export to the wheel files for a Modal image."""

from __future__ import annotations

import json
import re
import subprocess
import tomllib
from dataclasses import dataclass, replace
from importlib.util import find_spec
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mivern_forge.compute.images import LockedImage, image_digest
from mivern_forge.pipeline.artifacts import digest

# These Linux amd64 manifests use Debian bookworm (glibc 2.36).
_BASES = {
    "3.11": ("3.11.15", "77923445c077d8eb971b14b2b114a1d9cd4a87edb4c75654820ca4832ee8cb15"),
    "3.12": ("3.12.13", "6e13e65c55e33adf203d77ee371cf8bf5d81bd4902ef07565721f46bf44917af"),
    "3.13": ("3.13.14", "de572b33eae61a53675a87bbd02b5e365df7b6b2b06c9276124e965cec08c452"),
    "3.14": ("3.14.6", "ff83a535339812dd72e69c93b3c48ddf7c85a324d6330af5797c82a255dbeef4"),
}
UV_VERSION = "0.11.25"
# Modal's builder refuses a tag beside the digest in COPY --from. This is the image of UV_VERSION.
UV_IMAGE = (
    "ghcr.io/astral-sh/uv@sha256:bb38f0ebd7d5d42c60d46a72cc8dbf2ed66c7263212f3b94a8ddfe2b60f7f8ca"
)
_REGISTRY_ADVICE = "Use a digest-pinned registry image or lock a public Linux wheel"


class WheelIdentity(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    name: str
    version: str
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class ImageIdentity(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    base: str
    python: str
    uv: str
    wheels: tuple[WheelIdentity, ...]

    @property
    def key(self) -> str:
        return f"locked:{digest(self.model_dump(mode='json'))}"


@dataclass(frozen=True)
class LockedBuild:
    base: str
    identity: ImageIdentity
    pylock: str
    stale: bool

    @property
    def notes(self) -> tuple[str, ...]:
        note = (
            f"Uses {len(self.identity.wheels)} locked packages on Python "
            f"{self.identity.python.rpartition('.')[0]}. Modal builds the image before the step "
            "if it has no cached image."
        )
        if self.stale:
            return (
                note,
                "uv could not confirm that uv.lock is current offline. Run uv lock in the "
                "project and plan again if its dependencies changed.",
            )
        return (note,)


def _uv(project: Path, *arguments: str) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(
            ("uv", *arguments, "--offline", "--no-python-downloads"),
            cwd=project,
            capture_output=True,
            timeout=60,
            check=False,
        )
    except FileNotFoundError:
        raise ValueError("Install uv and put it on PATH to plan a locked Modal image") from None
    except (OSError, subprocess.TimeoutExpired):
        raise ValueError("uv could not finish. Run uv lock in the project and plan again") from None


def _read_toml(path: Path) -> dict[str, object]:
    try:
        with path.open("rb") as stream:
            return tomllib.load(stream)
    except (OSError, UnicodeError, ValueError):
        raise ValueError(f"Check {path.name} and run uv lock in the project") from None


def resolve_locked_image(
    image: LockedImage, base_dir: Path, *, repository: Path | None
) -> LockedBuild:
    """Use uv for project selection and packaging for target marker and tag selection."""
    if find_spec("modal") is None:
        raise ValueError("Install mivern-forge[modal] to plan a locked Modal image")
    try:
        from packaging.markers import Environment
        from packaging.pylock import (
            PackageDirectory,
            PackageVcs,
            PackageWheel,
            Pylock,
            PylockSelectError,
            PylockValidationError,
        )
        from packaging.specifiers import SpecifierSet
        from packaging.tags import compatible_tags, cpython_tags
        from packaging.utils import canonicalize_name, parse_wheel_filename
    except ImportError:
        raise ValueError("Install mivern-forge[modal] to plan a locked Modal image") from None

    project = (base_dir / image.project).resolve()
    if not project.is_dir():
        raise ValueError(
            "The image project directory does not exist. Set image.project to its folder"
        )
    project_file = project / "pyproject.toml"
    if not project_file.is_file():
        raise ValueError(
            "The image project has no pyproject.toml. Set image.project to a uv project"
        )
    metadata = _read_toml(project_file)
    lock = next(
        (
            folder / "uv.lock"
            for folder in (project, *project.parents)
            if (folder / "uv.lock").is_file()
        ),
        None,
    )
    if lock is None:
        raise ValueError("Run uv lock in the project or its uv workspace before planning")
    python, sha256 = _BASES[image.python]
    base = f"python:{python}-slim-bookworm@sha256:{sha256}"
    version = (3, int(image.python.split(".")[1]))
    # Prefer the newest usable manylinux tag, then legacy aliases and generic tags.
    platforms = [f"manylinux_2_{minor}_x86_64" for minor in range(36, 4, -1)]
    for minor, legacy in ((17, "2014"), (12, "2010"), (5, "1")):
        platforms.insert(
            platforms.index(f"manylinux_2_{minor}_x86_64") + 1, f"manylinux{legacy}_x86_64"
        )
    platforms.append("linux_x86_64")
    tags = [
        *cpython_tags(version, [f"cp3{version[1]}"], platforms),
        *compatible_tags(version, f"cp3{version[1]}", platforms),
    ]
    environment: Environment = {
        "implementation_name": "cpython",
        "implementation_version": python,
        "os_name": "posix",
        "platform_machine": "x86_64",
        "platform_release": "",
        "platform_system": "Linux",
        "platform_version": "",
        "platform_python_implementation": "CPython",
        "python_full_version": python,
        "python_version": image.python,
        "sys_platform": "linux",
    }
    settings = metadata.get("project")
    requires = settings.get("requires-python") if isinstance(settings, dict) else None
    if isinstance(requires, str) and not SpecifierSet(requires).contains(python):
        raise ValueError(
            f"Choose an image.python allowed by the project requires-python for {python}"
        )
    extras = tuple(canonicalize_name(name) for name in image.extras)
    groups = tuple(canonicalize_name(name) for name in image.groups)
    exported = _uv(
        project,
        "export",
        "--frozen",
        "--format",
        "pylock.toml",
        "--no-default-groups",
        *(value for name in extras for value in ("--extra", name)),
        *(value for name in groups for value in ("--group", name)),
    )
    if exported.returncode:
        for kind, names in (("Extra", extras), ("Group", groups)):
            for selection in names:
                if f"{kind} `{selection}` is not defined".encode() in exported.stderr:
                    raise ValueError(
                        f"{kind} {selection!r} is not defined. Use a name from pyproject.toml"
                    )
        if lock.parent != project and b"Unable to find lockfile" in exported.stderr:
            raise ValueError(
                "The parent uv.lock does not cover this image project. Run uv lock in the project"
            )
        raise ValueError(
            "uv could not export uv.lock. Use a uv version with pylock.toml export, check the "
            "named extras and groups for misspellings or conflicts, and run uv lock again"
        )
    try:
        raw = tomllib.loads(exported.stdout.decode())
        packages = Pylock.from_dict(raw)
        # uv has already included Forge's dependencies. Its own source and wheel do not matter.
        packages = replace(
            packages, packages=tuple(p for p in packages.packages if p.name != "mivern-forge")
        )
    except (UnicodeError, tomllib.TOMLDecodeError, PylockValidationError):
        raise ValueError(
            "uv did not export a valid pylock.toml. Update uv and run uv lock"
        ) from None
    wheels: dict[str, tuple[WheelIdentity, str]] = {}
    try:
        # uv has already selected the requested extras and groups and removed their markers.
        for package, source in packages.select(
            environment=environment, tags=tags, dependency_groups=()
        ):
            name: str = package.name
            if isinstance(source, PackageDirectory) and source.editable:
                folder = (lock.parent / source.path).resolve() if source.path else None
                if (
                    repository is not None
                    and folder is not None
                    and folder.is_dir()
                    and folder.is_relative_to(repository)
                ):
                    from mivern_forge.pipeline.identity_environment import _git_root

                    if _git_root(folder) == repository:
                        continue
                raise ValueError(
                    f"{name} is editable outside the pipeline's Git repository. Move it into that "
                    "repository or set package = false under [tool.uv] and run uv lock"
                )
            if isinstance(source, PackageVcs):
                raise ValueError(f"{name} is a Git dependency. {_REGISTRY_ADVICE}")
            if not isinstance(source, PackageWheel) or source.path is not None:
                raise ValueError(f"{name} has no supported Linux wheel source. {_REGISTRY_ADVICE}")
            url = source.url or ""
            try:
                location = urlsplit(url)
            except ValueError:
                raise ValueError(f"{name} has an invalid wheel URL. {_REGISTRY_ADVICE}") from None
            if location.username is not None or location.password is not None:
                raise ValueError(
                    f"Remove the login from the wheel URL for {name} and run uv lock again"
                )
            wheel_hash = source.hashes.get("sha256")
            if (
                location.scheme != "https"
                or location.hostname is None
                or not isinstance(wheel_hash, str)
                or re.fullmatch(r"[a-f0-9]{64}", wheel_hash) is None
            ):
                raise ValueError(
                    f"{name} needs a public HTTPS wheel with a SHA-256 hash. {_REGISTRY_ADVICE}"
                )
            # The lock version can be omitted when the wheel filename supplies it.
            wheel_version = str(
                package.version or parse_wheel_filename(unquote(source.filename))[1]
            )
            wheels[name] = WheelIdentity(name=name, version=wheel_version, sha256=wheel_hash), url
    except PylockSelectError as error:
        raise ValueError(
            f"{error}. Check image.python, extras and groups, or use a registry image"
        ) from None
    for name, minimum in (("pydantic", ">=2.13.4"), ("pyyaml", ">=6.0.3")):
        if name not in wheels or not SpecifierSet(minimum).contains(wheels[name][0].version):
            raise ValueError(
                f"Add {name}{minimum} to the project's selected dependencies and run uv lock"
            )
    chosen = tuple(wheels[name] for name in sorted(wheels))
    identity = ImageIdentity(
        base=image_digest(base), python=python, uv=UV_VERSION, wheels=tuple(w for w, _ in chosen)
    )
    lines = ['lock-version = "1.0"', 'created-by = "mivern-forge"']
    for wheel, url in chosen:
        lines.extend(
            (
                "",
                "[[packages]]",
                f'name = "{wheel.name}"',
                f'version = "{wheel.version}"',
                f"wheels = [{{ url = {json.dumps(url, ensure_ascii=False)}, "
                f'hashes = {{ sha256 = "{wheel.sha256}" }} }}]',
            )
        )
    stale = _uv(project, "lock", "--check").returncode != 0
    return LockedBuild(base, identity, "\n".join(lines) + "\n", stale)


def read_image_identity(workspace: Path, environment: str) -> ImageIdentity | None:
    if re.fullmatch(r"[a-f0-9]{64}", environment):
        try:
            return ImageIdentity.model_validate_json(
                (workspace / "images" / f"{environment}.json").read_bytes()
            )
        except (OSError, ValidationError):
            pass
    return None
