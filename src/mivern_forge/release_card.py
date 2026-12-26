"""Build release cards and compare declared licences with pinned Hub cards."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import Field
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from mivern_forge.adapters.hub import _hub_request
from mivern_forge.evaluation import Score
from mivern_forge.pipeline.artifacts import SHA256, Licence, Record, digest, relative_path
from mivern_forge.secret_rules import shown_paths

ReleaseType = Literal["model", "dataset"]
CARD_GENERATOR_VERSION = 1
LICENCE_RULES_VERSION = "1"
# The delimiters follow huggingface_hub.repocard.REGEX_YAML_BLOCK.
_NEWLINE = r"\r\n|\r|\n"
_OPEN = re.compile(rf"^\s*---(?:{_NEWLINE})")
_CLOSE = re.compile(r"(?:^|(?<=\n)|(?<=\r))---[ \t]*(?:\r\n|\n|$)")
_RELEASE_LINE = re.compile(r"^- Forge release `[0-9a-fA-F]{64}`[ \t]*\r?$", re.MULTILINE)
_Sha256 = Annotated[str, Field(pattern=SHA256)]


class _TextLoader(yaml.BaseLoader):
    """Read every scalar as text, except the null of YAML 1.2, as the Hub does."""


_NULL = "tag:yaml.org,2002:null"
_TextLoader.add_implicit_resolver(_NULL, re.compile(r"(?:~|null|Null|NULL|)$"), ["~", "n", "N", ""])
_TextLoader.add_constructor(_NULL, lambda loader, node: None)


class Finding(Record):
    """The stable identity and evidence for one release check."""

    id: _Sha256
    rule: str
    rules_version: str
    paths: dict[str, _Sha256]
    position: str | None
    message: str


def make_finding(
    rule: str,
    *,
    rules_version: str,
    message: str,
    paths: Mapping[str, str],
    position: str | None = None,
    evidence: object = None,
    identity_paths: Mapping[str, str] | None = None,
) -> Finding:
    files = {relative_path(path): checksum for path, checksum in paths.items()}
    identity = {
        "rule": rule,
        "rules_version": rules_version,
        "paths": files if identity_paths is None else dict(identity_paths),
        "position": position,
        "evidence": evidence,
    }
    return Finding(
        id=digest(identity),
        rule=rule,
        rules_version=rules_version,
        paths=files,
        position=position,
        message=shown_paths((message,))[message],
    )


class CardLicence(Record):
    license: str | tuple[str, ...] | None
    license_name: str | None
    license_link: str | None

    @property
    def identifiers(self) -> tuple[str, ...]:
        return (self.license,) if isinstance(self.license, str) else self.license or ()

    @property
    def label(self) -> str:
        return ", ".join(self.identifiers) or "not stated"


class HubSource(Record):
    type: ReleaseType
    repo_id: str
    revision: str = Field(pattern=r"^[0-9a-f]{40}$")
    licence: Licence | tuple[Licence, ...] | None
    license_name: str | None
    license_link: str | None

    @property
    def label(self) -> str:
        return f"{self.type} {self.repo_id} at {self.revision}"

    @property
    def declaration(self) -> CardLicence:
        licence = self.licence
        if isinstance(licence, tuple):
            identifiers: str | tuple[str, ...] | None = tuple(item.expression for item in licence)
        else:
            identifiers = None if licence is None else licence.expression
        return CardLicence(
            license=identifiers, license_name=self.license_name, license_link=self.license_link
        )


class LocalSource(Record):
    type: Literal["artifact"] = "artifact"
    artifact_id: _Sha256
    run_id: str | None = None
    step: str | None = None
    output: str | None = None


ReleaseSource = Annotated[HubSource | LocalSource, Field(discriminator="type")]


def _licence(metadata: Mapping[str, object]) -> CardLicence:
    identifiers = metadata.get("license")
    if isinstance(identifiers, list):
        if any(not isinstance(item, str) or not item.strip() for item in identifiers):
            raise ValueError("Card license must contain only nonempty identifiers")
        licence: str | tuple[str, ...] | None = tuple(item.strip() for item in identifiers)
    elif isinstance(identifiers, str):
        licence = identifiers.strip() or None
    elif identifiers is None:
        licence = None
    else:
        raise ValueError("Card license must be an identifier or a list of identifiers")

    names: dict[str, str | None] = {}
    for key in ("license_name", "license_link"):
        value = metadata.get(key)
        if value is not None and not isinstance(value, str):
            raise ValueError(f"Card {key} must be a string")
        names[key] = None if value is None else value.strip() or None
    return CardLicence(license=licence, **names)


def read_hub_source(repo_type: ReleaseType, repo_id: str, revision: str) -> HubSource:
    label = f"{repo_type} {repo_id} at {revision}"
    try:
        from huggingface_hub import HfApi
        from huggingface_hub.constants import DEFAULT_REQUEST_TIMEOUT
        from huggingface_hub.hf_api import DatasetInfo, ModelInfo
    except ImportError as error:
        raise ValueError(f"Reading the card for {label} requires mivern-forge[hub]") from error
    api = HfApi()
    info: ModelInfo | DatasetInfo
    try:
        with _hub_request(remote=False):
            if repo_type == "model":
                info = api.model_info(
                    repo_id,
                    revision=revision,
                    expand=["cardData", "sha"],
                    timeout=DEFAULT_REQUEST_TIMEOUT,
                )
            else:
                info = api.dataset_info(
                    repo_id,
                    revision=revision,
                    expand=["cardData", "sha"],
                    timeout=DEFAULT_REQUEST_TIMEOUT,
                )
        if info.sha != revision:
            raise ValueError("The Hub returned another revision")
    except ValueError as error:
        raise ValueError(f"Cannot read the card for {label}. {error}") from error
    try:
        declaration = _licence({} if info.card_data is None else vars(info.card_data))
    except ValueError:
        declaration = CardLicence(license=None, license_name=None, license_link=None)
    records = tuple(
        Licence(expression=identifier, scope=repo_type, evidence=(label,))
        for identifier in declaration.identifiers
    )
    licence: Licence | tuple[Licence, ...] | None = None
    if isinstance(declaration.license, str):
        licence = records[0]
    elif records:
        licence = records
    return HubSource(
        type=repo_type,
        repo_id=repo_id,
        revision=revision,
        licence=licence,
        license_name=declaration.license_name,
        license_link=declaration.license_link,
    )


@dataclass(frozen=True)
class UserCard:
    sha256: str
    opening: str
    front: str
    closing: str
    text: str
    licence: CardLicence


def _front_nodes(front: str) -> dict[str, tuple[Node, Node]]:
    if not front.strip():
        return {}
    try:
        node = yaml.compose(front, Loader=yaml.BaseLoader)
    except yaml.YAMLError:
        raise ValueError("Release card front matter must be a YAML block mapping") from None
    if node is None and all(
        line.lstrip().startswith("#") or not line.strip() for line in front.splitlines()
    ):
        return {}
    if not isinstance(node, MappingNode) or node.flow_style:
        raise ValueError("Release card front matter must be a YAML block mapping")
    result: dict[str, tuple[Node, Node]] = {}
    for key, value in node.value:
        if not isinstance(key, ScalarNode):
            raise ValueError("Release card front matter keys must be scalar values")
        if key.value in result:
            safe = shown_paths((key.value,))[key.value]
            raise ValueError(f"Duplicate release card key {safe!r}")
        result[key.value] = (key, value)
    return result


def _front_values(front: str) -> dict[str, object]:
    _front_nodes(front)
    try:
        values: object = yaml.load(front, Loader=_TextLoader)
    except yaml.YAMLError:
        raise ValueError(
            "Release card front matter is not valid YAML. Put quotes around a value with braces"
        ) from None
    return values if isinstance(values, dict) else {}


def _value_end(node: Node) -> int:
    if isinstance(node, SequenceNode) and not node.flow_style and node.value:
        return _value_end(node.value[-1])
    if isinstance(node, MappingNode) and not node.flow_style and node.value:
        return _value_end(node.value[-1][1])
    return node.end_mark.index


def read_user_card(path: Path) -> UserCard:
    try:
        raw = path.read_bytes()
    except FileNotFoundError as error:
        safe = shown_paths((str(path),))[str(path)]
        raise ValueError(
            f"Card file {safe!r} is missing. Pass the original Markdown file with --card"
        ) from error
    try:
        text = raw.decode("utf-8")
    except UnicodeError:
        raise ValueError("Release card must be UTF-8 Markdown") from None
    if _RELEASE_LINE.search(text):
        raise ValueError("This is a finished release card. Pass the original Markdown file")
    opening, front, closing = "", "", ""
    if start := _OPEN.match(text):
        end = _CLOSE.search(text, start.end())
        if end is None:
            raise ValueError("Release card front matter needs a closing --- line")
        opening, front, closing, text = (
            start[0],
            text[start.end() : end.start()],
            end[0],
            text[end.end() :],
        )
    metadata = _front_values(front)
    licence = _licence(metadata)
    return UserCard(hashlib.sha256(raw).hexdigest(), opening, front, closing, text, licence)


def _edit_front(front: str, changes: dict[str, str | list[str]], newline: str) -> str:
    nodes = _front_nodes(front)
    updated = front
    edits = []
    for name, value in changes.items():
        line = f"{name}: {json.dumps(value, ensure_ascii=False)}"
        if name in nodes:
            key, old = nodes[name]
            # An alias has the position of its anchor, which is earlier in the file.
            if (end := _value_end(old)) < key.end_mark.index:
                raise ValueError(f"Forge cannot edit {name} with a YAML alias. Write the value out")
            # The end of a block scalar is on the next line.
            size = len(front[:end].rstrip("\r\n"))
            edits.append((key.start_mark.index, size, line))
        else:
            updated += line + newline
    for start, end, text in sorted(edits, reverse=True):
        updated = updated[:start] + text + updated[end:]
    before, after = _front_nodes(front), _front_nodes(updated)
    prior_values, new_values = _front_values(front), _front_values(updated)
    unedited = set(before) - changes.keys()
    if set(after) - changes.keys() != unedited or any(
        # YAML reads a key such as ~ as null, so its name is not in the values.
        prior_values.get(name) != new_values.get(name)
        or front[before[name][0].start_mark.index : _value_end(before[name][1])]
        != updated[after[name][0].start_mark.index : _value_end(after[name][1])]
        for name in unedited
    ):
        raise ValueError("Updating the card changed other front matter keys. Use a block mapping")
    if any(new_values.get(name) != value for name, value in changes.items()):
        raise ValueError("Could not update the card front matter. Use a block mapping")
    return updated


def card_metadata(
    card: UserCard, sources: tuple[ReleaseSource, ...], *, release_type: ReleaseType
) -> tuple[str, tuple[HubSource, ...]]:
    original = card.opening + card.front + card.closing
    if release_type == "dataset":
        return original, ()
    metadata = _front_values(card.front)
    hub = [source for source in sources if isinstance(source, HubSource)]
    models = {source.repo_id for source in hub if source.type == "model"}
    declared = metadata.get("base_model")
    changes: dict[str, str | list[str]] = {}
    if models:
        if isinstance(declared, list) and len(declared) == 1:
            declared = declared[0]
        if declared is None:
            if len(models) != 1:
                raise ValueError(
                    f"The run used several Hub models. Set base_model to one of {', '.join(sorted(models))}"
                )
            declared = next(iter(models))
            changes["base_model"] = declared
        if not isinstance(declared, str) or declared not in models:
            raise ValueError(
                f"Card base_model contradicts the run. Remove it, or set it to one of {', '.join(sorted(models))}"
            )

    bases = tuple(source for source in hub if source.type == "model" and source.repo_id == declared)
    datasets = sorted({source.repo_id for source in hub if source.type == "dataset"})
    if datasets:
        existing = metadata.get("datasets")
        if isinstance(existing, str):
            existing = [existing.strip()]
        if existing is not None and (
            not isinstance(existing, list) or any(not isinstance(item, str) for item in existing)
        ):
            raise ValueError("Card datasets must be a list of repository names")
        if any(name not in (existing or []) for name in datasets):
            changes["datasets"] = list(dict.fromkeys([*(existing or []), *datasets]))
    if not changes:
        return original, bases
    newline = (
        "\r\n" if card.opening.endswith("\r\n") else "\r" if card.opening.endswith("\r") else "\n"
    )
    front = _edit_front(card.front, changes, newline)
    return (card.opening or "---\n") + front + (card.closing or "---\n"), bases


def _cell(value: object) -> str:
    if value is None:
        return ""
    return (
        str(value)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace("\\", "\\\\")
        .replace("|", "\\|")
        .replace("\n", " ")
        .replace("\r", " ")
    )


def render_card(
    card: UserCard,
    front: str,
    *,
    release_type: ReleaseType,
    release_id: str | None,
    forge_version: str,
    sources: tuple[ReleaseSource, ...],
    bases: tuple[HubSource, ...],
    benchmark: str | None,
    scores: tuple[Score, ...],
    earlier_version: bool = False,
) -> bytes:
    parts = [card.text.rstrip("\r\n"), "## How this was made"]
    provenance = []
    if release_id is not None:
        provenance.append(f"- Forge release `{release_id}`")
    provenance.append(f"- Forge version `{forge_version}`")
    for source in sources:
        if not isinstance(source, HubSource):
            continue
        if release_type == "dataset":
            label = "Source model" if source.type == "model" else "Source dataset"
        elif source in bases:
            label = "Base model"
        elif source.type == "dataset":
            label = "Dataset"
        else:
            continue
        provenance.append(f"- {label} `{source.repo_id}` at `{source.revision}`")
    if benchmark is not None:
        provenance.append(f"- Benchmark digest `{benchmark}`")
    if earlier_version:
        # The card is public, so it does not say which run, which code or why.
        provenance.append(
            f"- The {release_type} was made by an earlier version of the pipeline code or its "
            "packages than the rest of this run."
        )
    parts.append("\n".join(provenance))
    if scores:
        table = [
            "| Metric | Version | Scope | Value | Evaluated | Expected | Reason |",
            "| --- | --- | --- | --- | --- | --- | --- |",
        ]
        for score in scores:
            cells = (
                score.metric.name,
                score.metric.version,
                score.scope,
                score.value,
                score.evaluated,
                score.expected,
                score.reason,
            )
            table.append("| " + " | ".join(map(_cell, cells)) + " |")
        parts.extend(("## Evaluation scores", "\n".join(table)))
    if front and not front.endswith(("\r", "\n")):
        front += "\n"
    return (front + "\n\n".join(part for part in parts if part) + "\n").encode("utf-8")


def licence_findings(
    declared: CardLicence, sources: tuple[ReleaseSource, ...], bases: tuple[HubSource, ...]
) -> tuple[Finding, ...]:
    findings = []
    identifiers = {item.lower() for item in declared.identifiers}
    if not identifiers or (
        "other" in identifiers and (declared.license_name is None or declared.license_link is None)
    ):
        findings.append(
            make_finding(
                "licence-missing",
                rules_version=LICENCE_RULES_VERSION,
                message="The card needs a licence. A licence of other needs a name and a link.",
                paths={},
                evidence=declared.model_dump(mode="json"),
            )
        )
    if "unknown" in identifiers:
        findings.append(
            make_finding(
                "licence-unknown",
                rules_version=LICENCE_RULES_VERSION,
                message="The card declares an unknown licence.",
                paths={},
                evidence=declared.model_dump(mode="json"),
            )
        )
    for source in sources:
        if isinstance(source, LocalSource):
            label = (
                f"Step {source.step!r} (output {source.output!r})"
                if source.step is not None and source.output is not None
                else f"Artifact {source.artifact_id}"
            )
            source_identifiers: set[str] = set()
            identity = {"artifact_id": source.artifact_id}
        else:
            label = source.label
            source_identifiers = {item.lower() for item in source.declaration.identifiers}
            identity = source.model_dump(mode="json")
        evidence = {"declared": declared.model_dump(mode="json"), "source": identity}
        rules = []
        if not source_identifiers or "unknown" in source_identifiers:
            rules.append(("licence-unknown", f"{label} has no known Hub licence"))
        restricted = sorted(
            identifier
            for identifier in (
                source.declaration.identifiers if isinstance(source, HubSource) else ()
            )
            if identifier.lower() == "other" or re.search(r"-(?:nc|nd)(?:-|$)", identifier.lower())
        )
        if restricted:
            rules.append(
                (
                    "licence-restricted",
                    f"{label} declares restricted licences {', '.join(restricted)}",
                )
            )
        if (
            source in bases
            and identifiers - {"unknown"}
            and source_identifiers - {"unknown"}
            and (
                identifiers != source_identifiers
                or (
                    "other" in identifiers
                    and (declared.license_name, declared.license_link)
                    != (source.license_name, source.license_link)
                )
            )
        ):
            rules.append(
                ("licence-differs", f"The card licence differs from the licence of {label}")
            )
        findings.extend(
            make_finding(
                rule,
                rules_version=LICENCE_RULES_VERSION,
                message=message,
                paths={},
                evidence=evidence,
            )
            for rule, message in rules
        )
    return tuple(findings)
