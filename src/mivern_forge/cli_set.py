"""Command-line literal input overrides (--set) for YAML pipelines."""

from __future__ import annotations

import json
import shlex
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from mivern_forge.suggestions import UnknownInput, UnknownStep
from mivern_forge.text import clean_text

if TYPE_CHECKING:
    from pydantic import JsonValue

    from mivern_forge.pipeline.authoring import Pipeline

_FORBIDDEN_TOP = frozenset({"adapters", "datasets"})
_FORBIDDEN_FIELDS = ("each", "cache", "compute")


@dataclass(frozen=True)
class SetOption:
    target: str
    raw_value: str


@dataclass(frozen=True)
class InputOverride:
    option: SetOption
    step: str
    name: str
    old_value: JsonValue
    new_value: JsonValue
    from_json: bool

    @property
    def safe_argument(self) -> str:
        raw = self.option.raw_value
        if clean_text(raw) != raw:
            raw = _json_one_line(self.new_value)
        return f"{self.option.target}={raw}"


def _json_one_line(value: JsonValue) -> str:
    text = json.dumps(value, ensure_ascii=False)
    return text if clean_text(text) == text else json.dumps(value, ensure_ascii=True)


def parse_set_args(values: Sequence[str]) -> tuple[SetOption, ...]:
    """Parse --set STEP.inputs.NAME=VALUE options without importing YAML or Pydantic."""
    parsed: list[SetOption] = []
    seen: set[str] = set()
    for entry in values:
        target, equals, raw_value = entry.partition("=")
        if not equals or not target or target.startswith(".inputs.") or target.endswith(".inputs."):
            raise ValueError("Use --set STEP.inputs.NAME=VALUE")
        if ".inputs." not in target:
            first, *rest = target.split(".")
            forbidden = (
                first
                if first in _FORBIDDEN_TOP
                else next((f for f in _FORBIDDEN_FIELDS if f in rest), None)
            )
            if forbidden:
                raise ValueError(
                    f"--set cannot change {forbidden}. Use --set STEP.inputs.NAME=VALUE"
                )
            raise ValueError("Use --set STEP.inputs.NAME=VALUE")
        if target in seen:
            raise ValueError(f"Set {target} only once with --set")
        seen.add(target)
        parsed.append(SetOption(target, raw_value))
    return tuple(parsed)


def parse_saved_set(saved: str | None) -> tuple[SetOption, ...]:
    """Parse the shell text saved under source_json['set'] back into SetOptions."""
    if not saved:
        return ()
    try:
        words = iter(shlex.split(saved))
        values = [
            next(words)
            if word == "--set"
            else word.removeprefix("--set=")
            if word.startswith("--set=")
            else _invalid_saved()
            for word in words
        ]
        return parse_set_args(values)
    except (StopIteration, ValueError) as error:
        raise ValueError("Saved --set options in workspace are invalid") from error


def _invalid_saved() -> str:
    raise ValueError("Saved --set options in workspace are invalid")


def parse_set_value(raw_value: str, label: str) -> tuple[JsonValue, bool]:
    """Read a --set value as JSON, falling back to plain text when it is not JSON."""
    from mivern_forge.pipeline.json_values import not_finite_message

    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, item in pairs:
            if key in result:
                raise ValueError(f"{label} has duplicate JSON key {key!r}")
            result[key] = item
        return result

    try:
        value: JsonValue = json.loads(raw_value, object_pairs_hook=unique_object)
    except json.JSONDecodeError:
        return raw_value, False
    if message := not_finite_message(value, label):
        raise ValueError(message)
    return value, True


def _has_step_ref(value: object) -> bool:
    if isinstance(value, list):
        return any(_has_step_ref(item) for item in value)
    return isinstance(value, str) and value.startswith("step://")


def _non_literal_message(value: object, *, subject: str, replacing: bool = False) -> str | None:
    reason: str | None = None
    suffix = "--set replaces only literal inputs"
    if isinstance(value, str) and value.startswith("step:"):
        reason, suffix = "a step reference", "--set cannot change the graph"
    elif isinstance(value, list) and _has_step_ref(value):
        reason, suffix = "a list of step references", "--set cannot change the graph"
    elif isinstance(value, Mapping):
        keys = set(value)
        if keys == {"artifact"}:
            reason = "an artifact reference"
        elif keys == {"metadata_of"}:
            reason = "a dataset metadata reference"
            suffix = suffix if replacing else "--set cannot change datasets"
        elif "from" in value and bool({"fields", "prepare", "requirement"} & keys):
            reason = "a dataset binding"
            suffix = suffix if replacing else "--set cannot change datasets"
    if reason is None:
        return None
    if replacing:
        return f"--set {subject} cannot set {reason}. {suffix}"
    return f"{subject} is {reason}, not a literal value. {suffix}"


def _split_target(target: str, steps: Mapping[object, object]) -> tuple[str, str]:
    marker, splits, start = ".inputs.", [], 0
    while (index := target.find(marker, start)) != -1:
        step, name = target[:index], target[index + len(marker) :]
        if step and name:
            splits.append((step, name))
        start = index + 1
    return next(((s, n) for s, n in reversed(splits) if s in steps), splits[-1])


def _missing_input(step: str, name: str, step_entry: Mapping[object, object]) -> ValueError:
    step_each = step_entry.get("each")
    if isinstance(step_each, Mapping) and (
        name in step_each or name.partition(".")[0] in step_each
    ):
        return ValueError(f"--set cannot change each. Input {name} of step {step} is under each")
    step_inputs = step_entry.get("inputs")
    if isinstance(step_inputs, Mapping) and "." in name:
        first = name.partition(".")[0]
        if first in step_inputs:
            if message := _non_literal_message(
                step_inputs[first], subject=f"Input {first} of step {step}"
            ):
                return ValueError(message)
            return ValueError(
                f"Step {step} has input {first}, not {name}. --set replaces one whole input at a "
                f"time, such as {step}.inputs.{first}=VALUE"
            )
    choices = (
        [
            key
            for key, value in step_inputs.items()
            if isinstance(key, str) and _non_literal_message(value, subject="") is None
        ]
        if isinstance(step_inputs, Mapping)
        else []
    )
    return UnknownInput(
        f"The pipeline file does not give input {name} for step {step}. "
        f"Add {name} to the inputs of step {step} first",
        name,
        choices,
    )


def apply_set_overrides(raw: object, options: Sequence[SetOption]) -> tuple[InputOverride, ...]:
    """Apply --set overrides to a parsed YAML pipeline document before schema validation."""
    if not options or not isinstance(raw, Mapping) or not isinstance(raw.get("steps"), dict):
        return ()
    steps = raw["steps"]
    applied: list[InputOverride] = []
    for option in options:
        step, name = _split_target(option.target, steps)
        if step not in steps:
            choices = [key for key in steps if isinstance(key, str)]
            raise UnknownStep(f"The pipeline has no step {step}", step, choices)
        step_entry = steps[step]
        if not isinstance(step_entry, Mapping):
            return ()
        step_inputs = step_entry.get("inputs")
        if step_inputs is not None and not isinstance(step_inputs, Mapping):
            return ()
        if not isinstance(step_inputs, Mapping) or name not in step_inputs:
            raise _missing_input(step, name, step_entry)
        old_value: Any = step_inputs[name]
        if message := _non_literal_message(old_value, subject=f"Input {name} of step {step}"):
            raise ValueError(message)
        new_value, from_json = parse_set_value(option.raw_value, option.target)
        if message := _non_literal_message(new_value, subject=option.target, replacing=True):
            raise ValueError(message)
        # Copy the step and its inputs so YAML anchors do not share the override.
        copied_inputs = dict(step_inputs)
        copied_inputs[name] = new_value
        copied_step = dict(step_entry)
        copied_step["inputs"] = copied_inputs
        steps[step] = copied_step
        applied.append(InputOverride(option, step, name, old_value, new_value, from_json))
    return tuple(applied)


def load_yaml_pipeline(
    path: Path, options: Sequence[SetOption]
) -> tuple[Pipeline, tuple[InputOverride, ...]]:
    """Read a YAML pipeline, apply --set overrides before validation and load the Pipeline."""
    from mivern_forge.config import _read_pipeline_yaml, load_pipeline_document

    resolved = path.resolve()
    raw = _read_pipeline_yaml(resolved)
    overrides = apply_set_overrides(raw, options)
    source = {"pipeline": str(resolved)}
    if overrides:
        source["set"] = format_set_text(overrides)
    pipeline = load_pipeline_document(
        raw,
        base_dir=resolved.parent,
        _source=source,
        _overridden={(item.step, item.name) for item in overrides},
    )
    return pipeline, overrides


def show_plan_overrides(overrides: Sequence[InputOverride]) -> None:
    """Print each literal input changed by --set on stderr for forge plan."""
    for item in overrides:
        before = clean_text(_json_one_line(item.old_value))
        after = clean_text(_json_one_line(item.new_value))
        print(f"forge: Set {clean_text(item.option.target)}  {before} to {after}", file=sys.stderr)


def plan_overrides_json(overrides: Sequence[InputOverride]) -> dict[str, dict[str, JsonValue]]:
    return {
        item.option.target: {"old": item.old_value, "new": item.new_value} for item in overrides
    }


def set_option_words(overrides: Sequence[InputOverride]) -> list[str]:
    """Return CLI tokens reproducing the applied --set overrides."""
    words: list[str] = []
    for item in overrides:
        arg = item.safe_argument
        words.extend([f"--set={arg}"] if arg.startswith("-") else ["--set", arg])
    return words


def format_set_text(overrides: Sequence[InputOverride]) -> str:
    return shlex.join(set_option_words(overrides))


def string_override_hint(
    step: str, input_name: str | None, annotation: object, overrides: Sequence[InputOverride]
) -> str | None:
    """Explain how to quote a JSON scalar as text when the quoted text fits the parameter."""
    if input_name is None or annotation is None or not overrides:
        return None
    override = next((i for i in overrides if i.step == step and i.name == input_name), None)
    if (
        override is None
        or not override.from_json
        or isinstance(override.new_value, (str, list, dict))
    ):
        return None
    from mivern_forge.pipeline.authoring import _json_argument

    try:
        _json_argument(override.option.raw_value, annotation, input_name)
    except Exception:  # noqa: BLE001 - only show the hint when quoting would actually work
        return None
    kind = (
        "a boolean"
        if isinstance(override.new_value, bool)
        else "null"
        if override.new_value is None
        else "a number"
    )
    quoted = shlex.quote(f"{override.option.target}={_json_one_line(override.option.raw_value)}")
    return (
        f"--set read {clean_text(override.option.raw_value)} as {kind}. "
        f"To pass it as a string, quote it as JSON, for example --set {clean_text(quoted)}"
    )


def resume_set_message(
    run_id: str, saved_set: str | None, overrides: Sequence[InputOverride]
) -> str | None:
    """Say which --set options the saved run used when they differ from the given ones."""
    given = format_set_text(overrides) or None
    if set(parse_saved_set(saved_set)) == set(parse_saved_set(given)):
        return None
    if saved_set:
        return (
            f"Run {clean_text(run_id)} was started with different --set options. "
            f"To resume it, pass:\n  {clean_text(saved_set)}\nOr start a new run."
        )
    return (
        f"Run {clean_text(run_id)} was started without --set. "
        "Omit --set to resume it, or start a new run"
    )
