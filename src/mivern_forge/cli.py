"""Standalone Forge command-line entry point."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import platform
import shlex
import sqlite3
import sys
import traceback
from collections.abc import Callable, Collection, Iterator, Sequence
from importlib.metadata import version
from pathlib import Path
from typing import NoReturn

from pydantic import JsonValue, ValidationError

from mivern_forge.adapters.hub_publish import PUBLIC_HUB
from mivern_forge.cli_approval import (
    approval_flag,
    check_plan_approval,
    cost_lines,
    missing_approval,
)
from mivern_forge.cli_entry import main as main
from mivern_forge.cli_get import run_get
from mivern_forge.cli_help import discard_closed_pipe, given_approvals
from mivern_forge.cli_logs import inspect_logs, log_command, write_log_commands
from mivern_forge.cli_output import (
    carried_parts_text,
    describe_location,
    gpu_label,
    parts_summary,
    release_text,
    secret_names,
    show_comparison,
    show_ranking,
    show_releases,
    show_run,
    show_runs,
    show_status,
    step_secret_names,
    taken_text,
    tracked_file_change_line,
    tracked_file_label,
)
from mivern_forge.cli_progress import RunProgress, show_run_result
from mivern_forge.cli_prune import run_prune
from mivern_forge.cli_set import (
    InputOverride,
    SetOption,
    load_yaml_pipeline,
    parse_saved_set,
    plan_overrides_json,
    resume_set_message,
    set_option_words,
    show_plan_overrides,
    string_override_hint,
)
from mivern_forge.comparison import RunComparison
from mivern_forge.compute.profile import ComputeProfile, load_profile
from mivern_forge.compute.provider_rules import find_location_rules, require_provider_rules
from mivern_forge.config import _DocumentPipeline, pipeline_key_errors
from mivern_forge.explanation import StepExplanation, explain_step
from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.authoring import Pipeline, PipelineResult
from mivern_forge.pipeline.carry import (
    CarryNotConfirmed,
    CarryPreview,
    CarryReasonRequired,
    with_choice,
)
from mivern_forge.pipeline.diagnostics import (
    LocalRunInterruption,
    RunDiagnostics,
    exception_message,
)
from mivern_forge.pipeline.entry_order import without_order
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.part_steps import SHOWN_FAILED_PARTS
from mivern_forge.pipeline.parts import (
    PartList,
    equal_part_note,
    first_list,
    linked_inputs,
    owning_step,
    part_name,
    part_position,
    shown_value,
    step_names,
)
from mivern_forge.pipeline.planning import CompiledPlan, PlannedStep, step_reference
from mivern_forge.pipeline.provenance import ProvenanceDetails, read_provenance
from mivern_forge.pipeline.provenance_comparison import (
    ProvenanceChanges,
    provenance_lines,
    short_value,
)
from mivern_forge.pipeline.runner import (
    ApprovalNeeded,
    ConfirmationNeeded,
    LocalRunner,
)
from mivern_forge.pipeline.state import PlanChanged
from mivern_forge.preview import preview_remote_paths
from mivern_forge.pruning import pruned_checkpoints
from mivern_forge.publishing import (
    PublishPreview,
    PublishRecord,
    file_count,
    override_finding,
    publish_release,
)
from mivern_forge.release import CARD_PATH, RELEASES, ReleaseBundle, show_release_value
from mivern_forge.release_card import HubSource
from mivern_forge.secret_rules import shown_paths
from mivern_forge.suggestions import UnknownInput, UnknownRun, UnknownStep, suggest
from mivern_forge.terminal import CYAN, RED, Terminal
from mivern_forge.text import clean_text, counted
from mivern_forge.tracked_files import TRACKED_FILE_PREFIX, changed_tracked_files
from mivern_forge.workspace import AttemptRecord, RunRecord, Workspace


def _show_provenance(
    details: ProvenanceDetails, write: Callable[[str], None], *, full_ids: bool
) -> None:
    write(f"Python    {details.python_version or '-'}")
    if details.git is not None:
        commit = details.git.commit or "no commit"
        if not full_ids:
            commit = commit[:12]
        edits = " with uncommitted changes" if details.git.dirty else ""
        write(f"Git       {details.git.branch or 'detached'} {commit}{edits}")
    if details.lockfile is not None:
        write(f"Lockfile  {details.lockfile.path}")
    if details.snapshot is not None:
        write(f"Code      {details.snapshot.path}")
        for path in details.snapshot.missing:
            write(f"  not in it  {path}")
    for problem in details.problems:
        write(f"Not recorded  {problem}")


def _resumed_from(
    receipt: dict[str, JsonValue] | None, store: str | None, pruned: Collection[str]
) -> str | None:
    """Name the checkpoint that an accepted result resumed from, if there was one.

    ``pruned`` has the attempts whose checkpoints Forge deleted or started to delete.
    """
    match (receipt or {}).get("resumed_from"):
        case {"path": str(path), "location": {"kind": str(kind), "identity_json": dict(identity)}}:
            started = path.split("/")[1] in pruned
            note = ", which forge prune deleted or started to delete" if started else ""
            if kind == "local":
                return f"{Path(store or '', path)}{note}"
            return f"{path} in {describe_location({'kind': kind, **identity})}{note}"
        case _:
            return None


def _show_run_details(run: RunRecord, terminal: Terminal, *, pruned: Collection[str]) -> None:
    interactive = terminal.interactive

    def write(line: str) -> None:
        terminal.write(clean_text(line) if interactive else line)

    def stamp(value: str) -> str:
        return terminal.stamp(value) if interactive else value

    write(f"{run.run_id}  {run.pipeline or '-'}  {run.status}")
    write(f"Plan key  {run.plan_key}")
    write(f"Updated   {stamp(run.updated_at)}")
    for kind, path in (run.source or {}).items():
        if kind.startswith(TRACKED_FILE_PREFIX):
            write(f"Tracked file {kind.removeprefix(TRACKED_FILE_PREFIX)}  {clean_text(path)}")
        else:
            write(f"{kind.title()}  {path}")
    details = read_provenance(run.details)
    if details is not None:
        _show_provenance(details, write, full_ids=interactive)
    elif run.details:
        write("Details   not readable by this Forge version. Use --json to see them.")
    steps = run.steps_in_plan_order() if interactive else tuple(run.steps.values())
    for step in steps:
        write(f"  {step.name}  {step.status}")
        if summary := parts_summary(step):
            write(f"    {summary}")
        if secrets := step_secret_names(step):
            write(f"    Modal Secrets  {secrets}")
        if (carried := run.carried(step.name)) is not None:
            write(f"    carried from run {carried.run_id}")
        if parts := carried_parts_text(run.carried_parts(step.name)):
            write(f"    {parts}")
        if step.result:
            for port, ref in step.result.outputs.items():
                path = str(Path(step.result.store or "", ref.path))
                if step.result.location:
                    path = f"{ref.path} in {describe_location(step.result.location)}"
                write(f"    {port}  {path}")
            if checkpoint := _resumed_from(step.result.receipt, step.result.store, pruned):
                write(f"    resumed from  {checkpoint}")
        for attempt in step.attempts:
            _show_attempt_details(attempt, write, stamp)
        for part in step.parts.unfinished() if step.parts is not None else ():
            assert step.parts is not None
            value = shown_value(step.parts.value(part.name))
            write(f"    {part.name}  {part.status}  value {value}")
            for attempt in part.attempts:
                _show_attempt_details(attempt, lambda line: write(f"  {line}"), stamp)


def _show_attempt_details(
    attempt: AttemptRecord, write: Callable[[str], None], stamp: Callable[[str], str]
) -> None:
    kind = f"  {attempt.outcome_class}" if attempt.outcome_class else ""
    write(f"    {attempt.attempt_id}  {attempt.status}{kind}")
    if attempt.location:
        write(f"      runs at {attempt.adapter}, files in {describe_location(attempt.location)}")
        if secrets := secret_names(attempt):
            write(f"      Modal Secrets  {secrets}")
        for entry in attempt.provider_ids or ():
            write(f"      {entry['kind']}  {entry['id']}")
        if attempt.observed:
            seen = attempt.observed
            write(f"      last seen {seen['status']} at {stamp(str(seen['time']))}")
    if attempt.log_path:
        write(f"      log  {attempt.log_path}")
    if attempt.error:
        write(f"      {attempt.error}")


def _changed_values(before: JsonValue, after: JsonValue, name: str = "") -> Iterator[str]:
    """Describe each changed value inside a part, with the names that lead to it."""
    if isinstance(before, dict) and isinstance(after, dict):
        for key in sorted(before.keys() | after.keys()):
            path = f"{name}.{key}" if name else key
            yield from _changed_values(before.get(key), after.get(key), path)
    elif before != after:
        yield f"{name}  {short_value(before)} to {short_value(after)}".strip()


def _show_explanation(record: StepExplanation) -> None:
    chosen = record.part
    name = record.step if chosen is None else part_name(record.step, chosen.first)
    print(f"{record.run_id}  {name}  {record.status}")
    if chosen is not None:
        if note := equal_part_note(chosen.position, name):
            print(f"{note}.")
        print(f"Value: {clean_text(shown_value(chosen.value))}")
    print(record.reason)
    named = record.run_id if record.carried is None else record.carried.run_id
    if chosen is not None and chosen.made_in not in {None, record.run_id, named}:
        print(f"The result comes from run {chosen.made_in}.")
    if record.carried is not None:
        print(f"  Reason: {clean_text(record.carried.reason)}")
    if record.carried_parts is not None:
        print(f"  Reason: {clean_text(record.carried_parts.reason)}")
    for note in (*record.problems, *record.warnings):
        print(f"  {note}")
    if record.previous_parts is not None:
        changes = changed_tracked_files(record.previous_tracked_files, record.tracked_files)
    else:
        changes = ()
    shown = {change.step for change in changes}
    for step, tracked in record.tracked_files.items():
        if step not in shown and tracked.path is not None:
            print(f"Tracked file {step}  {tracked_file_label(tracked)}")
    if changes:
        print(f"Tracked files changed since run {record.against}")
        for change in changes:
            print(f"  {tracked_file_change_line(change)}")
    if record.against is None:
        print("There is no earlier run to compare with.")
        return
    if chosen is not None and record.previous_parts is None:
        print(f"Run {record.against} has no part with this value to compare with.")
        return
    same_key = record.task_key is not None and record.task_key == record.previous_task_key
    if record.carried is not None and record.decision == "carried":
        made_in = chosen.made_in if chosen is not None else None
        print(f"It keeps the result key that it got in run {made_in or record.carried.run_id}.")
    if record.previous_carried is not None:
        print(
            f"The result in run {record.against} was carried from run "
            f"{record.previous_carried.run_id} and keeps the result key that it got there."
        )
    # The key of a carried result does not follow from the plan of the run that carried it. So
    # nothing here compares the two keys.
    has_carry = record.carried is not None or record.previous_carried is not None
    if same_key and not has_carry:
        print(f"The result key is the same as in run {record.against}.")
    if not record.changed_parts and has_carry:
        print(f"No compared part of the step changed since run {record.against}.")
    elif not record.changed_parts and not same_key:
        print(f"The saved parts of the result key are the same as in run {record.against}.")
    if not record.changed_parts:
        return
    if record.previous_identity_version != record.identity_version:
        versions = (
            f"Run {record.against} has step keys of version {record.previous_identity_version}, and "
            f"this run has step keys of version {record.identity_version}."
        )
        if record.carried is None:  # Forge does not run a carried step.
            versions += " Every Python function or adapter step runs once more after that change."
        print(versions)
    before, after = without_order(record.previous_parts or {}), without_order(record.parts)
    details = ProvenanceChanges(record.source_files, record.packages, record.python, record.system)
    sections: dict[str, list[str]] = {}
    for part in record.changed_parts:
        lines: list[str]
        if part in {"code_sha256", "environment_sha256"}:
            provenance, explained = provenance_lines(part, details)
            lines = [clean_text(line) if has_carry else line for line in provenance]
        else:
            lines, explained = [], False
        if not explained:
            lines.extend(
                line
                for line in _changed_values(before.get(part), after.get(part))
                if not (
                    part == "params"
                    and record.step in shown
                    and line.startswith(("binding.sha256  ", "binding.source."))
                )
            )
            lines.extend(
                f"{name}  has the same entries in another order"
                for name in record.reordered.get(part, ())
            )
        if lines or part != "params" or record.step not in shown:
            sections[part] = lines
    if sections:
        print(f"Changed since run {record.against}:")
        for part, lines in sections.items():
            print(f"  {part}")
            for line in lines:
                print(f"    {line}")


def _show_compute(plan: CompiledPlan, carry: CarryPreview | None = None) -> None:
    """Say where each step with a compute request runs, and which files that moves."""
    profile = plan.profile
    rules = None if profile is None else require_provider_rules(profile.provider)
    remote = {
        step.name for step in plan.steps if plan.profile is not None and step.compute is not None
    }
    carried: dict[str, str] = {}
    if carry is not None:
        carried = {item.step: item.files for item in carry.steps}
        carried |= {item.step: item.files for item in carry.parts if item.parts_to_run == 0}
    remote.difference_update(carried)
    remote.update(name for name, files in carried.items() if files == "unchecked_remote")
    for step in plan.steps:
        if step.name in carried:
            continue
        if step.spec.each is not None:
            print(f"forge: {_each_note(plan, step)}", file=sys.stderr)
        if step.compute is not None:
            request = step.compute.request
            devices = "CPU only"
            if request.gpus_per_node:
                devices = gpu_label(request.nodes, request.gpus_per_node, request.device_type)
            where = (
                rules.placement_label(profile, devices)
                if profile is not None and rules is not None
                else f"on this machine in its own process ({devices})"
            )
            print(f"forge: {step.name} runs {where}", file=sys.stderr)
        for note in step.notes:
            print(f"forge: Note for step {step.name}. {note}", file=sys.stderr)
        for copy in _copies(step, remote, "Volume" if rules is None else rules.storage_name):
            print(f"forge: {copy}", file=sys.stderr)
    for cost in cost_lines(plan, carried):
        print(f"forge: {cost}", file=sys.stderr)


def _each_note(plan: CompiledPlan, step: PlannedStep) -> str:
    """Say how often a step with ``each`` runs, if that is known before the run."""
    if step.parts_to_run is not None:
        count = counted(step.parts_to_run, "part")
        return f"{step.name} runs for {count}. The others take a carried result"
    new = " that takes no carried result" if step.carried_parts else ""
    steps = plan.snapshot["steps"]
    _, name, values = first_list(steps, step.name)
    if linked := linked_inputs(steps, step.name):
        (made_by,) = (step_reference(value)[0] for value in linked.values())
        if isinstance(values, str):
            return (
                f"{step.name} runs once for each part of {made_by}{new}. Forge knows the number when "
                f"{step_reference(values)[0]} has a result"
            )
        kind, source = "part", made_by
    elif isinstance(values, str):
        producer = step_reference(values)[0]
        return (
            f"{step.name} runs once for each value of {name} in the result of {producer}{new}. Forge "
            f"knows the number when {producer} has a result"
        )
    else:
        kind, source = "value", name
    assert isinstance(values, list)
    if len(values) == 1:
        return f"{step.name} runs once, for the 1 {kind} of {source}"
    note = f"{step.name} runs once for each of the {len(values)} {kind}s of {source}"
    different = len(PartList.of(values).positions)
    if different < len(values):
        note += f". Equal values share a run, which leaves {different}"
    return note


def _copies(step: PlannedStep, remote: set[str], storage: str) -> Iterator[str]:
    """Name each input that the step reads somewhere else than where it was made."""
    inputs: dict[str, object] = dict(step.spec.inputs)
    for name, values in (step.spec.each or {}).items():
        if name in step.operation.inputs:
            inputs[name] = values  # Each part reads the result of one part, and not a list.
        # Forge reads the list itself, also for parts that run at the provider.
        elif isinstance(values, str) and step_reference(values)[0] in remote:
            yield f"Forge downloads the list for {name} of {step.name} from the {storage}"
    for name, value in inputs.items():
        producer = step_reference(value)[0] if isinstance(value, str) else None
        if step.name in remote and producer not in remote:
            yield f"Forge uploads input {name} of {step.name} to the {storage}, unless it is there"
        elif step.name not in remote and producer in remote:
            yield f"Forge downloads input {name} of {step.name} from the {storage}"


def _show_code_notes(plan: CompiledPlan, carry: CarryPreview | None = None) -> None:
    """Show the problems and warnings for each step of a plan."""
    carried = set() if carry is None else {step.step for step in carry.steps}
    if carry is not None:
        carried |= {parts.step for parts in carry.parts}
    for step in plan.steps:
        if step.name in carried:
            continue
        for problem in step.problems:
            print(f"forge: Step {step.name} always runs. {problem}", file=sys.stderr)
        for warning in step.warnings:
            print(f"forge: Warning for step {step.name}. {warning}", file=sys.stderr)


def _show_comparison(comparison: RunComparison) -> None:
    print(f"A = {comparison.run_a}, B = {comparison.run_b}")
    for item in comparison.carried:
        print(f"{item.run.upper()} took {taken_text(item)} from run {item.run_id}")
    if comparison.tracked_files:
        print("Tracked files from A to B")
        for tracked in comparison.tracked_files:
            print(f"  {tracked_file_change_line(tracked)}")
    for step in comparison.steps:
        print(step.step)
        if step.code_changed:
            print(f"  Step code differs (A {step.code_sha256_a}, B {step.code_sha256_b})")
        for score in step.scores:
            value_a = "missing" if score.a is None else str(score.a.value)
            value_b = "missing" if score.b is None else str(score.b.value)
            if score.a is not None and score.a.value is None:
                value_a = "unmeasured"
            if score.b is not None and score.b.value is None:
                value_b = "unmeasured"
            print(f"  {score.metric} [{score.scope}]  A {value_a}  B {value_b}")
            if score.better == "tie":
                print("    Tie")
            elif score.better is not None:
                change = "" if score.difference is None else f" by {abs(score.difference):.6g}"
                print(f"    Run {score.better.upper()} is better{change}")
            else:
                for reason in score.reasons:
                    print(f"    {reason}")


def _show_release(bundle: ReleaseBundle, card: Path) -> None:
    def show(line: str) -> None:
        print(show_release_value(line))

    body = bundle.body
    show(
        f"Release {bundle.id[:12]}  {body.type}  from run {body.source.run_id}, step {body.source.step}"
    )
    for carried in body.carried:
        reason = clean_text(carried.reason)
        show(f"Carried     {carried.step} from run {carried.run_id}. Reason: {reason}")
    show(
        f"Files       {len(body.payload)} payload files, {sum(file.size_bytes for file in body.payload):,} bytes"
    )
    show(f"Card        {card}")
    show(f"Licence     {body.licence.label}")
    for item in body.left_out:
        show(f"Left out    {item.path} ({item.reason})")
    for source in body.sources:
        if isinstance(source, HubSource):
            show(f"Source      {source.label}  licence {source.declaration.label}")
    if body.evaluation is not None:
        for score in body.evaluation.scores:
            value = "unmeasured" if score.value is None else str(score.value)
            show(
                f"Score       {score.metric.name} [{score.scope}] {value} ({score.evaluated} of {score.expected})"
            )
    if body.findings:
        show("Findings that block a publish:")
        for finding in body.findings:
            show(f"  {finding.id[:12]}  {finding.rule}  {finding.message}")


def _list_releases(arguments: argparse.Namespace, output: Terminal, errors: Terminal) -> int:
    damaged = False

    def report(error: ValueError) -> None:
        nonlocal damaged
        damaged = True
        _error_line(errors, f"forge: {error}", release=True)

    workspace = Workspace(arguments.workspace)
    bundles = workspace.releases(on_damage=report)
    publishes: dict[str, list[PublishRecord]] = {}
    for record in workspace.publishes():
        publishes.setdefault(record.release_id, []).append(record)
    if arguments.json:
        rows = [
            show_release_value(
                bundle.model_dump(mode="json")
                | {
                    "publishes": [
                        record.model_dump(mode="json") for record in publishes.get(bundle.id, ())
                    ]
                }
            )
            for bundle in bundles
        ]
        print(json.dumps(rows, sort_keys=True, allow_nan=False))
    elif output.interactive:
        show_releases(output, bundles, publishes)
    else:
        print("RELEASE ID\tTYPE\tRUN ID\tSTEP\tFINDINGS")
        for bundle in bundles:
            body = bundle.body
            line = (
                f"{bundle.id[:12]}\t{body.type}\t{body.source.run_id}\t"
                f"{body.source.step}\t{len(body.findings)}"
            )
            print(show_release_value(line))
            for record in publishes.get(bundle.id, ()):
                _show_publish(record)
    return int(damaged)


def _show_publish(record: PublishRecord) -> None:
    place = f"{record.repo_type} {record.repo_id}, {record.visibility}"
    details = f" at {record.revision}" if record.revision else ""
    if record.error:
        details = f". {record.error}"
    line = f"  publish {record.publish_id[:12]}  {record.status}  {place}{details}"
    print(show_release_value(line))


def _show_preview(preview: PublishPreview, *, list_files: bool) -> None:
    def show(line: str) -> None:
        print(show_release_value(line))

    def show_files(paths: Sequence[str]) -> None:
        names = shown_paths(paths)
        for path in paths:
            print(f"  {names[path]}")

    selection = {
        "all": "all files",
        "include": "the files that match --include",
        "card": "only the card",
    }
    show(f"Repository  {preview.url}  ({preview.repo_type}{', new' if preview.new else ''})")
    if preview.endpoint != PUBLIC_HUB:
        show(f"Endpoint    {preview.endpoint}, which is not the public Hub")
    show(f"Visibility  {preview.visibility}")
    show(f"Release     {preview.release_id[:12]}, {selection[preview.selection]}")
    for notice in preview.notices:
        show(f"Note        {notice}")
    if not preview.changes:
        show(f"main already has exactly these files, at {preview.base_revision}.")
        show("There is nothing to publish.")
        return
    if preview.base_revision is not None:
        show(f"Main        at {preview.base_revision}")
    hint = "" if list_files else " (list them with --files)"
    show(f"Uploads     {preview.upload_bytes:,} bytes")
    for label, paths in (("Adds", preview.added), ("Replaces", preview.replaced)):
        show(f"{label:<12}{file_count(len(paths))}{hint if paths else ''}")
        if list_files:
            show_files(paths)
    show(f"Deletes     {file_count(len(preview.deleted))}")
    show_files(preview.deleted)
    show(f"Unchanged   {file_count(preview.unchanged)}")
    show(
        "Scan        finds secrets with known prefixes. It cannot find passwords or personal data."
    )
    for item in preview.overrides:
        show(f'Overridden  {item.finding_id[:12]}  {item.rule}  {item.message}. "{item.reason}"')
    if preview.findings:
        show("Findings that block this publish:")
        for finding in preview.findings:
            show(f"  {finding.id[:12]}  {finding.rule}  {finding.message}")
        show("Correct them, or accept each one with: --override FINDING --reason TEXT")
        return
    show(f"Nothing has been sent. To publish exactly this, add: --confirm {preview.code}")


def _publish(arguments: argparse.Namespace, errors: Terminal) -> int:
    def log(message: str) -> None:
        print(show_release_value(f"forge: {message}"), file=sys.stderr)

    try:
        if (arguments.override is None) != (arguments.reason is None):
            raise ValueError("Use --override FINDING and --reason TEXT together")
        if arguments.override is not None and arguments.confirm is not None:
            raise ValueError("Record the override first. It changes the preview and its code")
        workspace = Workspace(arguments.workspace)
        if arguments.override is not None:
            override, visibility = override_finding(
                workspace,
                workspace._state,
                arguments.release,
                arguments.override,
                to=arguments.to,
                reason=arguments.reason,
                public=arguments.public,
            )
            print(
                show_release_value(
                    f"Override recorded for finding {override.finding_id[:12]} at {arguments.to}, "
                    f"{visibility}."
                )
            )
            return 0
        if arguments.confirm is None:
            preview = workspace.preview_publish(
                arguments.release, to=arguments.to, public=arguments.public
            )
            _show_preview(preview, list_files=arguments.files)
            return int(bool(preview.changes and preview.findings))
        receipt = publish_release(
            workspace,
            workspace._state,
            arguments.release,
            to=arguments.to,
            public=arguments.public,
            confirm=arguments.confirm,
            log=log,
        )
        print(
            show_release_value(
                f"Published {receipt.repo_id} at {receipt.revision}  ({receipt.visibility})"
            )
        )
        verified = file_count(len(receipt.files))
        print(
            show_release_value(f"Receipt   publish {receipt.publish_id[:12]}, verified {verified}")
        )
    except KeyboardInterrupt:
        log("Interrupted. Run the same command again to go on")
        return 130
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        _error_line(errors, f"forge: {error}", release=True)
        _debug_error(error, release=True)
        return 1
    except Exception as error:  # noqa: BLE001 - a file name in the message can hold a secret
        return _unexpected_error(error, errors, release=True)
    return 0


def _rank(arguments: argparse.Namespace, output: Terminal) -> int:
    ranking = Workspace(arguments.workspace).rank(
        arguments.run,
        *arguments.runs,
        step=arguments.step,
        metric=arguments.metric,
        scope=arguments.scope,
        profile=arguments.profile,
        allow_modal=arguments.allow_modal,
        allow_vast=arguments.allow_vast,
    )
    if arguments.json:
        output.write(ranking.model_dump_json())
    else:
        show_ranking(output, ranking)
    return int(any(entry.read_failed for entry in ranking.entries))


def _inspect(arguments: argparse.Namespace, output: Terminal) -> None:
    workspace = Workspace(arguments.workspace)
    result: object
    if arguments.command == "release":
        bundle = workspace.release(
            arguments.run,
            model=arguments.model,
            dataset=arguments.dataset,
            evaluation=arguments.evaluation,
            card=arguments.card,
            include=arguments.include or (),
            card_only=arguments.card_only,
            profile=arguments.profile,
            allow_modal=arguments.allow_modal,
            allow_vast=arguments.allow_vast,
        )
        _show_release(
            bundle, Path(arguments.workspace).resolve() / RELEASES / bundle.id / CARD_PATH
        )
        return
    if arguments.command == "compare":
        comparison = workspace.compare(
            arguments.run,
            arguments.runs[0],
            step=arguments.step,
            profile=arguments.profile,
            allow_modal=arguments.allow_modal,
            allow_vast=arguments.allow_vast,
        )
        if not arguments.json:
            if output.interactive:
                show_comparison(output, comparison)
            else:
                _show_comparison(comparison)
            return
        result = comparison.model_dump(mode="json")
    elif arguments.command == "runs":
        runs = workspace.runs(
            limit=arguments.limit,
            before=arguments.before,
            pipeline=arguments.pipeline,
            status=arguments.status,
        )
        if not arguments.json and output.interactive:
            show_runs(output, runs)
            return
        if not arguments.json:
            print("RUN ID\tPIPELINE\tSTATUS\tUPDATED")
            for summary in runs:
                print(
                    f"{summary.run_id}\t{summary.pipeline or '-'}\t"
                    f"{summary.status}\t{summary.updated_at}"
                )
            return
        result = [summary.model_dump(mode="json") for summary in runs]
    elif arguments.command == "explain":
        explanation = explain_step(
            workspace,
            arguments.run,
            arguments.step,
            against=arguments.against,
            part=arguments.part,
        )
        if not arguments.json:
            _show_explanation(explanation)
            return
        result = explanation.model_dump(mode="json")
    else:
        run = workspace.run(arguments.run)
        if arguments.command == "show":
            if not arguments.json:
                if output.interactive and not arguments.all:
                    show_run(output, run, workspace=arguments.workspace)
                else:
                    pruned = pruned_checkpoints(workspace._state, run.run_id)
                    _show_run_details(run, output, pruned=pruned)
                    write_log_commands(output, run, arguments.workspace)
                return
            result = run.model_dump(mode="json")
        else:
            steps = {name: step.status for name, step in run.steps.items()}
            waiting = workspace._state.waiting_for_images(run.run_id)
            waiting_steps = {owning_step(name) for name in waiting}
            if not arguments.json and output.interactive:
                show_status(output, run, waiting_for_images=waiting_steps)
                return
            if not arguments.json:
                print(f"{run.run_id}  {run.status}")
                for name, step in run.steps.items():
                    message = "  waiting for Modal image" if name in waiting_steps else ""
                    print(f"  {name}  {step.status}{message}")
                    if counts := parts_summary(step):
                        print(f"    {counts}")
                return
            result = {"run_id": run.run_id, "status": run.status, "steps": steps}
            if waiting:
                result["waiting_for_image"] = list(waiting)
            parts = {
                name: step.parts.counts()
                for name, step in run.steps.items()
                if step.parts is not None
            }
            if parts:
                result["parts"] = parts
    print(json.dumps(result, sort_keys=True, allow_nan=False))


def _cancel(workspace: str, run_id: str, errors: Terminal) -> int:
    # A cancel checks digests only, so it needs no operations and no contracts.
    runner = LocalRunner(workspace, OperationRegistry(ContractRegistry()))
    try:
        runner.cancel(run_id, log=lambda message: print(f"forge: {message}", file=sys.stderr))
        print(f"{run_id}  {Workspace(workspace).run(run_id).status}")
    except KeyboardInterrupt:
        print(
            f"forge: Stopped waiting. A cancel request for run {run_id} stays in the workspace.",
            file=sys.stderr,
        )
        return 130
    except (OSError, ValueError, sqlite3.Error) as error:
        _error_line(errors, f"forge: {error}")
        _lookup_suggestion(errors, error, workspace)
        _debug_error(error)
        return 1
    return 0


def _profile_path(arguments: argparse.Namespace) -> Path | None:
    """Return the profile file of the command, or for a retry the one the run started with."""
    path = arguments.profile
    if path is None and arguments.command == "retry":
        path = (Workspace(arguments.workspace).run(arguments.run).source or {}).get("profile")
    return None if path is None else Path(path).absolute()


def _require_approval(
    arguments: argparse.Namespace, profile: ComputeProfile, path: str, diagnostics: RunDiagnostics
) -> None:
    """Raise ValueError if the user did not allow the provider.

    With known prices, the run raises it later, after it said what the steps can cost.
    """
    problem = missing_approval(arguments, path, profile, use="steps run on")
    if problem is not None and require_provider_rules(profile.provider).costs is None:
        raise ValueError(problem)

    def show_costs(plan: CompiledPlan) -> None:
        for line in cost_lines(plan):
            diagnostics.note(line)
        if problem is not None:
            raise ValueError(problem)

    diagnostics.on_plan = show_costs


def _load(
    path: Path,
    profile_path: Path | None,
    diagnostics: RunDiagnostics,
    set_options: Sequence[SetOption] = (),
) -> tuple[Pipeline, tuple[InputOverride, ...]]:
    pipeline, overrides = load_yaml_pipeline(path, set_options)
    if profile_path is not None and isinstance(pipeline, _DocumentPipeline):
        # A later retry finds the profile here.
        pipeline._source = {**(pipeline._source or {}), "profile": str(profile_path)}
    pipeline._diagnostics = diagnostics
    return pipeline, overrides


def _saved_pipeline(workspace: str, run_id: str) -> Path:
    """Return the pipeline file that the run started from."""
    path = (Workspace(workspace).run(run_id).source or {}).get("pipeline")
    if path is None:
        raise ValueError(
            f"Run {run_id} did not start from a pipeline file. Pass the file with --pipeline, or "
            "call Pipeline.retry in the Python program that defines the pipeline"
        )
    if not Path(path).is_file():
        raise ValueError(
            f"The pipeline file {path} of run {run_id} does not exist. Pass its new path with "
            "--pipeline"
        )
    return Path(path)


def _retry(
    pipeline: Pipeline,
    path: Path,
    arguments: argparse.Namespace,
    profile_path: Path | None,
    *,
    profile: ComputeProfile | None,
    confirmed: bool,
    diagnostics: RunDiagnostics,
    set_options: Sequence[SetOption] = (),
) -> PipelineResult:
    """Approve one more attempt. ``profile`` is the one whose provider and cost the user saw."""
    try:
        return pipeline.retry(
            arguments.step,
            arguments.workspace,
            run_id=arguments.run,
            confirmed=confirmed,
            checkpoint=arguments.checkpoint,
            part=arguments.part,
            profile=profile,
            prune_work=arguments.prune_work,
        )
    except PlanChanged as error:
        raise ValueError(
            f"The pipeline changed since run {arguments.run} started, or another Forge version "
            "started it, so this run cannot go on. Undo the change, or start a new run"
        ) from error
    except ConfirmationNeeded as error:
        if (
            not sys.stdin.isatty()
            or not sys.stderr.isatty()
            or getattr(arguments, "no_input", False)
            or os.environ.get("CI")
        ):
            raise ValueError(f"{error}. Add --yes to confirm it") from error
        print(f"forge: {error}.", file=sys.stderr)
        print("Run the step again? [y/N] ", end="", file=sys.stderr, flush=True)
        if sys.stdin.readline().strip().lower() not in {"y", "yes"}:
            raise ValueError("Nothing was started") from error
    # The pipeline and the state can be different after the wait, so this checks them again.
    reloaded, _ = _load(path, profile_path, diagnostics, set_options)
    return _retry(
        reloaded,
        path,
        arguments,
        profile_path,
        profile=profile,
        confirmed=True,
        diagnostics=diagnostics,
        set_options=set_options,
    )


def _option_words(option: str, value: str) -> list[str]:
    return [f"{option}={value}"] if value.startswith("-") else [option, value]


def _profile_options(profile_path: Path | None) -> list[str]:
    return (
        []
        if profile_path is None
        else [*_option_words("--profile", str(profile_path)), approval_flag(profile_path)]
    )


def _retry_command(
    run_id: str,
    step: str,
    part: int | None,
    workspace: str,
    profile_path: Path | None,
    *,
    prune_work: bool,
) -> str:
    words = ["forge", "retry", run_id, step]
    if part is not None:
        words += ["--part", str(part)]
    if workspace != ".forge":
        words += ["--workspace", workspace]
    if prune_work:
        words.append("--prune-work")
    return shlex.join([*words, *_profile_options(profile_path)])


def _show_carry(
    preview: CarryPreview,
    arguments: argparse.Namespace,
    pipeline: Path,
    profile: Path | None,
    errors: Terminal,
    overrides: Sequence[InputOverride] = (),
) -> None:
    options = (
        []
        if arguments.workspace in {None, ".forge"}
        else _option_words("--workspace", arguments.workspace)
    )
    for line in preview.lines(stamp=errors.stamp, options=options):
        errors.write(line)
    reason: str | None = None
    if arguments.command == "run":
        if arguments.run_id is not None:
            options += _option_words("--run-id", arguments.run_id)
        if arguments.json:
            options.append("--json")
        if arguments.prune_work:
            options.append("--prune-work")
        reason = arguments.reason
    options += set_option_words(overrides)
    options += _profile_options(profile)
    for step, run in arguments.carry.items():
        options += _option_words("--carry", f"{step}={run}")
    options += ["--confirm", preview.code]
    if reason and reason.strip() and clean_text(reason) == reason:
        options += _option_words("--reason", reason)
        hint = ""
    else:
        options += ["--reason", "TEXT"]
        hint = " Replace TEXT with your reason."
    started = "Nothing was started. " if arguments.command == "plan" else ""
    errors.write(f"{started}To accept exactly this, run the command below.{hint}")
    errors.write(clean_text(shlex.join(["forge", "run", str(pipeline), *options])))


_INSPECTION_COMMANDS = frozenset(
    {"runs", "show", "get", "status", "logs", "explain", "compare", "release", "releases", "prune"}
)


def _dispatch(
    arguments: argparse.Namespace,
    output: Terminal,
    errors: Terminal,
    force_exit: Callable[[int], NoReturn] | None,
) -> int:
    if arguments.command == "cancel":
        return _cancel(arguments.workspace, arguments.run, errors)
    if arguments.command == "publish":
        return _publish(arguments, errors)
    if arguments.command in _INSPECTION_COMMANDS:
        status = 0
        try:
            if arguments.command == "releases":
                status = _list_releases(arguments, output, errors)
            elif arguments.command == "prune":
                status = run_prune(arguments, output)
            elif arguments.command == "get":
                run_get(arguments, output)
            elif arguments.command == "logs":
                status = inspect_logs(arguments, output, errors)
            elif arguments.command == "compare" and len(arguments.runs) != 1:
                status = _rank(arguments, output)
            else:
                _inspect(arguments, output)
            sys.stdout.flush()
        except BrokenPipeError:
            discard_closed_pipe(sys.stdout)
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
            release = arguments.command in {"release", "releases"}
            _error_line(errors, f"forge: {error}", release=release)
            _lookup_suggestion(errors, error, arguments.workspace, release=release)
            _debug_error(error, release=release)
            return 1
        except Exception as error:
            if arguments.command in {"release", "releases"}:
                return _unexpected_error(error, errors, release=True)
            raise
        return status
    exit_code = 0
    workspace = ".forge" if arguments.workspace is None else arguments.workspace
    prune_work = getattr(arguments, "prune_work", False)  # A plan has no such option.
    profile_path: Path | None = None
    pipeline_path: Path | None = None
    progress = RunProgress(errors)
    diagnostics = RunDiagnostics(
        progress.waiting, on_event=progress.event, log=progress.message, step_log=progress.step_log
    )
    run_result: PipelineResult | None = None
    overrides: tuple[InputOverride, ...] = ()
    try:
        profile_path = _profile_path(arguments)
        progress.workspace = workspace
        progress.profile = arguments.profile or (str(profile_path) if profile_path else None)
        profile = None if profile_path is None else load_profile(profile_path)
        if profile is not None:
            shown = arguments.profile or str(profile_path)
            if arguments.command == "plan":
                check_plan_approval(arguments, shown, profile)
            else:
                _require_approval(arguments, profile, shown, diagnostics)
        pipeline_path = Path(
            arguments.pipeline or _saved_pipeline(workspace, arguments.run)
        ).absolute()
        set_options: tuple[SetOption, ...] = (
            parse_saved_set((Workspace(workspace).run(arguments.run).source or {}).get("set"))
            if arguments.command == "retry"
            else arguments.set
        )
        with contextlib.redirect_stdout(sys.stderr):
            pipeline, overrides = _load(pipeline_path, profile_path, diagnostics, set_options)
            if profile_path is None:
                for flag in given_approvals(arguments):
                    raise ValueError(f"{flag} requires --profile FILE")
            if arguments.command == "plan":
                carry_preview = None
                shown_plan = None
                if arguments.carry is not None:
                    plan, runner, carry_preview = pipeline._plan_carry(
                        workspace, arguments.carry, profile=profile
                    )
                    # The user has not confirmed the choice, so the plan and its key do not have it.
                    shown_plan, preview = preview_remote_paths(
                        with_choice(plan, carry_preview, "preview"),
                        runner,
                        carries=(*carry_preview.steps, *carry_preview.parts),
                        verify_local=True,
                    )
                    _show_carry(
                        carry_preview, arguments, pipeline_path, profile_path, errors, overrides
                    )
                elif arguments.workspace is not None:
                    plan, runner = pipeline._compile_local_plan(workspace, profile=profile)
                    plan, preview = preview_remote_paths(plan, runner, verify_local=True)
                else:
                    plan = pipeline.plan(workspace=workspace, profile=profile)
                    preview = None
                show_plan_overrides(overrides)
                _show_code_notes(shown_plan or plan, carry_preview)
                _show_compute(shown_plan or plan, carry_preview)
                result = {"plan_key": plan.key, "run_id": plan.default_run_id, **plan.snapshot}
                if overrides:
                    result["set"] = plan_overrides_json(overrides)
                if preview is not None:
                    result["reuse_preview"] = {
                        name: step.model_dump(mode="json") for name, step in preview.items()
                    }
                elif warnings := {step.name: step.warnings for step in plan.steps if step.warnings}:
                    result["warnings"] = warnings
            else:
                if arguments.command == "retry":
                    run_result = _retry(
                        pipeline,
                        pipeline_path,
                        arguments,
                        profile_path,
                        profile=profile,
                        confirmed=arguments.yes,
                        diagnostics=diagnostics,
                        set_options=set_options,
                    )
                else:
                    try:
                        run_result = pipeline.run(
                            workspace=workspace,
                            run_id=arguments.run_id,
                            resume=arguments.resume,
                            profile=profile,
                            carry=arguments.carry,
                            confirm=arguments.confirm,
                            reason=arguments.reason,
                            prune_work=arguments.prune_work,
                        )
                    except PlanChanged as error:
                        if arguments.resume and arguments.run_id:
                            saved = (Workspace(workspace).run(arguments.run_id).source or {}).get(
                                "set"
                            )
                            if message := resume_set_message(arguments.run_id, saved, overrides):
                                raise ValueError(message) from error
                        raise
                result = run_result.as_dict()
                if run_result.status == "cancelled":
                    exit_code = 3
        progress.close()
        if run_result is not None and output.interactive and not arguments.json:
            show_run_result(
                output, run_result, last_steps=diagnostics.last_steps, workspace=workspace
            )
        else:
            # The order of dictionary entries counts, so the values of --set keep theirs.
            print(json.dumps(result, sort_keys="set" not in result, allow_nan=False))
        return exit_code
    except CarryNotConfirmed as error:
        progress.close()
        assert pipeline_path is not None
        _error_line(errors, f"forge: {error.summary}")
        _show_carry(error.preview, arguments, pipeline_path, profile_path, errors, overrides)
        return 1
    except CarryReasonRequired:
        progress.close()
        _error_line(errors, "forge: A confirmed carry requires --reason TEXT")
        return 2
    except KeyboardInterrupt:
        try:
            # Another Ctrl-C can stop these reports. The resume command matters more.
            with contextlib.suppress(KeyboardInterrupt, OSError):
                progress.close()
                if pipeline_path is not None:
                    _show_step_errors(
                        diagnostics,
                        workspace,
                        pipeline_path,
                        profile_path,
                        errors,
                        overrides,
                        prune_work,
                    )
            with contextlib.suppress(OSError):
                _show_interruption(
                    diagnostics.interruption,
                    pipeline_path,
                    profile_path,
                    overrides,
                    prune_work=prune_work,
                )
                sys.stderr.flush()
        finally:
            if force_exit is not None and diagnostics.force_exit:
                # Python's shutdown can join the same worker the second Ctrl-C interrupted.
                force_exit(130)
        return 130
    except BaseException as error:
        progress.close()
        expected = isinstance(error, (OSError, ValueError, RuntimeError, sqlite3.Error))
        user_error: tuple[str, ...] = ()
        if pipeline_path is not None:
            with contextlib.suppress(OSError):
                _show_step_errors(
                    diagnostics,
                    workspace,
                    pipeline_path,
                    profile_path,
                    errors,
                    overrides,
                    prune_work,
                )
            if any(error is reported for reported, _ in diagnostics.failures()):
                return 1
            if isinstance(error, Exception):
                message = str(error) if expected else exception_message(error)
                user_error = _user_error(error, pipeline_path.parent, message)
        if not expected and not user_error:
            raise
        with contextlib.suppress(OSError):
            keys = (
                pipeline_key_errors(error)
                if not user_error
                and pipeline_path is not None
                and isinstance(error, ValidationError)
                else []
            )
            if keys and pipeline_path is not None and isinstance(error, ValidationError):
                if error.error_count() > len(keys):
                    _error_line(errors, f"forge: {error}")
                for key, valid_keys in keys:
                    _error_line(
                        errors,
                        f"forge: {clean_text(pipeline_path.name)} has an unknown key: {clean_text(key)}",
                    )
                    _spelling(errors, suggest(key, valid_keys))
                    errors.write("  Valid keys: " + ", ".join(valid_keys))
            else:
                for line in user_error or (f"forge: {error}",):
                    if getattr(arguments, "carry", None):
                        line = clean_text(line)
                    _error_line(errors, line)
                _lookup_suggestion(errors, error, workspace)
            if isinstance(error, ApprovalNeeded):
                print(
                    "forge: If it is safe to run the step again, approve one more attempt with: "
                    + _retry_command(
                        error.run_id,
                        error.step,
                        error.part,
                        workspace,
                        profile_path,
                        prune_work=prune_work,
                    ),
                    file=sys.stderr,
                )
            _debug_error(error)
        return 1


def _spelling(errors: Terminal, guess: str | None, *, release: bool = False) -> None:
    if guess is not None:
        _error_line(errors, f"  Did you mean {clean_text(guess)}?", release=release)


def _lookup_suggestion(
    errors: Terminal, error: BaseException, workspace: str, *, release: bool = False
) -> None:
    if isinstance(error, UnknownRun):
        from mivern_forge.completion import run_ids

        _spelling(errors, suggest(error.run_id, run_ids(workspace)), release=release)
    elif isinstance(error, UnknownStep):
        _spelling(errors, suggest(error.step, error.choices), release=release)
    elif isinstance(error, UnknownInput):
        _spelling(errors, suggest(error.name, error.choices), release=release)


def _error_line(errors: Terminal, line: str, *, release: bool = False) -> None:
    if release:
        line = str(show_release_value(line))
    if errors.interactive:
        clean = release_text if release else clean_text
        # An indent keeps a line of saved text apart from the lines that Forge starts.
        first, *rest = (clean(part) for part in line.split("\n"))
        line = "\n".join(
            [first, *(part if part[:1] in {"", " "} else f"  {part}" for part in rest)]
        )
    if line.startswith("forge:"):
        line = errors.paint("forge:", RED) + line[len("forge:") :]
    errors.write(line)


def _debug_error(error: BaseException, *, release: bool = False) -> None:
    if os.environ.get("FORGE_DEBUG") == "1":
        detail = "".join(traceback.format_exception(error))
        print(show_release_value(detail) if release else detail, file=sys.stderr, end="")


def _user_path(filename: str, base_dir: Path, inventory: SourceInventory) -> Path | None:
    path = Path(filename)
    if not path.is_absolute():
        return None
    path = path.resolve()
    if path.is_relative_to(Path(__file__).resolve().parent) or not inventory.is_user_source(path):
        return None
    return path.relative_to(base_dir) if path.is_relative_to(base_dir) else path


def _user_frames(error: BaseException, base_dir: Path, inventory: SourceInventory) -> Iterator[str]:
    for frame in traceback.extract_tb(error.__traceback__):
        path = _user_path(frame.filename, base_dir, inventory)
        if path is not None:
            yield f"  {path}:{frame.lineno} in {frame.name}"
            if frame.line:
                yield f"    {frame.line}"


def _user_error(error: Exception, base_dir: Path, message: str) -> tuple[str, ...]:
    base_dir = base_dir.resolve()
    inventory = SourceInventory(base_dir)
    lines: list[str] = []
    cause: BaseException | None = error
    while cause is not None:
        lines.extend(_user_frames(cause, base_dir, inventory))
        cause = cause.__cause__
    if isinstance(error, SyntaxError) and error.filename:
        path = _user_path(error.filename, base_dir, inventory)
        if path is not None:
            message = f"{type(error).__name__}: {error.msg}"
            lines.append(f"  {path}:{error.lineno}")
            if error.text:
                lines.append(f"    {error.text.strip()}")
    if not lines:
        return ()
    return (f"forge: {message}", *lines)


def _show_step_errors(
    diagnostics: RunDiagnostics,
    workspace: str,
    pipeline: Path,
    profile: Path | None,
    errors: Terminal,
    overrides: Sequence[InputOverride] = (),
    prune_work: bool = False,
) -> None:
    failures = diagnostics.failures()
    if not failures:
        return
    base_dir = pipeline.parent.resolve()
    inventory = SourceInventory(base_dir)
    options = [] if workspace == ".forge" else ["--workspace", workspace]
    runs: dict[str, RunRecord | None] = {}
    for item, info in failures:
        message = str(item) if info.worker else exception_message(item)
        if info.run_id is None:
            problem = "run" if info.input is None else f"use input {info.input}"
            subject = f"Step {info.step} cannot {problem}"
        else:
            subject = f"Step {info.step} failed"
        _error_line(errors, f"forge: {subject}. {message}")
        if hint := string_override_hint(info.step, info.input, info.annotation, overrides):
            errors.write(f"  {hint}")
        # The failure of a step with parts has the error of the last part as its cause.
        raised = item.__cause__ if info.worker else item
        if raised is not None:
            for line in _user_frames(raised, base_dir, inventory):
                errors.write(clean_text(line) if errors.interactive else line)
        if info.run_id is not None:
            if info.run_id not in runs:
                runs[info.run_id] = None
                with contextlib.suppress(OSError, ValueError, sqlite3.Error):
                    runs[info.run_id] = Workspace(workspace).run(info.run_id)
            run = runs[info.run_id]
            if run is not None:
                count = sum(step.result is not None for step in run.steps.values())
                results = "1 step has" if count == 1 else f"{count} steps have"
                errors.write(f"  {results} results")
                pending = [
                    step.name for step in run.steps_in_plan_order() if step.status == "pending"
                ]
                if pending:
                    steps = "1 step" if len(pending) == 1 else f"{len(pending)} steps"
                    errors.write(clean_text(f"  {steps} did not start: {', '.join(pending)}"))
            step = run.steps.get(info.step) if run is not None else None
            shown, only_part, failed_parts = step, None, 0
            if step is not None and step.parts is not None:
                unfinished = step.parts.unfinished()
                failed = [part for part in unfinished if part.status == "failed"]
                failed_parts = len(failed)
                shown = failed[0] if failed else step
                if failed and len(unfinished) == 1:
                    only_part = part_position(failed[0].name)
            attempt = shown.attempts[-1] if shown and shown.attempts else None
            location = attempt.location if attempt else None
            rules = find_location_rules(location.get("kind")) if location else None
            if attempt and (
                attempt.log_path
                or (
                    rules is not None
                    and any(
                        entry["kind"] == rules.provider.job_kind
                        for entry in attempt.provider_ids or ()
                    )
                )
            ):
                _error_command(
                    errors,
                    log_command(
                        info.run_id,
                        attempt.step,
                        workspace,
                        profile=(str(profile) if profile else "FILE") if attempt.location else None,
                        approval_flag=rules.provider.approval_flag if rules else None,
                    ),
                )
                if failed_parts > SHOWN_FAILED_PARTS:
                    _error_command(errors, shlex.join(["forge", "show", info.run_id, *options]))
            else:
                _error_command(errors, shlex.join(["forge", "show", info.run_id, *options]))
            if (
                run is not None
                and run.status == "failed"
                and step is not None
                and step.status == "failed"
            ):
                retry = _retry_command(
                    info.run_id, info.step, only_part, workspace, profile, prune_work=prune_work
                )
                _error_command(errors, retry)
                errors.write("  Changed the code? Start a new run instead")
        _debug_error(item)


def _error_command(errors: Terminal, command: str) -> None:
    command = clean_text(command)
    errors.write("  " + errors.paint(errors.mark(command, CYAN).text, CYAN))


def _show_interruption(
    interruption: LocalRunInterruption | None,
    pipeline: Path | None,
    profile: Path | None,
    overrides: Sequence[InputOverride] = (),
    *,
    prune_work: bool = False,
) -> None:
    if interruption is None:
        print("forge: Interrupted", file=sys.stderr)
        return
    resume_command = shlex.join(
        [
            "forge",
            "run",
            str(pipeline),
            "--workspace",
            str(interruption.workspace),
            "--run-id",
            interruption.run_id,
            "--resume",
            *(["--prune-work"] if prune_work else []),
            *set_option_words(overrides),
            *_profile_options(profile),
        ]
    )
    print(f"forge: Run {interruption.run_id} interrupted. To resume:", file=sys.stderr)
    print(resume_command, file=sys.stderr)
    if interruption.remote_steps:
        cancel_command = shlex.join(
            [
                "forge",
                "cancel",
                interruption.run_id,
                "--workspace",
                str(interruption.workspace),
            ]
        )
        print(
            f"forge: These steps go on without Forge and cost money: "
            f"{clean_text(', '.join(step_names(interruption.remote_steps)))}. The command above follows them "
            f"again. To stop them:\n{cancel_command}",
            file=sys.stderr,
        )
    if interruption.non_replay_safe_steps:
        steps = clean_text(", ".join(interruption.non_replay_safe_steps))
        print(
            f"forge: These steps are not replay-safe, so --resume does not repeat them: {steps}. "
            "forge retry approves one more attempt of a step. It goes on from the last checkpoint, "
            "if the step saved one that Forge can use.",
            file=sys.stderr,
        )
    elif interruption.non_replay_safe_steps is None:
        print(
            "forge: Could not check whether interrupted steps allow replay.",
            file=sys.stderr,
        )


def _unexpected_error(error: Exception, errors: Terminal, *, release: bool = False) -> int:
    _error_line(errors, f"forge: Unexpected error. {exception_message(error)}", release=release)
    system = "macOS" if sys.platform == "darwin" else platform.system()
    print(
        f"  This is Forge {version('mivern-forge')} on Python {platform.python_version()}, "
        f"{system}\n"
        "  Run the command again with FORGE_DEBUG=1, and report the output at\n"
        "  https://github.com/MivernLabs/mivern-forge/issues\n"
        "  The output can contain paths and values of your code",
        file=sys.stderr,
    )
    _debug_error(error, release=release)
    return 1


if __name__ == "__main__":
    raise SystemExit(main(force_exit=os._exit))
