"""Standalone Forge command-line entry point."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import platform
import re
import shlex
import sqlite3
import sys
import traceback
from collections.abc import Callable, Collection, Iterator, Sequence
from importlib.metadata import version
from pathlib import Path
from typing import Any, NoReturn

from pydantic import JsonValue

from mivern_forge.adapters.hub_publish import PUBLIC_HUB
from mivern_forge.cli_output import (
    describe_location,
    release_text,
    show_comparison,
    show_releases,
    show_run,
    show_runs,
    show_status,
)
from mivern_forge.cli_prune import add_prune_command, run_prune
from mivern_forge.cli_progress import RunProgress, show_run_result
from mivern_forge.comparison import RunComparison
from mivern_forge.compute.profile import ModalProfile, load_profile
from mivern_forge.config import _DocumentPipeline, load_pipeline
from mivern_forge.explanation import StepExplanation, explain_step
from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.authoring import Pipeline, PipelineResult
from mivern_forge.pipeline.diagnostics import (
    LocalRunInterruption,
    RunDiagnostics,
    exception_message,
)
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.planning import CompiledPlan, PlannedStep, step_reference
from mivern_forge.pipeline.provenance import ProvenanceDetails, read_provenance
from mivern_forge.pipeline.runner import (
    ApprovalNeeded,
    ConfirmationNeeded,
    LocalRunner,
)
from mivern_forge.pipeline.state import PlanChanged
from mivern_forge.preview import preview_reuse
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
from mivern_forge.terminal import CYAN, RED, Terminal, clean_text
from mivern_forge.workspace import RunRecord, Workspace

_RUN_STATUSES = (
    "cancelled",
    "cancelling",
    "failed",
    "interrupted",
    "invalid",
    "pending",
    "running",
    "succeeded",
)


class _ForgeParser(argparse.ArgumentParser):
    def __init__(self, **kwargs: Any) -> None:
        if sys.version_info >= (3, 14):
            kwargs["color"] = False
        super().__init__(allow_abbrev=False, **kwargs)
        self.add_argument(
            "--color",
            dest="color",
            action="store_true",
            default=argparse.SUPPRESS,
            help="Use color at a terminal, and for errors in a pipe",
        )
        self.add_argument(
            "--no-color",
            dest="color",
            action="store_false",
            default=argparse.SUPPRESS,
            help="Use no color",
        )
        self.add_argument(
            "--no-input",
            action="store_true",
            default=argparse.SUPPRESS,
            help="Never ask a question",
        )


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
        write(f"{kind.title()}  {path}")
    details = read_provenance(run.details)
    if details is not None:
        _show_provenance(details, write, full_ids=interactive)
    elif run.details:
        write("Details   not readable by this Forge version. Use --json to see them.")
    steps = run.steps_in_plan_order() if interactive else tuple(run.steps.values())
    for step in steps:
        write(f"  {step.name}  {step.status}")
        if step.result:
            for port, ref in step.result.outputs.items():
                path = str(Path(step.result.store or "", ref.path))
                if step.result.location:
                    path = f"{ref.path} in {describe_location(step.result.location)}"
                write(f"    {port}  {path}")
            if checkpoint := _resumed_from(step.result.receipt, step.result.store, pruned):
                write(f"    resumed from  {checkpoint}")
        for attempt in step.attempts:
            kind = f"  {attempt.outcome_class}" if attempt.outcome_class else ""
            write(f"    {attempt.attempt_id}  {attempt.status}{kind}")
            if attempt.location:
                write(
                    f"      runs at {attempt.adapter}, files in {describe_location(attempt.location)}"
                )
                for entry in attempt.provider_ids or ():
                    write(f"      {entry['kind']}  {entry['id']}")
                if attempt.observed:
                    seen = attempt.observed
                    write(f"      last seen {seen['status']} at {stamp(str(seen['time']))}")
            if attempt.log_path:
                write(f"      log  {attempt.log_path}")
            if attempt.error:
                write(f"      {attempt.error}")


def _short(value: JsonValue) -> str:
    if value is None:
        return "(absent)"
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True)
    return re.sub(r"\b([0-9a-f]{12})[0-9a-f]{28,}\b", r"\1", text)


def _changed_values(before: JsonValue, after: JsonValue, name: str = "") -> Iterator[str]:
    """Describe each changed value inside a part, with the names that lead to it."""
    if isinstance(before, dict) and isinstance(after, dict):
        for key in sorted(before.keys() | after.keys()):
            path = f"{name}.{key}" if name else key
            yield from _changed_values(before.get(key), after.get(key), path)
    elif before != after:
        yield f"{name}  {_short(before)} to {_short(after)}".strip()


def _show_explanation(record: StepExplanation) -> None:
    print(f"{record.run_id}  {record.step}  {record.status}")
    print(record.reason)
    for note in (*record.problems, *record.warnings):
        print(f"  {note}")
    if record.against is None:
        print("There is no earlier run to compare with.")
        return
    same_key = record.task_key is not None and record.task_key == record.previous_task_key
    if same_key:
        print(f"The result key is the same as in run {record.against}.")
    elif not record.changed_parts:
        print(f"The saved parts of the result key are the same as in run {record.against}.")
    if not record.changed_parts:
        return
    if record.previous_identity_version != record.identity_version:
        print(
            f"Run {record.against} has step keys of version {record.previous_identity_version}, and "
            f"this run has step keys of version {record.identity_version}. Every Python function or "
            "adapter step runs once more after that change."
        )
    print(f"Changed since run {record.against}:")
    previous = record.previous_parts or {}
    details = {"code_sha256": record.source_files, "environment_sha256": record.packages}
    for part in record.changed_parts:
        print(f"  {part}")
        if part in details:
            changes = details[part]
            if part == "environment_sha256":
                labels = [change for change in (record.python, record.system) if change is not None]
                if labels:
                    changes = (*labels, *(changes or ()))
            if changes:
                for change in changes:
                    print(f"    {change.name}  {_short(change.before)} to {_short(change.after)}")
                continue
            what = "source files" if part == "code_sha256" else "packages"
            state = "were not recorded for both runs" if changes is None else "did not change"
            print(f"    The {what} {state}.")
        for line in _changed_values(previous.get(part), record.parts.get(part)):
            print(f"    {line}")


def _show_compute(plan: CompiledPlan) -> None:
    """Say where each step with a compute request runs, and which files that moves."""
    where = "on this machine in its own process"
    if plan.profile is not None:
        environment = plan.profile.environment
        place = f" of environment {environment}" if environment else ""
        where = f"on Modal, with its files in Volume {plan.profile.volume}{place}"
    remote = {
        step.name for step in plan.steps if plan.profile is not None and step.compute is not None
    }
    for step in plan.steps:
        if step.compute is not None:
            request = step.compute.request
            count = request.gpus_per_node
            devices = f"{count} {request.device_type} GPU{'s' if count > 1 else ''}"
            if not count:
                devices = "CPU only"
            print(f"forge: {step.name} runs {where} ({devices})", file=sys.stderr)
        for note in step.notes:
            print(f"forge: Note for step {step.name}. {note}", file=sys.stderr)
        for copy in _copies(step, remote):
            print(f"forge: {copy}", file=sys.stderr)


def _copies(step: PlannedStep, remote: set[str]) -> Iterator[str]:
    """Name each input that the step reads somewhere else than where it was made."""
    for name, value in step.spec.inputs.items():
        producer = step_reference(value)[0] if isinstance(value, str) else None
        if step.name in remote and producer not in remote:
            yield f"Forge uploads input {name} of {step.name} to the Volume, unless it is there"
        elif step.name not in remote and producer in remote:
            yield f"Forge downloads input {name} of {step.name} from the Volume"


def _show_code_notes(plan: CompiledPlan) -> None:
    """Name the steps of a local plan whose code Forge cannot fully follow."""
    for step in plan.steps:
        for problem in step.problems:
            print(f"forge: Step {step.name} always runs. {problem}", file=sys.stderr)
        for warning in step.warnings:
            print(f"forge: Warning for step {step.name}. {warning}", file=sys.stderr)


def _show_comparison(comparison: RunComparison) -> None:
    print(f"A = {comparison.run_a}, B = {comparison.run_b}")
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
        )
        _show_release(
            bundle, Path(arguments.workspace).resolve() / RELEASES / bundle.id / CARD_PATH
        )
        return
    if arguments.command == "compare":
        comparison = workspace.compare(
            arguments.run_a,
            arguments.run_b,
            step=arguments.step,
            profile=arguments.profile,
            allow_modal=arguments.allow_modal,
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
    elif arguments.command == "logs":
        if arguments.step is not None:
            valid_steps = workspace.run(arguments.run).steps
            if arguments.step not in valid_steps:
                valid = ", ".join(valid_steps) or "none"
                raise ValueError(
                    f"Unknown pipeline step: {arguments.step} in run {arguments.run}. "
                    f"Valid steps: {valid}"
                )
        events = workspace.logs(
            arguments.run, step=arguments.step, after=arguments.after, limit=arguments.limit
        )
        if not arguments.json:
            for event in events:
                detail = clean_text(event.detail) if output.interactive else event.detail
                print(
                    f"{event.sequence}\t{event.created_at}\t{event.step or '-'}\t"
                    f"{event.event}\t{detail}"
                )
            return
        result = [event.model_dump(mode="json") for event in events]
    elif arguments.command == "explain":
        explanation = explain_step(
            workspace, arguments.run, arguments.step, against=arguments.against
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
                return
            result = run.model_dump(mode="json")
        else:
            steps = {name: step.status for name, step in run.steps.items()}
            if not arguments.json and output.interactive:
                show_status(output, run)
                return
            if not arguments.json:
                print(f"{run.run_id}  {run.status}")
                for name, status in steps.items():
                    print(f"  {name}  {status}")
                return
            result = {"run_id": run.run_id, "status": run.status, "steps": steps}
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
        _debug_error(error)
        return 1
    return 0


def _profile_path(arguments: argparse.Namespace) -> Path | None:
    """Return the profile file of the command, or for a retry the one the run started with."""
    path = arguments.profile
    if path is None and arguments.command == "retry":
        path = (Workspace(arguments.workspace).run(arguments.run).source or {}).get("profile")
    if path is None:
        return None
    if arguments.command != "plan" and not arguments.allow_modal:
        raise ValueError(
            f"With the profile {path}, steps run on Modal and cost money. Add --allow-modal to "
            "allow that"
        )
    return Path(path).absolute()


def _load(path: Path, profile_path: Path | None, diagnostics: RunDiagnostics) -> Pipeline:
    pipeline = load_pipeline(path)
    if profile_path is not None and isinstance(pipeline, _DocumentPipeline):
        # A later retry finds the profile here.
        pipeline._source = {**(pipeline._source or {}), "profile": str(profile_path)}
    pipeline._diagnostics = diagnostics
    return pipeline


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
    confirmed: bool,
    diagnostics: RunDiagnostics,
) -> PipelineResult:
    try:
        return pipeline.retry(
            arguments.step,
            arguments.workspace,
            run_id=arguments.run,
            confirmed=confirmed,
            checkpoint=arguments.checkpoint,
            profile=None if profile_path is None else load_profile(profile_path),
        )
    except PlanChanged as error:
        raise ValueError(
            f"The pipeline changed since run {arguments.run} started, so this run cannot go on "
            "with it. Undo the change, or start a new run"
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
    # The file and the state can be different after the wait, so this checks everything again.
    return _retry(
        _load(path, profile_path, diagnostics),
        path,
        arguments,
        profile_path,
        confirmed=True,
        diagnostics=diagnostics,
    )


def _profile_options(profile_path: Path | None) -> list[str]:
    return [] if profile_path is None else ["--profile", str(profile_path), "--allow-modal"]


def _retry_command(refused: ApprovalNeeded, workspace: str, profile_path: Path | None) -> str:
    options = [] if workspace == ".forge" else ["--workspace", workspace]
    options += _profile_options(profile_path)
    return shlex.join(["forge", "retry", refused.run_id, refused.step, *options])


def _main(argv: Sequence[str] | None, force_exit: Callable[[int], NoReturn] | None) -> int:
    parser = _ForgeParser(prog="forge", description="Plan, run and inspect Forge pipelines")
    parser.add_argument(
        "-V",
        "--version",
        action="version",
        version=f"forge {version('mivern-forge')}",
        help="Show the Forge version and exit",
    )
    commands = parser.add_subparsers(dest="command")
    for name, help_text in (
        ("run", "Run a pipeline and reuse matching results"),
        ("plan", "Check a pipeline file and show what Forge would run"),
    ):
        command = commands.add_parser(name, help=help_text, description=help_text)
        command.add_argument("pipeline", help="Path to a mivern.forge/v1 YAML pipeline")
        command.add_argument(
            "--workspace",
            default=".forge" if name == "run" else None,
            help=(
                "Workspace directory (default: .forge)"
                if name == "run"
                else "Workspace directory for a local reuse preview (default directory: .forge)"
            ),
        )
        command.add_argument(
            "--allow-modal",
            action="store_true",
            help="Authorize steps on Modal with --profile, which cost money",
        )
        command.add_argument(
            "--profile",
            metavar="FILE",
            help="YAML profile of the provider that runs the steps with a compute request",
        )
        if name == "run":
            command.add_argument(
                "--json", action="store_true", help="Print JSON also at a terminal"
            )
            command.add_argument("--run-id", help="Run ID (default: generated by Forge)")
            command.add_argument(
                "--resume",
                action="store_true",
                help="Continue an existing run. Use --run-id to name a run other than the default",
            )
    for name, help_text in (
        ("runs", "List saved runs"),
        ("show", "Show a saved run, its steps and their attempts and results"),
        ("status", "Show the state of each step in a run"),
        ("logs", "Show saved events for a run"),
        ("explain", "Explain why a step ran or was reused"),
    ):
        command = commands.add_parser(name, help=help_text, description=help_text)
        command.add_argument(
            "--workspace", default=".forge", help="Workspace directory (default: .forge)"
        )
        command.add_argument("--json", action="store_true", help="Print JSON")
        if name == "runs":
            command.add_argument(
                "--limit", type=int, default=50, help="Maximum runs to list (default: 50)"
            )
            command.add_argument("--before", metavar="RUN", help="List runs registered before RUN")
            command.add_argument("--pipeline", help="List only runs of this pipeline")
            command.add_argument(
                "--status", choices=_RUN_STATUSES, help="List only runs in this state"
            )
        else:
            command.add_argument("run", help="Saved run ID")
        if name == "show":
            command.add_argument(
                "--all",
                action="store_true",
                help="Show every attempt, output path, plan key and recorded source detail",
            )
        if name == "logs":
            command.add_argument("--step", help="List only events for this step")
            command.add_argument(
                "--after",
                type=int,
                default=0,
                metavar="SEQUENCE",
                help="Start after this sequence number (default: 0)",
            )
            command.add_argument(
                "--limit", type=int, default=100, help="Maximum events to list (default: 100)"
            )
        if name == "explain":
            command.add_argument("step", help="Step to explain")
            command.add_argument("--against", metavar="RUN", help="Compare with this earlier run")
    help_text = "Build a local release bundle from a saved run"
    command = commands.add_parser("release", help=help_text, description=help_text)
    command.add_argument("run", help="Saved run ID")
    command.add_argument(
        "--workspace", default=".forge", help="Workspace directory (default: .forge)"
    )
    kind = command.add_mutually_exclusive_group(required=True)
    kind.add_argument("--model", metavar="STEP", help="Step with the model to release")
    kind.add_argument("--dataset", metavar="STEP", help="Step with the dataset to release")
    command.add_argument("--evaluation", metavar="STEP", help="Step with scores for the model")
    command.add_argument(
        "--card", required=True, metavar="FILE", help="Markdown card for the release"
    )
    selection = command.add_mutually_exclusive_group()
    selection.add_argument(
        "--include",
        metavar="GLOB",
        action="append",
        help="Keep the files that match GLOB. Repeat it for more patterns",
    )
    selection.add_argument(
        "--card-only", action="store_true", help="Build a bundle with just the card"
    )
    command.add_argument(
        "--profile", metavar="FILE", help="YAML profile of the remote artifact store"
    )
    command.add_argument(
        "--allow-modal", action="store_true", help="Authorize reading artifacts on Modal"
    )
    help_text = "Preview a publish of a release to the Hub, or confirm it with its code"
    command = commands.add_parser("publish", help=help_text, description=help_text)
    command.add_argument("release", help="Release ID, or the start of it")
    command.add_argument("--to", required=True, metavar="OWNER/NAME", help="Hub repository")
    command.add_argument(
        "--workspace", default=".forge", help="Workspace directory (default: .forge)"
    )
    command.add_argument(
        "--confirm", metavar="CODE", help="Send exactly what the preview with this code showed"
    )
    command.add_argument(
        "--public", action="store_true", help="Allow a repository that is public already"
    )
    command.add_argument(
        "--files", action="store_true", help="List the files that the publish adds and replaces"
    )
    command.add_argument(
        "--override", metavar="FINDING", help="Accept one finding for this repository"
    )
    command.add_argument("--reason", metavar="TEXT", help="Why the finding is acceptable")
    help_text = "List saved release bundles with their publishes"
    command = commands.add_parser("releases", help=help_text, description=help_text)
    command.add_argument(
        "--workspace", default=".forge", help="Workspace directory (default: .forge)"
    )
    command.add_argument("--json", action="store_true", help="Print JSON")
    help_text = "Compare evaluations from two saved runs"
    command = commands.add_parser("compare", help=help_text, description=help_text)
    command.add_argument("run_a", help="First run ID")
    command.add_argument("run_b", help="Second run ID")
    command.add_argument(
        "--workspace", default=".forge", help="Workspace directory (default: .forge)"
    )
    command.add_argument("--step", help="Compare only this evaluation step")
    command.add_argument("--json", action="store_true", help="Print JSON")
    command.add_argument("--profile", metavar="FILE", help="YAML profile of the evaluation storage")
    command.add_argument(
        "--allow-modal", action="store_true", help="Authorize reading evaluations on Modal"
    )
    help_text = "Approve one more attempt of a step, and resume its local run"
    command = commands.add_parser("retry", help=help_text, description=help_text)
    command.add_argument("--json", action="store_true", help="Print JSON also at a terminal")
    command.add_argument("run", help="Saved run ID")
    command.add_argument("step", help="Step to run again")
    command.add_argument(
        "--workspace", default=".forge", help="Workspace directory (default: .forge)"
    )
    command.add_argument(
        "--pipeline", help="Path to the YAML pipeline (default: the file that the run started from)"
    )
    command.add_argument(
        "--yes",
        action="store_true",
        help=(
            "Repeat the step without a question if it finished and its files are not usable, "
            "or if Forge cannot find its job at the provider"
        ),
    )
    command.add_argument(
        "--checkpoint",
        metavar="PATH",
        help=(
            "Folder of the checkpoint to resume from, in the file location of the step (default: "
            "the newest good one)"
        ),
    )
    command.add_argument(
        "--profile", metavar="FILE", help="YAML profile (default: the file of the first start)"
    )
    command.add_argument(
        "--allow-modal", action="store_true", help="Authorize steps on Modal, which cost money"
    )
    help_text = "Cancel a run and wait until it has ended"
    command = commands.add_parser("cancel", help=help_text, description=help_text)
    command.add_argument("run", help="Saved run ID")
    command.add_argument(
        "--workspace", default=".forge", help="Workspace directory (default: .forge)"
    )
    add_prune_command(commands.add_parser)
    arguments = parser.parse_args(argv)
    if arguments.command is None:
        parser.print_help(file=sys.stderr)
        return 2
    color = getattr(arguments, "color", None)
    output = Terminal(sys.stdout, color)
    errors = Terminal(sys.stderr, color)
    try:
        return _dispatch(arguments, output, errors, force_exit)
    except Exception as error:  # noqa: BLE001 - the CLI owns the failure report
        return _unexpected_error(error, errors)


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
    if arguments.command in {
        "runs",
        "show",
        "status",
        "logs",
        "explain",
        "compare",
        "release",
        "releases",
        "prune",
    }:
        status = 0
        try:
            if arguments.command == "releases":
                status = _list_releases(arguments, output, errors)
            elif arguments.command == "prune":
                status = run_prune(arguments, output)
            else:
                _inspect(arguments, output)
            sys.stdout.flush()
        except BrokenPipeError:
            # A reader such as head has what it needs. Python flushes stdout again at exit.
            os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
            release = arguments.command in {"release", "releases"}
            _error_line(errors, f"forge: {error}", release=release)
            _debug_error(error, release=release)
            return 1
        except Exception as error:
            if arguments.command in {"release", "releases"}:
                return _unexpected_error(error, errors, release=True)
            raise
        return status
    exit_code = 0
    workspace = ".forge" if arguments.workspace is None else arguments.workspace
    profile_path: Path | None = None
    pipeline_path: Path | None = None
    progress = RunProgress(errors)
    diagnostics = RunDiagnostics(
        progress.waiting, on_event=progress.event, log=progress.message, step_log=progress.step_log
    )
    run_result: PipelineResult | None = None
    try:
        profile_path = _profile_path(arguments)
        profile: ModalProfile | None = None if profile_path is None else load_profile(profile_path)
        pipeline_path = Path(
            arguments.pipeline or _saved_pipeline(workspace, arguments.run)
        ).absolute()
        with contextlib.redirect_stdout(sys.stderr):
            pipeline = _load(pipeline_path, profile_path, diagnostics)
            if arguments.allow_modal and profile_path is None:
                raise ValueError("--allow-modal requires --profile FILE")
            if arguments.command == "plan":
                if arguments.workspace is not None:
                    plan, runner = pipeline._compile_local_plan(workspace, profile=profile)
                    preview = preview_reuse(plan, runner)
                else:
                    plan = pipeline.plan(workspace=workspace, profile=profile)
                    preview = None
                _show_code_notes(plan)
                _show_compute(plan)
                result = {"plan_key": plan.key, "run_id": plan.default_run_id, **plan.snapshot}
                if preview is not None:
                    result["reuse_preview"] = {
                        name: step.model_dump(mode="json") for name, step in preview.items()
                    }
            else:
                if arguments.command == "retry":
                    run_result = _retry(
                        pipeline,
                        pipeline_path,
                        arguments,
                        profile_path,
                        confirmed=arguments.yes,
                        diagnostics=diagnostics,
                    )
                else:
                    run_result = pipeline.run(
                        workspace=workspace,
                        run_id=arguments.run_id,
                        resume=arguments.resume,
                        profile=profile,
                    )
                result = run_result.as_dict()
                if run_result.status == "cancelled":
                    exit_code = 3
        progress.close()
        if run_result is not None and output.interactive and not arguments.json:
            show_run_result(
                output, run_result, last_steps=diagnostics.last_steps, workspace=workspace
            )
        else:
            print(json.dumps(result, sort_keys=True, allow_nan=False))
        return exit_code
    except KeyboardInterrupt:
        try:
            # Another Ctrl-C can stop these reports. The resume command matters more.
            with contextlib.suppress(KeyboardInterrupt, OSError):
                progress.close()
                if pipeline_path is not None:
                    _show_step_errors(diagnostics, workspace, pipeline_path, profile_path, errors)
            with contextlib.suppress(OSError):
                _show_interruption(diagnostics.interruption, pipeline_path, profile_path)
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
                _show_step_errors(diagnostics, workspace, pipeline_path, profile_path, errors)
            if any(error is reported for reported, _ in diagnostics.failures()):
                return 1
            if isinstance(error, Exception):
                message = str(error) if expected else exception_message(error)
                user_error = _user_error(error, pipeline_path.parent, message)
        if not expected and not user_error:
            raise
        with contextlib.suppress(OSError):
            for line in user_error or (f"forge: {error}",):
                _error_line(errors, line)
            if isinstance(error, ApprovalNeeded):
                print(
                    "forge: If it is safe to run the step again, approve one more attempt with: "
                    f"{_retry_command(error, workspace, profile_path)}",
                    file=sys.stderr,
                )
            _debug_error(error)
        return 1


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
        if not info.worker:
            for line in _user_frames(item, base_dir, inventory):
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
            show_command = shlex.join(["forge", "show", info.run_id, *options])
            _error_command(errors, show_command)
            step = run.steps.get(info.step) if run is not None else None
            if (
                run is not None
                and run.status == "failed"
                and step is not None
                and step.status == "failed"
            ):
                retry = [
                    "forge",
                    "retry",
                    info.run_id,
                    info.step,
                    *options,
                    *_profile_options(profile),
                ]
                _error_command(errors, shlex.join(retry))
                errors.write("  Changed the code? Start a new run instead")
        _debug_error(item)


def _error_command(errors: Terminal, command: str) -> None:
    command = clean_text(command)
    errors.write("  " + errors.paint(errors.mark(command, CYAN).text, CYAN))


def _show_interruption(
    interruption: LocalRunInterruption | None, pipeline: Path | None, profile: Path | None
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
            f"{clean_text(', '.join(interruption.remote_steps))}. The command above follows them "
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


def main(
    argv: Sequence[str] | None = None, *, force_exit: Callable[[int], NoReturn] | None = None
) -> int:
    # Python has no stream object for a descriptor that the caller closed (`2>&-`).
    if sys.stdout is None:
        sys.stdout = open(os.devnull, "w", encoding="utf-8")
    if sys.stderr is None:
        sys.stderr = open(os.devnull, "w", encoding="utf-8")
    try:
        return _main(argv, force_exit)
    except KeyboardInterrupt:
        print("forge: Interrupted", file=sys.stderr)
        return 130
    except Exception as error:  # noqa: BLE001 - report unexpected failures at the CLI boundary
        return _unexpected_error(error, Terminal(sys.stderr))


if __name__ == "__main__":
    raise SystemExit(main(force_exit=os._exit))
