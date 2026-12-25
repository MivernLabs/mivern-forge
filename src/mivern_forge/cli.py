"""Standalone Forge command-line entry point."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import shlex
import sqlite3
import sys
from collections.abc import Iterator, Sequence
from pathlib import Path

from pydantic import JsonValue

from mivern_forge.adapters.hub_publish import PUBLIC_HUB
from mivern_forge.comparison import RunComparison
from mivern_forge.compute.profile import ModalProfile, load_profile
from mivern_forge.config import _DocumentPipeline, load_pipeline
from mivern_forge.explanation import StepExplanation, explain_step
from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.authoring import Pipeline, PipelineResult
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.planning import CompiledPlan, PlannedStep, step_reference
from mivern_forge.pipeline.provenance import ProvenanceDetails, read_provenance
from mivern_forge.pipeline.runner import (
    ApprovalNeeded,
    ConfirmationNeeded,
    LocalRunInterruption,
    LocalRunner,
)
from mivern_forge.pipeline.state import PlanChanged
from mivern_forge.preview import preview_reuse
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
from mivern_forge.workspace import RunRecord, Workspace


def _show_provenance(details: ProvenanceDetails) -> None:
    print(f"Python    {details.python_version or '-'}")
    if details.git is not None:
        commit = (details.git.commit or "no commit")[:12]
        edits = " with uncommitted changes" if details.git.dirty else ""
        print(f"Git       {details.git.branch or 'detached'} {commit}{edits}")
    if details.lockfile is not None:
        print(f"Lockfile  {details.lockfile.path}")
    if details.snapshot is not None:
        print(f"Code      {details.snapshot.path}")
        for path in details.snapshot.missing:
            print(f"  not in it  {path}")
    for problem in details.problems:
        print(f"Not recorded  {problem}")


def _show_location(location: dict[str, JsonValue]) -> str:
    details = (f"{name} {value}" for name, value in location.items() if name != "kind" and value)
    return f"{location['kind']} ({', '.join(details)})"


def _resumed_from(receipt: dict[str, JsonValue] | None, store: str | None) -> str | None:
    """Name the checkpoint that an accepted result resumed from, if there was one."""
    match (receipt or {}).get("resumed_from"):
        case {"path": str(path), "location": {"kind": str(kind), "identity_json": dict(identity)}}:
            if kind == "local":
                return str(Path(store or "", path))
            return f"{path} in {_show_location({'kind': kind, **identity})}"
        case _:
            return None


def _show_run(run: RunRecord) -> None:
    print(f"{run.run_id}  {run.pipeline or '-'}  {run.status}")
    print(f"Plan key  {run.plan_key}")
    print(f"Updated   {run.updated_at}")
    for kind, path in (run.source or {}).items():
        print(f"{kind.title()}  {path}")
    details = read_provenance(run.details)
    if details is not None:
        _show_provenance(details)
    elif run.details:
        print("Details   not readable by this Forge version. Use --json to see them.")
    for name, step in run.steps.items():
        print(f"  {name}  {step.status}")
        if step.result:
            for port, ref in step.result.outputs.items():
                path = str(Path(step.result.store or "", ref.path))
                if step.result.location:
                    path = f"{ref.path} in {_show_location(step.result.location)}"
                print(f"    {port}  {path}")
            if checkpoint := _resumed_from(step.result.receipt, step.result.store):
                print(f"    resumed from  {checkpoint}")
        for attempt in step.attempts:
            kind = f"  {attempt.outcome_class}" if attempt.outcome_class else ""
            print(f"    {attempt.attempt_id}  {attempt.status}{kind}")
            if attempt.location:
                print(
                    f"      runs at {attempt.adapter}, files in {_show_location(attempt.location)}"
                )
                for entry in attempt.provider_ids or ():
                    print(f"      {entry['kind']}  {entry['id']}")
                if attempt.observed:
                    seen = attempt.observed
                    print(f"      last seen {seen['status']} at {seen['time']}")
            if attempt.log_path:
                print(f"      log  {attempt.log_path}")
            if attempt.error:
                print(f"      {attempt.error}")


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


def _list_releases(arguments: argparse.Namespace) -> int:
    damaged = False

    def report(error: ValueError) -> None:
        nonlocal damaged
        damaged = True
        print(show_release_value(f"forge: {error}"), file=sys.stderr)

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


def _publish(arguments: argparse.Namespace) -> int:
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
                f"Override recorded for finding {override.finding_id[:12]} at {arguments.to}, "
                f"{visibility}."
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
        print(f"Published {receipt.repo_id} at {receipt.revision}  ({receipt.visibility})")
        verified = file_count(len(receipt.files))
        print(f"Receipt   publish {receipt.publish_id[:12]}, verified {verified}")
    except KeyboardInterrupt:
        log("Interrupted. Run the same command again to go on")
        return 130
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        log(str(error))
        return 1
    return 0


def _inspect(arguments: argparse.Namespace) -> None:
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
        events = workspace.logs(
            arguments.run, step=arguments.step, after=arguments.after, limit=arguments.limit
        )
        if not arguments.json:
            for event in events:
                print(
                    f"{event.sequence}\t{event.created_at}\t{event.step or '-'}\t"
                    f"{event.event}\t{event.detail}"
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
                _show_run(run)
                return
            result = run.model_dump(mode="json")
        else:
            steps = {name: step.status for name, step in run.steps.items()}
            if not arguments.json:
                print(f"{run.run_id}  {run.status}")
                for name, status in steps.items():
                    print(f"  {name}  {status}")
                return
            result = {"run_id": run.run_id, "status": run.status, "steps": steps}
    print(json.dumps(result, sort_keys=True, allow_nan=False))


def _cancel(workspace: str, run_id: str) -> int:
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
        print(f"forge: {error}", file=sys.stderr)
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


def _load(path: Path, profile_path: Path | None) -> Pipeline:
    pipeline = load_pipeline(path)
    if profile_path is not None and isinstance(pipeline, _DocumentPipeline):
        # A later retry finds the profile here.
        pipeline._source = {**(pipeline._source or {}), "profile": str(profile_path)}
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
        if not sys.stdin.isatty():
            raise ValueError(f"{error}. Add --yes to confirm it") from error
        print(f"forge: {error}.", file=sys.stderr)
        print("Run the step again? [y/N] ", end="", file=sys.stderr, flush=True)
        if sys.stdin.readline().strip().lower() not in {"y", "yes"}:
            raise ValueError("Nothing was started") from error
    # The file and the state can be different after the wait, so this checks everything again.
    return _retry(_load(path, profile_path), path, arguments, profile_path, confirmed=True)


def _profile_options(profile_path: Path | None) -> list[str]:
    return [] if profile_path is None else ["--profile", str(profile_path), "--allow-modal"]


def _retry_command(refused: ApprovalNeeded, workspace: str, profile_path: Path | None) -> str:
    options = [] if workspace == ".forge" else ["--workspace", workspace]
    options += _profile_options(profile_path)
    return shlex.join(["forge", "retry", refused.run_id, refused.step, *options])


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="forge", description="Plan, run and inspect Forge pipelines"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "plan"):
        command = commands.add_parser(name)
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
            command.add_argument("--run-id")
            command.add_argument("--resume", action="store_true")
    for name in ("runs", "show", "status", "logs", "explain"):
        command = commands.add_parser(name)
        command.add_argument("--workspace", default=".forge")
        command.add_argument("--json", action="store_true")
        if name == "runs":
            command.add_argument("--limit", type=int, default=50)
            command.add_argument("--before", metavar="RUN")
            command.add_argument("--pipeline")
            command.add_argument("--status")
        else:
            command.add_argument("run")
        if name == "logs":
            command.add_argument("--step")
            command.add_argument("--after", type=int, default=0, metavar="SEQUENCE")
            command.add_argument("--limit", type=int, default=100)
        if name == "explain":
            command.add_argument("step")
            command.add_argument("--against", metavar="RUN")
    command = commands.add_parser("release", help="Build a local release bundle from a saved run")
    command.add_argument("run")
    command.add_argument("--workspace", default=".forge")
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
    command = commands.add_parser(
        "publish", help="Preview a publish of a release to the Hub, or confirm it with its code"
    )
    command.add_argument("release", help="Release ID, or the start of it")
    command.add_argument("--to", required=True, metavar="OWNER/NAME", help="Hub repository")
    command.add_argument("--workspace", default=".forge")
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
    command = commands.add_parser(
        "releases", help="List saved release bundles with their publishes"
    )
    command.add_argument("--workspace", default=".forge")
    command.add_argument("--json", action="store_true")
    command = commands.add_parser("compare", help="Compare evaluations from two saved runs")
    command.add_argument("run_a")
    command.add_argument("run_b")
    command.add_argument("--workspace", default=".forge")
    command.add_argument("--step", help="Compare only this evaluation step")
    command.add_argument("--json", action="store_true")
    command.add_argument("--profile", metavar="FILE", help="YAML profile of the evaluation storage")
    command.add_argument(
        "--allow-modal", action="store_true", help="Authorize reading evaluations on Modal"
    )
    command = commands.add_parser(
        "retry", help="Approve one more attempt of a step, and resume its local run"
    )
    command.add_argument("run")
    command.add_argument("step")
    command.add_argument("--workspace", default=".forge")
    command.add_argument(
        "--pipeline", help="Path to the YAML pipeline (default: the file that the run started from)"
    )
    command.add_argument(
        "--yes",
        action="store_true",
        help="Repeat the step without a question if it finished and its files are not usable",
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
    command = commands.add_parser("cancel", help="Cancel a run and wait until it has ended")
    command.add_argument("run")
    command.add_argument("--workspace", default=".forge")
    arguments = parser.parse_args(argv)
    if arguments.command == "cancel":
        return _cancel(arguments.workspace, arguments.run)
    if arguments.command == "publish":
        return _publish(arguments)
    if arguments.command in {
        "runs",
        "show",
        "status",
        "logs",
        "explain",
        "compare",
        "release",
        "releases",
    }:
        status = 0
        try:
            if arguments.command == "releases":
                status = _list_releases(arguments)
            else:
                _inspect(arguments)
            sys.stdout.flush()
        except BrokenPipeError:
            # A reader such as head has what it needs. Python flushes stdout again at exit.
            os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
            message = f"forge: {error}"
            if arguments.command in {"release", "releases"}:
                print(show_release_value(message), file=sys.stderr)
            else:
                print(message, file=sys.stderr)
            return 1
        return status
    exit_code = 0
    workspace = ".forge" if arguments.workspace is None else arguments.workspace
    profile_path: Path | None = None
    try:
        profile_path = _profile_path(arguments)
        profile: ModalProfile | None = None if profile_path is None else load_profile(profile_path)
        pipeline_path = Path(
            arguments.pipeline or _saved_pipeline(workspace, arguments.run)
        ).absolute()
        with contextlib.redirect_stdout(sys.stderr):
            pipeline = _load(pipeline_path, profile_path)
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
                        pipeline, pipeline_path, arguments, profile_path, confirmed=arguments.yes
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
        print(json.dumps(result, sort_keys=True, allow_nan=False))
        return exit_code
    except KeyboardInterrupt as error:
        if arguments.command == "plan":
            raise
        interruption = getattr(error, "forge_run", None)
        if isinstance(interruption, LocalRunInterruption):
            resume_command = shlex.join(
                [
                    "forge",
                    "run",
                    str(pipeline_path),
                    "--workspace",
                    str(interruption.workspace),
                    "--run-id",
                    interruption.run_id,
                    "--resume",
                    *_profile_options(profile_path),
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
                    f"{', '.join(interruption.remote_steps)}. The command above follows them "
                    f"again. To stop them:\n{cancel_command}",
                    file=sys.stderr,
                )
            if interruption.non_replay_safe_steps:
                steps = ", ".join(interruption.non_replay_safe_steps)
                print(
                    f"forge: Resume will refuse to replay non-replay-safe steps without verified "
                    f"outputs or checkpoints ({steps}). forge retry approves one more attempt of "
                    "a step.",
                    file=sys.stderr,
                )
            elif interruption.non_replay_safe_steps is None:
                print(
                    "forge: Could not check whether interrupted steps allow replay.",
                    file=sys.stderr,
                )
        else:
            print("forge: Interrupted", file=sys.stderr)
        return 130
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        print(f"forge: {error}", file=sys.stderr)
        if isinstance(error, ApprovalNeeded):
            print(
                "forge: If it is safe to run the step again, approve one more attempt with: "
                f"{_retry_command(error, workspace, profile_path)}",
                file=sys.stderr,
            )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
