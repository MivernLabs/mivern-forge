"""Terminal views of saved runs, comparisons and releases."""

from __future__ import annotations

import shlex
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence

from pydantic import JsonValue

from mivern_forge.cli_logs import write_log_commands
from mivern_forge.comparison import CarriedInto, RunComparison, ScoreComparison
from mivern_forge.compute.provider_rules import find_location_rules
from mivern_forge.pipeline.artifacts import ordered_bytes
from mivern_forge.pipeline.parts import shown_value, step_names
from mivern_forge.pipeline.provenance import read_provenance
from mivern_forge.publishing import PublishRecord
from mivern_forge.ranking import RankedEntry, RankingCarry, RunRanking
from mivern_forge.release import ReleaseBundle, show_release_value
from mivern_forge.terminal import (
    BOLD,
    CYAN,
    DIM,
    GREEN,
    YELLOW,
    Cell,
    Terminal,
    duration,
)
from mivern_forge.text import clean_text, counted, visible_text
from mivern_forge.tracked_files import TrackedFile, TrackedFileChange
from mivern_forge.workspace import (
    AttemptRecord,
    CarriedPartsRecord,
    RunRecord,
    RunSummary,
    StepRecord,
)

# The states of an attempt that has not ended.
_OPEN = {"running", "cancelling", "unknown", "unresolved"}


def show_runs(terminal: Terminal, runs: Sequence[RunSummary]) -> None:
    terminal.table(
        ("RUN ID", "PIPELINE", "STATUS", "STARTED", "UPDATED"),
        [
            (
                Cell(run.run_id),
                Cell(run.pipeline or "-"),
                terminal.state(run.status),
                Cell(terminal.stamp(run.created_at), DIM),
                Cell(terminal.stamp(run.updated_at), DIM),
            )
            for run in runs
        ],
        optional={3: 100},
    )


def describe_location(location: dict[str, JsonValue]) -> str:
    details = (f"{name} {value}" for name, value in location.items() if name != "kind" and value)
    return f"{location['kind']} ({', '.join(details)})"


def store_label(location: dict[str, JsonValue]) -> str:
    rules = find_location_rules(location.get("kind"))
    if rules is not None:
        if label := rules.display_label(location):
            return label
    return describe_location(location)


def gpu_label(nodes: object, gpus: int, device: object) -> str:
    """Return a text such as ``1 h100 GPU`` or ``2 nodes with 4 a10 GPUs each``."""
    label = f"{gpus} {device} GPU" if device else f"{gpus} GPU"
    if gpus > 1:
        label += "s"
    if isinstance(nodes, int) and nodes > 1:
        label = f"{nodes} nodes with {label} each"
    return label


def _where(
    step: StepRecord, attempt: AttemptRecord | None, shared: dict[str, JsonValue] | None
) -> str:
    location = attempt.location if attempt is not None else None
    if location is None and step.result is not None:
        location = step.result.location
    if not location and attempt is None and step.result is None:
        return ""
    if not location:
        return "this machine"
    rules = find_location_rules(location.get("kind"))
    if rules is None or (label := rules.display_label(location)) is None:
        return str(location["kind"])
    request = (attempt.request or {}) if attempt is not None else {}
    gpus = request.get("gpus_per_node")
    where = rules.provider.label if location == shared else label
    if isinstance(gpus, int) and gpus > 0:
        return f"{where}, {gpu_label(request.get('nodes'), gpus, request.get('device_type'))}"
    return f"{where}, CPU" if gpus == 0 else where


def _made(step: StepRecord) -> AttemptRecord | None:
    """Return the attempt that made the result, or the last one of a step without a result.

    A step can take the result of another run after its own attempt failed.
    """
    last = step.attempts[-1] if step.attempts else None
    return last if last and (step.status != "succeeded" or last.status == "succeeded") else None


def step_secret_names(step: StepRecord) -> str:
    """Name the Modal Secrets that a step or its parts got, each once."""
    # The attempt of a step with parts only collects their results.
    sources = (step,) if step.parts is None else step.parts.records.values()
    return secret_names(*(made for source in sources if (made := _made(source))))


def secret_names(*attempts: AttemptRecord) -> str:
    """Name the Modal Secrets that attempts got, each once. Forge knows no more about them."""
    names: dict[str, None] = {}
    for attempt in attempts:
        found = (attempt.request or {}).get("secrets")
        if isinstance(found, list):
            names.update(dict.fromkeys(map(str, found)))
    return ", ".join(names)


def parts_summary(step: StepRecord) -> str:
    """Count the parts of a step with ``each`` by status. Any other step has none."""
    if step.parts is None:
        return ""
    total = len(step.parts.values)
    counts = step.parts.counts()
    states = [f"{count} {status}" for status, count in counts.items()]
    return ", ".join(["1 part" if total == 1 else f"{total} parts", *states])


def carried_parts_text(carried: CarriedPartsRecord | None) -> str:
    """Say how many parts of a step with ``each`` have a carried result, if some do."""
    if carried is None:
        return ""
    return f"{counted(carried.taken, 'part')} carried from run {carried.run_id}"


def show_status(
    terminal: Terminal, run: RunRecord, *, waiting_for_images: Collection[str] = ()
) -> None:
    _run_heading(terminal, run)
    steps = run.steps_in_plan_order()

    def show_parts(index: int) -> None:
        if steps[index].name in waiting_for_images:
            terminal.paragraph("waiting for Modal image", indent="    ")
        if summary := parts_summary(steps[index]):
            terminal.paragraph(summary, indent="    ")

    terminal.table(
        ("STEP", "STATUS"),
        [(Cell(step.name), terminal.state(step.status)) for step in steps],
        indent="  ",
        after_row=show_parts,
    )


def _run_heading(terminal: Terminal, run: RunRecord) -> None:
    status = terminal.state(run.status)
    terminal.write(
        f"Run {terminal.paint(clean_text(run.run_id), BOLD)}  {terminal.paint(status.text, status.style)}"
    )


def show_run(terminal: Terminal, run: RunRecord, *, workspace: str) -> None:
    _run_heading(terminal, run)
    terminal.write(clean_text(f"Pipeline  {run.pipeline or '-'}"))
    started = terminal.stamp(run.created_at)
    updated = terminal.stamp(run.updated_at)
    times = f"Started   {started}, last change {updated}" if started else f"Updated   {updated}"
    terminal.write(terminal.paint(times, DIM))
    steps = run.steps_in_plan_order()
    executed = [
        item
        for step in steps
        for item in (step, *(step.parts.records.values() if step.parts is not None else ()))
    ]
    locations = [attempt.location for step in executed for attempt in step.attempts]
    locations.extend(step.result.location for step in executed if step.result is not None)
    remote = [location for location in locations if location]
    shared = remote[0] if remote and all(location == remote[0] for location in remote) else None
    if shared:
        terminal.write(terminal.paint(clean_text(f"Files     {store_label(shared)}"), DIM))
    details = read_provenance(run.details)
    if details is not None and details.git is not None:
        git = details.git
        commit = git.commit or "no commit"
        terminal.write(
            terminal.paint(clean_text(f"Git       {git.branch or 'detached'} {commit}"), DIM)
        )
        missing = len(details.snapshot.missing) if details.snapshot else 0
        notes = ["with uncommitted changes"] if git.dirty else []
        if missing:
            files = "1 file is" if missing == 1 else f"{missing} files are"
            notes.append(f"{files} not in the saved code")
        if notes:
            terminal.paragraph(", ".join(notes), indent=" " * 10, style=DIM)

    terminal.write()
    rows = []
    for step in steps:
        # The attempt of a step with parts only collects their results.
        last = step.attempts[-1] if step.attempts and step.parts is None else None
        made = _made(step) if step.parts is None else None
        elapsed = duration(made.created_at, made.ended_at) if made else ""
        rows.append(
            (
                Cell(step.name),
                terminal.state(step.status),
                Cell(elapsed, DIM),
                Cell(_where(step, made, shared) if step.parts is None else ""),
                Cell(last.attempt_id if last else "", DIM),
                Cell(str(len(step.attempts)) if last else ""),
            )
        )

    def show_origin(index: int) -> None:
        if (carried := run.carried(steps[index].name)) is not None:
            terminal.paragraph(f"carried from run {carried.run_id}", indent="    ")
        if parts := carried_parts_text(run.carried_parts(steps[index].name)):
            terminal.paragraph(parts, indent="    ")
        if summary := parts_summary(steps[index]):
            terminal.paragraph(summary, indent="    ")
        if secrets := step_secret_names(steps[index]):
            terminal.paragraph(f"Modal Secrets  {secrets}", indent="    ")

    terminal.table(
        ("STEP", "STATUS", "TIME", "WHERE", "LAST ATTEMPT", "TRIES"),
        rows,
        optional={2: 80, 3: 80, 4: 100, 5: 100},
        indent="  ",
        after_row=show_origin,
    )
    for step in steps:
        states = [attempt.status for attempt in step.attempts]
        if states and (step.status != "succeeded" or states != ["succeeded"]):
            _show_attempts(terminal, step, step.name, shared)
        for part in step.parts.unfinished() if step.parts is not None else ():
            assert step.parts is not None
            value = shown_value(step.parts.value(part.name))
            _show_attempts(terminal, part, f"{part.name}, value {value}", shared)

    # A run in one of these states has a Forge process that follows its jobs.
    if run.status not in {"running", "cancelling"}:
        detached = [
            step.name
            for step in executed
            if any(
                attempt.location and not attempt.ended_at and attempt.status in _OPEN
                for attempt in step.attempts
            )
        ]
        if detached:
            terminal.write()
            names = ", ".join(step_names(detached))
            terminal.paragraph(
                f"No Forge process follows this run. Provider jobs can go on and cost money for "
                f"these steps: {names}",
                style=YELLOW,
            )
    terminal.write()
    write_log_commands(terminal, run, workspace)
    options = [] if workspace == ".forge" else ["--workspace", workspace]
    command = shlex.join(["forge", "show", run.run_id, "--all", *options])
    hint = terminal.mark(clean_text(command), CYAN)
    terminal.write(terminal.paint(hint.text, hint.style))
    terminal.paragraph("Also shows result paths, keys and saved code.", indent="  ")


def _show_attempts(
    terminal: Terminal, step: StepRecord, title: str, shared: dict[str, JsonValue] | None
) -> None:
    terminal.write()
    count = len(step.attempts)
    terminal.paragraph(f"{title}, {count} attempt{'s' if count != 1 else ''}", style=BOLD)
    for attempt in step.attempts:
        _show_attempt(terminal, step, attempt, shared)


def _show_attempt(
    terminal: Terminal,
    step: StepRecord,
    attempt: AttemptRecord,
    shared: dict[str, JsonValue] | None,
) -> None:
    terminal.write("  " + terminal.paint(clean_text(attempt.attempt_id), DIM))
    status = attempt.status
    if status in _OPEN and not attempt.location and step.status == "interrupted":
        # A local attempt ends with the Forge process that ran it.
        status = step.status
    suffix = ""
    if elapsed := duration(attempt.created_at, attempt.ended_at):
        suffix = f" after {elapsed}"
    elif status in _OPEN:
        suffix = f" since {terminal.stamp(attempt.created_at)}"
    if attempt.outcome_class:
        suffix += f", {attempt.outcome_class}"
    if attempt.observed:
        seen = str(attempt.observed["status"])
        word = "" if seen == attempt.status else f" {seen}"
        suffix += f", last seen{word} {terminal.stamp(str(attempt.observed['time']))}"
    state = terminal.state(status)
    terminal.write(f"    {terminal.paint(state.text, state.style)}{clean_text(suffix)}")
    if attempt.error:
        terminal.write("    " + clean_text(attempt.error))
    if attempt.location and attempt.location != shared:
        location = clean_text(store_label(attempt.location))
        terminal.write("    " + terminal.paint(f"Files  {location}", DIM))
    if secrets := secret_names(attempt):
        terminal.write("    " + terminal.paint(clean_text(f"Modal Secrets  {secrets}"), DIM))
    # The process group and port of a local attempt matter only to Forge.
    for entry in (attempt.provider_ids or ()) if attempt.location else ():
        identifier = clean_text(f"{entry['kind']}  {entry['id']}")
        terminal.write("    " + terminal.paint(identifier, DIM))
    if attempt.log_path:
        terminal.write(f"    log  {terminal.paint(clean_text(attempt.log_path), DIM)}")


def _score(value: float) -> str:
    text = str(value)
    return text if len(text) <= 8 else f"{value:.6g}"


def taken_text(carry: CarriedInto | RankingCarry) -> str:
    """Name what a run took by a carry, which is a step or parts of it."""
    if carry.parts is None or carry.values is None:
        return carry.step
    return f"{carry.parts:,} of {counted(carry.values, 'part')} of {carry.step}"


def tracked_file_label(file: TrackedFile | None, *, length: int = 12) -> str:
    if file is None:
        return "(absent)"
    digest = file.sha256[:length]
    return f"{clean_text(file.path)} ({digest})" if file.path is not None else digest


def tracked_file_change_line(change: TrackedFileChange) -> str:
    before, after = change.before, change.after
    length = 12
    if before is not None and after is not None and before.sha256[:12] == after.sha256[:12]:
        length = 64
    return (
        f"{change.step}  {tracked_file_label(before, length=length)} to "
        f"{tracked_file_label(after, length=length)}"
    )


def show_comparison(terminal: Terminal, comparison: RunComparison) -> None:
    for item in comparison.carried:
        run = comparison.run_a if item.run == "a" else comparison.run_b
        terminal.paragraph(f"{run} took {taken_text(item)} from run {item.run_id}")
    if comparison.tracked_files:
        terminal.paragraph(f"Tracked files from {comparison.run_a} to {comparison.run_b}")
        for change in comparison.tracked_files:
            terminal.write(f"  {tracked_file_change_line(change)}")
    for step in comparison.steps:
        terminal.paragraph(step.step, style=BOLD)
        if step.code_changed:
            terminal.paragraph(
                f"Step code differs ({comparison.run_a} {step.code_sha256_a}, "
                f"{comparison.run_b} {step.code_sha256_b})",
                indent="  ",
            )
        rows = []
        for score in step.scores:
            values = [
                "missing"
                if item is None
                else "unmeasured"
                if item.value is None
                else _score(item.value)
                for item in (score.a, score.b)
            ]
            if score.better == "tie":
                verdict = Cell("tie")
            elif score.better is None:
                verdict = terminal.mark("no verdict", YELLOW)
            else:
                winner = comparison.run_a if score.better == "a" else comparison.run_b
                verdict = terminal.mark(f"{winner} is better", GREEN)
            difference = ""
            if score.difference is not None:
                difference = f"{score.difference:+.6g}" if score.difference else "0"
            rows.append(
                (
                    Cell(score.metric),
                    Cell(score.scope),
                    *(Cell(v) for v in values),
                    Cell(difference),
                    verdict,
                )
            )

        if any(score.reasons for score in step.scores):
            terminal.paragraph(f"A = {comparison.run_a}, B = {comparison.run_b}", indent="  ")

        def show_reasons(index: int, scores: Sequence[ScoreComparison] = step.scores) -> None:
            for reason in scores[index].reasons:
                terminal.paragraph(reason, indent="    ")

        terminal.table(
            ("METRIC", "SCOPE", comparison.run_a, comparison.run_b, "DIFFERENCE", "RESULT"),
            rows,
            indent="  ",
            after_row=show_reasons,
        )


def _ranking_input_column(
    entries: Sequence[RankedEntry], name: str, *, interactive: bool
) -> list[Cell]:
    values: list[tuple[str, str]] = []
    originals: dict[str, set[str]] = defaultdict(set)
    files = [entry.tracked_files[name] for entry in entries if name in entry.tracked_files]
    pins: dict[str, set[str]] = defaultdict(set)
    for tracked in files:
        if tracked.path is not None:
            pins[clean_text(tracked.path)].add(tracked.sha256)
    old_run = any(file.path is None for file in files)
    for entry in entries:
        file = entry.tracked_files.get(name)
        if file is not None:
            path = None if file.path is None else clean_text(file.path)
            full = tracked_file_label(file, length=64)
            if path is None or old_run or len(pins[path]) > 1:
                short = tracked_file_label(file)
            else:
                full = short = path
                if interactive and len(path) > 31:
                    short = f"{path[:14]}...{path[-14:]}"
        elif name not in entry.inputs:
            values.append(("-", "-"))
            continue
        else:
            value = entry.inputs[name]
            full = ordered_bytes(value).decode()
            short = shown_value(value, end=14) if interactive else full
        values.append((full, short))
        originals[short].add(full)
    return [Cell(full if len(originals.get(short, ())) > 1 else short) for full, short in values]


def show_ranking(terminal: Terminal, ranking: RunRanking) -> None:
    if not terminal.interactive and terminal.color:
        terminal = Terminal(terminal.stream, color=False)
    parts = len(ranking.run_ids) == 1
    if ranking.step is not None:
        terminal.paragraph(ranking.step, style=BOLD)
    if not parts:
        terminal.paragraph(f"Baseline: {ranking.run_ids[0]}")
    elif ranking.reference_part is not None:
        terminal.paragraph(f"Reference part: {ranking.reference_part}")
    # The parts of one run read the same tracked files, so a column would repeat one value.
    if parts and ranking.entries:
        for name, file in ranking.entries[0].tracked_files.items():
            if file.path is not None:
                terminal.write(f"Tracked file {name.rsplit('.', 1)[0]}  {clean_text(file.path)}")
    for notice in ranking.notices:
        terminal.paragraph(notice)

    tracked = (
        set() if parts else {name for entry in ranking.entries for name in entry.tracked_files}
    )
    inputs = sorted(tracked.union(*(entry.inputs for entry in ranking.entries)))
    selected = (ranking.metric, ranking.scope)
    keys = {(score.metric.name, score.scope) for entry in ranking.entries for score in entry.scores}
    scores = sorted(keys, key=lambda key: (key != selected, key))
    labels = [name.rsplit(".", 1)[0] + ".path" if name in tracked else name for name in inputs]
    headers = ["RANK", "PART" if parts else "RUN"]
    headers.extend(
        label if labels.count(label) == 1 else name
        for name, label in zip(inputs, labels, strict=True)
    )
    headers.extend(f"{metric} ({scope})" for metric, scope in scores)
    optional = {index: 1 + index for index in range(3 + len(inputs), len(headers))}

    input_columns = [
        _ranking_input_column(ranking.entries, name, interactive=terminal.interactive)
        for name in inputs
    ]
    rows = []
    for index, entry in enumerate(ranking.entries):
        label = str(entry.part) if entry.part is not None else entry.run_id
        row = [Cell(str(entry.rank) if entry.rank is not None else "-"), Cell(label)]
        row.extend(column[index] for column in input_columns)
        values = {(score.metric.name, score.scope): score.value for score in entry.scores}
        for key in scores:
            value = values.get(key)
            text = "missing"
            if key in values:
                text = (
                    "unmeasured"
                    if value is None
                    else _score(value)
                    if terminal.interactive
                    else str(value)
                )
            row.append(Cell(text))
        rows.append(row)

    def show_reasons(index: int) -> None:
        for reason in ranking.entries[index].reasons:
            terminal.paragraph(reason, indent="  ")

    terminal.table(
        headers,
        rows,
        optional=optional,
        after_row=show_reasons,
        fit=terminal.interactive,
        stack_optional=True,
    )
    for item in ranking.carried:
        terminal.paragraph(f"{item.run_id} took {taken_text(item)} from run {item.source_run_id}")
    changed: dict[tuple[str, str | None], list[RankedEntry]] = {}
    for entry in ranking.entries:
        if entry.code_changed:
            owner = "" if entry.part is not None else entry.run_id
            changed.setdefault((owner, entry.code_sha256), []).append(entry)
    for (label, code), entries in changed.items():
        if not label:
            label = f"part {entries[0].part}"
            if len(entries) > 1:
                label = f"{len(entries):,} of {len(ranking.entries):,} parts"
        terminal.paragraph(f"Step code differs for {label} ({code})")


def show_releases(
    terminal: Terminal,
    bundles: Sequence[ReleaseBundle],
    publishes: Mapping[str, Sequence[PublishRecord]],
) -> None:
    rows = [
        (
            Cell(bundle.id, DIM),
            Cell(bundle.body.type),
            Cell(release_text(bundle.body.source.run_id)),
            Cell(release_text(bundle.body.source.step)),
            Cell(str(len(bundle.body.findings))),
        )
        for bundle in bundles
    ]

    def show_publishes(index: int) -> None:
        for record in publishes.get(bundles[index].id, ()):
            place = f"{record.repo_type} {record.repo_id}, {record.visibility}"
            details = f" at {record.revision}" if record.revision else ""
            if record.error:
                details = f". {record.error}"
            publish_id = terminal.paint(release_text(record.publish_id), DIM)
            state = terminal.state(record.status)
            terminal.write(f"  publish {publish_id}  {terminal.paint(state.text, state.style)}")
            terminal.write("    " + release_text(place + details))

    terminal.table(
        ("RELEASE ID", "TYPE", "RUN ID", "STEP", "FINDINGS"), rows, after_row=show_publishes
    )


def release_text(text: str) -> str:
    """Clean text for a terminal, also from a secret that other characters split."""
    text = str(show_release_value(text))
    joined = visible_text(text)
    redacted = str(show_release_value(joined))
    return clean_text(text) if redacted == joined else redacted
