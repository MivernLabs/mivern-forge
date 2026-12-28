"""Say what steps at a provider can cost, and check that the user allowed the provider."""

from __future__ import annotations

import argparse
from collections.abc import Collection, Iterator
from pathlib import Path

from mivern_forge.cli_help import given_approvals
from mivern_forge.compute.profile import ComputeProfile, load_profile
from mivern_forge.compute.provider_rules import MODAL_RULES, require_provider_rules
from mivern_forge.pipeline.parts import PartList, first_list
from mivern_forge.pipeline.planning import CompiledPlan


def missing_approval(
    arguments: argparse.Namespace, path: str | Path, profile: ComputeProfile, *, use: str
) -> str | None:
    """Return what to tell a user who did not allow the provider of a profile.

    ``use`` says what the command does there, such as ``steps run on``.
    """
    rules = require_provider_rules(profile.provider)
    if rules.approval_flag in given_approvals(arguments):
        return None
    cost = " and cost money" if use == "steps run on" else ""
    return (
        f"With the profile {path}, {use} {rules.label}{cost}. "
        f"Add {rules.approval_flag} to allow that"
    )


def check_plan_approval(arguments: argparse.Namespace, path: str, profile: ComputeProfile) -> None:
    """Planning accepts an optional approval for the provider in the profile."""
    expected = require_provider_rules(profile.provider).approval_flag
    for flag in given_approvals(arguments):
        if flag != expected:
            raise ValueError(f"{flag} does not match the profile {path}. Remove {flag}")


def approval_flag(path: Path) -> str:
    """Return the option that allows a profile, for a command that Forge shows."""
    try:
        return require_provider_rules(load_profile(path).provider).approval_flag
    except ValueError:  # The file can be gone since the start of the command.
        return MODAL_RULES.approval_flag


def cost_lines(plan: CompiledPlan, carried: Collection[str] = ()) -> Iterator[str]:
    """Say the most that each step of a plan can cost, if Forge knows the prices."""
    profile = plan.profile
    if profile is None:
        return
    rules = require_provider_rules(profile.provider)
    costs = rules.costs
    if costs is None:
        return
    found = False
    for step in plan.steps:
        if step.compute is None or step.carried is not None or step.name in carried:
            continue
        values: int | None = 1
        if step.spec.each is not None:
            _, _, source = first_list(plan.snapshot["steps"], step.name)
            # Equal values share one machine.
            values = len(PartList.of(source).positions) if isinstance(source, list) else None
        # A carry into an empty list has a count and no results.
        if step.carried_parts or step.parts_to_run is not None:
            values = step.parts_to_run
        if values == 0:
            continue
        found = True
        yield from costs.step(
            step.name,
            step.compute.request,
            profile,
            tries=1 + (rules.infrastructure_retries if step.operation.replay_safe else 0),
            values=values,
            carries=bool(step.carried_parts),
        )
    if found:
        yield costs.profile(profile)
