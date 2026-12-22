"""Standalone Forge command-line entry point."""

from __future__ import annotations

import argparse
import contextlib
import json
import shlex
import sys
from collections.abc import Sequence
from pathlib import Path

from mivern_forge.adapters.execution.configured_modal import ConfiguredModalExecutor
from mivern_forge.adapters.execution.local import LocalExecutor
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.runner import LocalRunInterruption


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="forge", description="Plan and run Forge pipelines")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "plan"):
        command = commands.add_parser(name)
        command.add_argument("pipeline", help="Path to a mivern.forge/v1 YAML pipeline")
        command.add_argument("--workspace", default=".forge")
        command.add_argument(
            "--allow-modal",
            action="store_true",
            help="Authorize hosted planning/execution for this exact built-in Modal profile and deadline",
        )
        if name == "run":
            command.add_argument("--run-id")
            command.add_argument("--resume", action="store_true")
    arguments = parser.parse_args(argv)
    exit_code = 0
    try:
        if arguments.command == "run":
            pipeline_path = Path(arguments.pipeline).absolute()
        with contextlib.redirect_stdout(sys.stderr):
            pipeline = load_pipeline(arguments.pipeline)
            if arguments.allow_modal:
                if not isinstance(pipeline.executor, ConfiguredModalExecutor):
                    raise ValueError("--allow-modal requires a built-in Modal profile")
                pipeline.executor.authorize_launch(
                    pipeline, run_id=arguments.run_id if arguments.command == "run" else None
                )
            if arguments.command == "plan":
                plan = pipeline.plan(workspace=arguments.workspace)
                run_id = plan.default_run_id
                if isinstance(pipeline.executor, ConfiguredModalExecutor):
                    if pipeline.executor.planned_run_id is None:
                        raise RuntimeError("Modal planning returned no owned logical run identity")
                    run_id = pipeline.executor.planned_run_id
                result = {"plan_key": plan.key, "run_id": run_id, **plan.snapshot}
            else:
                run_result = pipeline.run(
                    workspace=arguments.workspace,
                    run_id=arguments.run_id,
                    resume=arguments.resume,
                )
                result = run_result.as_dict()
                if run_result.status == "cancelled" and isinstance(
                    pipeline.executor, LocalExecutor
                ):
                    exit_code = 3
        print(json.dumps(result, sort_keys=True, allow_nan=False))
        return exit_code
    except KeyboardInterrupt as error:
        if arguments.command != "run":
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
                ]
            )
            print(f"forge: Run {interruption.run_id} interrupted. To resume:", file=sys.stderr)
            print(resume_command, file=sys.stderr)
            if interruption.non_replay_safe_steps:
                steps = ", ".join(interruption.non_replay_safe_steps)
                print(
                    f"forge: Resume will refuse to replay non-replay-safe steps without verified "
                    f"outputs or checkpoints ({steps}).",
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
    except (OSError, ValueError, RuntimeError) as error:
        print(f"forge: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
