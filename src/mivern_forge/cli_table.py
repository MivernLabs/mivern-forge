"""Arguments shared by the parser, help pages and shell completion."""

from __future__ import annotations

from typing import Literal, NamedTuple

Value = Literal["file", "directory", "run", "step", "release"]

WORKSPACE_DIR = ".forge"
RUN_STATUSES = (
    "cancelled",
    "cancelling",
    "failed",
    "interrupted",
    "invalid",
    "pending",
    "running",
    "succeeded",
)
SHELLS = ("bash", "zsh", "fish")
# These options allow costs, deletions or public files. Forge never guesses them.
APPROVALS = frozenset({"--allow-modal", "--confirm", "--override", "--public", "--yes"})


class Argument(NamedTuple):
    name: str
    description: str
    metavar: str | None = None
    alias: str | None = None
    value: Value | None = None
    action: str = "store"
    dest: str | None = None
    default: str | int | None = None
    choices: tuple[str, ...] = ()
    type: type[int] | None = None
    required: bool = False
    # An operand that can be left out, or be given several times.
    repeated: bool = False

    @property
    def flags(self) -> tuple[str, ...]:
        return (self.name,) if self.alias is None else (self.alias, self.name)

    @property
    def takes_value(self) -> bool:
        return self.action in {"store", "append"}

    @property
    def label(self) -> str:
        if not self.name.startswith("-"):
            label = f"<{self.metavar or self.name}>"
            return f"[{label} ...]" if self.repeated else label
        label = ", ".join(self.flags)
        return f"{label} {self.metavar}" if self.metavar else label


class Command(NamedTuple):
    group: str
    description: str
    examples: tuple[str, ...]
    operands: tuple[Argument, ...] = ()
    options: tuple[Argument, ...] = ()
    modal: tuple[Argument, ...] = ()
    exclusive: tuple[tuple[Argument, Argument], ...] = ()
    can_cancel: bool = False

    @property
    def flags(self) -> tuple[Argument, ...]:
        return (*self.options, *self.modal, *GENERAL)


HELP = Argument("--help", "Show the help of Forge or of one command", alias="-h", action="help")
VERSION = Argument("--version", "Show the version", alias="-V", action="version")
GENERAL = (
    HELP,
    Argument("--no-input", "Never ask a question", action="store_true"),
    Argument("--color", "Use color, also for error messages in a pipe", action="store_true"),
    Argument(
        "--no-color",
        "Use no color",
        dest="color",
        action="store_false",
    ),
)
ROOT_FLAGS = (HELP, VERSION, *GENERAL[1:])
PIPELINE = Argument("pipeline", "Pipeline file, for example pipeline.yaml", value="file")
RUN = Argument("run", "Saved run ID", value="run")
WORKSPACE = Argument(
    "--workspace", "Folder with the saved runs", "DIR", value="directory", default=WORKSPACE_DIR
)
JSON = Argument("--json", "Print the result as JSON, also at a terminal", action="store_true")
PROFILE = Argument(
    "--profile", "Profile that says where steps with a compute request run", "FILE", value="file"
)
READ_PROFILE = PROFILE._replace(description="YAML profile of the remote artifact store")
REMOTE_READ = Argument("--allow-modal", "Allow reads from Modal", action="store_true")
MODAL = (
    PROFILE,
    Argument("--allow-modal", "Allow steps on Modal. They cost money", action="store_true"),
)
RETRY_PROFILE = PROFILE._replace(description="YAML profile (default: the file of the first start)")

MODEL = Argument("--model", "Step with the model to release", "STEP", value="step", required=True)
DATASET = Argument(
    "--dataset", "Step with the dataset to release", "STEP", value="step", required=True
)
INCLUDE = Argument(
    "--include", "Keep files that match GLOB. Repeat for more patterns", "GLOB", action="append"
)
CARD_ONLY = Argument(
    "--card-only", "Build a bundle with just the card. Not with --include", action="store_true"
)


COMMANDS = {
    "plan": Command(
        "Run",
        "Check a pipeline file and show what it would do",
        ("forge plan pipeline.yaml", "forge plan pipeline.yaml --workspace .forge"),
        (PIPELINE,),
        (
            WORKSPACE._replace(
                description="Preview reuse in this folder. Without it, show the plan only",
                default=None,
            ),
        ),
        (
            PROFILE,
            Argument(
                "--allow-modal",
                "Accepted with --profile, as in forge run. A plan starts no step",
                action="store_true",
            ),
        ),
    ),
    "run": Command(
        "Run",
        "Run a pipeline, and reuse the results that still match",
        (
            "forge run pipeline.yaml --run-id first",
            "forge run pipeline.yaml --run-id first --resume",
            "forge run pipeline.yaml --profile modal.yaml --allow-modal",
        ),
        (PIPELINE,),
        (
            Argument("--run-id", "Name of the run. Default: an ID based on the plan", "ID"),
            Argument(
                "--resume",
                "Go on with a run that stopped. Use --run-id for an ID you set",
                action="store_true",
            ),
            WORKSPACE,
            JSON,
        ),
        MODAL,
        can_cancel=True,
    ),
    "retry": Command(
        "Run",
        "Approve one more attempt of a step, and continue its run",
        ("forge retry first train",),
        (RUN, Argument("step", "Step to run again", value="step")),
        (
            WORKSPACE,
            JSON,
            Argument(
                "--pipeline",
                "YAML pipeline (default: the file the run started from)",
                "FILE",
                value="file",
            ),
            Argument(
                "--yes",
                "Repeat without a question if Forge cannot use the step's files or cannot find "
                "its job at the provider",
                action="store_true",
            ),
            Argument(
                "--checkpoint",
                "Folder of the checkpoint in the step's store (default: newest good one)",
                "PATH",
            ),
        ),
        (RETRY_PROFILE, MODAL[1]),
        can_cancel=True,
    ),
    "cancel": Command(
        "Run",
        "Stop a run and wait until it has ended",
        ("forge cancel first",),
        (RUN,),
        (WORKSPACE,),
    ),
    "runs": Command(
        "Look",
        "List the saved runs",
        ("forge runs --status succeeded",),
        options=(
            WORKSPACE,
            JSON,
            Argument("--limit", "Maximum runs to list", "LIMIT", type=int, default=50),
            Argument("--before", "List runs registered before this run", "RUN", value="run"),
            Argument("--pipeline", "List only runs of this pipeline", "NAME"),
            Argument("--status", "List only runs in this state", "STATUS", choices=RUN_STATUSES),
        ),
    ),
    "show": Command(
        "Look",
        "Show one run with its steps, attempts and files",
        ("forge show first --all",),
        (RUN,),
        (
            WORKSPACE,
            JSON,
            Argument(
                "--all",
                "Show every attempt, output path, plan key and recorded source detail",
                action="store_true",
            ),
        ),
    ),
    "status": Command(
        "Look",
        "Show the state of each step of a run",
        ("forge status first",),
        (RUN,),
        (WORKSPACE, JSON),
    ),
    "logs": Command(
        "Look",
        "Show the events of a run, or what a step printed",
        ("forge logs first --follow", "forge logs first --step train --output --follow"),
        (RUN,),
        (
            WORKSPACE,
            JSON,
            Argument("--step", "Select one step", "STEP", value="step"),
            Argument(
                "--output",
                "Show what the newest attempt printed. Needs --step",
                action="store_true",
            ),
            Argument(
                "--follow", "Keep watching until the run or attempt ends", action="store_true"
            ),
            Argument("--after", "Start after this event sequence number", "SEQUENCE", type=int),
            Argument("--limit", "Maximum events to list. Default: 100", "LIMIT", type=int),
        ),
        (READ_PROFILE, REMOTE_READ),
    ),
    "explain": Command(
        "Look",
        "Say why a step ran or was reused",
        ("forge explain second train --against first",),
        (RUN, Argument("step", "Step to explain", value="step")),
        (
            WORKSPACE,
            JSON,
            Argument("--against", "Compare with this earlier run", "RUN", value="run"),
        ),
    ),
    "compare": Command(
        "Look",
        "Compare the scores of two runs",
        ("forge compare first second --step evaluate",),
        (
            Argument("run_a", "First run ID", value="run"),
            Argument("run_b", "Second run ID", value="run"),
        ),
        (
            WORKSPACE,
            JSON,
            Argument("--step", "Compare only this evaluation step", "STEP", value="step"),
        ),
        (READ_PROFILE, REMOTE_READ),
    ),
    "release": Command(
        "Release",
        "Build a release of a model or a dataset from a run",
        ("forge release first --model train --card README.md",),
        (RUN,),
        (
            MODEL,
            DATASET,
            Argument("--evaluation", "Step with scores for the model", "STEP", value="step"),
            Argument(
                "--card", "Markdown card for the release", "FILE", value="file", required=True
            ),
            INCLUDE,
            CARD_ONLY,
            WORKSPACE,
        ),
        (READ_PROFILE, REMOTE_READ),
        ((MODEL, DATASET), (INCLUDE, CARD_ONLY)),
    ),
    "releases": Command(
        "Release",
        "List the releases",
        ("forge releases --json",),
        options=(WORKSPACE, JSON),
    ),
    "publish": Command(
        "Release",
        "Preview a release, then send it to the Hugging Face Hub",
        ("forge publish RELEASE --to acme/support",),
        (Argument("release", "Release ID, or the start of it", value="release"),),
        (
            Argument("--to", "Hub repository", "OWNER/NAME", required=True),
            WORKSPACE,
            Argument("--confirm", "Send exactly what the preview with this code showed", "CODE"),
            Argument("--public", "Allow a repository that is public already", action="store_true"),
            Argument(
                "--files", "List the files that the publish adds and replaces", action="store_true"
            ),
            Argument("--override", "Accept one finding for this repository", "FINDING"),
            Argument("--reason", "Why the finding is acceptable", "TEXT"),
        ),
    ),
    "prune": Command(
        "Clean up",
        "List or delete the checkpoints and copies that nothing needs",
        ("forge prune", "forge prune first --profile modal.yaml --allow-modal"),
        (
            Argument(
                "runs",
                "Look only at these runs. Default: every run",
                "run",
                value="run",
                repeated=True,
            ),
        ),
        (
            WORKSPACE,
            JSON,
            Argument("--confirm", "Delete exactly what the preview with this code showed", "CODE"),
        ),
        (
            READ_PROFILE._replace(
                description="YAML profile of the Volume with checkpoints of the runs"
            ),
            Argument(
                "--allow-modal",
                "Allow reads from Modal, and with --confirm the deletion there",
                action="store_true",
            ),
        ),
    ),
    "completion": Command(
        "Shell",
        "Print the completion script for bash, zsh or fish",
        ("forge completion bash",),
        (Argument("shell", "Shell to generate a script for", choices=SHELLS),),
    ),
}
