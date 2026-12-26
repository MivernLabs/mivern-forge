"""Pack a job for a rented machine: its bundle, its settings and the arguments that start it."""

from __future__ import annotations

import ast
import base64
import inspect
import io
import re
import zipfile
import zlib
from functools import cache

from pydantic import ConfigDict, Field

from mivern_forge.compute import vast_supervisor
from mivern_forge.compute.r2_access import WorkerAccess
from mivern_forge.compute.records import ComputeRecord, PositiveSeconds
from mivern_forge.compute.remote import RemoteJob

JOB_ENV = vast_supervisor.JOB


def bundle_path(execution_key: str) -> str:
    return f"attempts/{execution_key}/job.zip"


def error_path(execution_key: str) -> str:
    """Return the file that says why an attempt has no record. A later start replaces it."""
    return f"attempts/{execution_key}/error.json"


class SupervisorJob(ComputeRecord):
    """What the supervisor gets in FORGE_JOB. Both addresses carry a signature."""

    model_config = ConfigDict(hide_input_in_errors=True)

    bundle_url: str = Field(repr=False)
    bundle_sha256: str
    # Accepts one PUT request after another until the attempt cannot run any more.
    error_url: str = Field(repr=False)
    # In seconds since 1970, because the supervisor compares them with the clock of its machine.
    start_by: float
    deadline: float
    max_duration: PositiveSeconds
    fetch_seconds: PositiveSeconds = 300
    retry_seconds: PositiveSeconds = 5
    # The wrapper ends the step and saves its files within max_duration. What comes after it covers
    # the start of its Python and the seconds that it measures later than the supervisor.
    grace_seconds: PositiveSeconds = 120
    # After SIGTERM, the wrapper saves the newest checkpoint for up to 10 seconds, and its outcome.
    stop_seconds: PositiveSeconds = 30

    def encoded(self) -> str:
        return base64.b64encode(self.model_dump_json().encode()).decode()


class WorkerError(ComputeRecord):
    """The content of the error file."""

    instance: str
    message: str
    # The last lines that the worker printed as errors, without the keys of the job.
    output: str


def pack_bundle(job: RemoteJob, access: WorkerAccess) -> bytes:
    """Return the ZIP file with all that the worker needs. It holds the keys of the attempt."""
    files = {f"job/{name}": content for name, content in job.files.items()}
    files["task.json"] = job.task.encode()
    files["access.json"] = access.model_dump_json().encode()
    packed = io.BytesIO()
    with zipfile.ZipFile(packed, "w", zipfile.ZIP_DEFLATED) as bundle:
        for name, content in files.items():
            bundle.writestr(name, content)
    return packed.getvalue()


@cache
def supervisor_arguments() -> tuple[str, ...]:
    """Return the command that runs the supervisor, whose code is safe in double quotes of a shell."""
    code = base64.b64encode(zlib.compress(_supervisor_source().encode(), 9)).decode()
    return (
        "python3",
        "-c",
        f"import base64,zlib;exec(zlib.decompress(base64.b64decode('{code}')))",
    )


class _Shorter(ast.NodeTransformer):
    """Remove what does nothing at run time. An older Python also cannot read every annotation."""

    def visit_Module(self, node: ast.Module) -> ast.Module:
        self.generic_visit(node)
        start = node.body[-1]
        assert isinstance(start, ast.If)  # It asks whether this is the main program.
        node.body = [*node.body[1:-1], *start.body]
        return node

    def visit_FunctionDef(self, node: ast.FunctionDef) -> ast.FunctionDef:
        node.returns = None
        if ast.get_docstring(node) is not None:
            del node.body[0]
        self.generic_visit(node)
        return node

    def visit_ImportFrom(self, node: ast.ImportFrom) -> ast.ImportFrom | None:
        return None if node.module == "typing" else node

    def visit_arg(self, node: ast.arg) -> ast.arg:
        node.annotation = None
        return node

    def visit_AnnAssign(self, node: ast.AnnAssign) -> ast.Assign:
        assert node.value is not None
        return ast.Assign([node.target], node.value, lineno=node.lineno)

    def visit_Expr(self, node: ast.Expr) -> ast.Expr | ast.Pass:
        return ast.Pass() if isinstance(node.value, ast.Constant) else node


def _supervisor_source() -> str:
    code = ast.unparse(_Shorter().visit(ast.parse(inspect.getsource(vast_supervisor))))
    code = re.sub("\n+", "\n", code)
    return re.sub("^ +", lambda found: " " * (len(found[0]) // 4), code, flags=re.MULTILINE)
