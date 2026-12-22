from __future__ import annotations

import json
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
STEPS = {
    "dataset_pipeline.py": ("prepare_dataset", "validate_dataset", "bind_dataset"),
    "dataset_invocation.py": ("summarize_dataset",),
    "number_pipeline.py": ("write_number",),
    "learning_pipeline.py": (
        "construct_model",
        "evaluate_model",
        "validate_model",
    ),
    "execution/modal-recovery/functions.py": ("emit", "wait", "finish"),
    "getting-started/quickstart_steps.py": ("add", "double"),
    "getting-started/tutorial.py": ("strip_questions", "evaluate"),
    "how-to/bind-a-dataset/dataset_steps.py": ("clean_text", "count_by_split"),
    "how-to/inspect-a-run/inspect_run.py": ("summarize",),
    "how-to/pass-files-between-steps/pass_files.py": (
        "write_predictions",
        "group_by_label",
        "count_rows",
    ),
    "how-to/publish-step-files/publish.py": ("export_model",),
    "how-to/resume-a-run/recovery.py": ("prepare", "double"),
    "how-to/run-on-modal/summarize.py": ("total",),
    "how-to/run-parallel-steps/branches.py": (
        "prepare",
        "count_words",
        "count_letters",
        "summarize",
    ),
    "how-to/wrap-a-library/averages.py": ("Averages.mean",),
    "learning/custom-fit/fit.py": ("targets",),
    "learning/custom-fit/scoring.py": ("evaluate",),
    "learning/custom-fit/training.py": ("train", "validate_model"),
    "learning/minilm-composed/evaluate.py": ("evaluate",),
    "learning/minilm-smoke/modal/inference.py": ("verify_embeddings",),
    "standalone/core.py": ("add", "double"),
    "standalone/learning.py": ("verify_embeddings",),
}
OFFLINE = (
    ("dataset_pipeline.py", "work-dataset"),
    ("dataset_invocation.py", "work-invocation"),
    ("number_pipeline.py", "work-number"),
    ("learning_pipeline.py", "work-learning"),
    ("getting-started/quickstart.py",),
    ("how-to/bind-a-dataset/bind.py",),
    ("how-to/bind-a-dataset/sharded.py",),
    ("how-to/inspect-a-run/inspect_run.py",),
    ("how-to/pass-files-between-steps/pass_files.py",),
    ("how-to/publish-step-files/publish.py",),
    ("how-to/resume-a-run/retry.yaml",),
    ("how-to/run-on-modal/local.yaml",),
    ("how-to/run-parallel-steps/branches.py",),
    ("how-to/wrap-a-library/wrap.py",),
    ("learning/custom-fit/fit.py",),
    ("standalone/core.py",),
)
PROBE = """
import importlib.util
import json
import os
import runpy
import sys
import threading
from pathlib import Path

from mivern_forge.pipeline.identity_code import callable_index, trace_code
from mivern_forge.pipeline.identity_environment import SourceInventory

root = Path(sys.argv[1]).resolve()
steps = json.loads(sys.argv[2])

def deny_network(event, args):
    if event in {'socket.connect', 'socket.getaddrinfo', 'socket.gethostbyname',
                 'socket.gethostbyaddr', 'socket.getnameinfo', 'socket.sendto'}:
        raise AssertionError(f'Offline example attempted network access: {event}')

sys.addaudithook(deny_network)
seen = {}
prefix = str(root) + os.sep

def source_name(code):
    filename = code.co_filename
    if filename.startswith(prefix):
        return filename.removeprefix(prefix)

def profile(frame, event, arg):
    path = source_name(frame.f_code)
    if event != 'call' or not path:
        return
    function = frame.f_code.co_qualname.split('.')[0]
    parent = frame
    while parent is not None:
        entry_path = source_name(parent.f_code)
        entry_name = parent.f_code.co_qualname
        if entry_path and entry_name in steps.get(entry_path, ()):
            seen.setdefault((entry_path, entry_name), set()).add((path, function))
        parent = parent.f_back

if len(sys.argv) > 3:
    target = root / sys.argv[3]
    arguments = sys.argv[4:]
    os.chdir(target.parent)
    sys.path.insert(0, str(target.parent))
    sys.setprofile(profile)
    threading.setprofile(profile)
    if target.suffix == '.yaml':
        from mivern_forge.cli import main
        if target.name == 'retry.yaml':
            Path('ready.txt').write_text('ready\\n')
        sys.argv = ['forge', 'run', str(target), '--workspace', 'profile-runs']
        assert main() == 0
    else:
        sys.argv = [str(target), *arguments]
        try:
            runpy.run_path(str(target), run_name='__main__')
        except SystemExit as stopped:
            if stopped.code:
                raise
    sys.setprofile(None)
    threading.setprofile(None)
    assert seen, target

targets = seen.keys() if seen else (
    (file, name) for file, names in steps.items() for name in names
)
for file, name in targets:
    path = root / file
    sys.path.insert(0, str(path.parent))
    module = next(
        (item for item in tuple(sys.modules.values())
         if item is not None and vars(item).get('__file__') == str(path)),
        None,
    )
    if module is None:
        spec = importlib.util.spec_from_file_location('_trace_' + path.stem, path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
    class_name, separator, method = name.partition('.')
    callable_step = getattr(module, class_name)
    if separator:
        callable_step = getattr(callable_step(digits=2), method)
    trace = trace_code(callable_step, base_dir=root, inventory=SourceInventory(root))
    assert callable_index(callable_step) is not None, (file, name, trace.no_reuse)
    files = {item.path: item.definitions for item in trace.files}
    assert file in files, (file, name, files)
    for ran_file, ran_name in seen.get((file, name), ()):
        assert ran_file in files, (file, name, ran_file, ran_name)
        if ran_name not in {'<module>', '<lambda>', '<listcomp>', '<setcomp>', '<dictcomp>', '<genexpr>'}:
            assert ran_name in files[ran_file], (file, name, ran_file, ran_name)
    sys.path.pop(0)
"""


def test_identity_trace_covers_examples(tmp_path: Path) -> None:
    def check(case: tuple[int, tuple[str, ...]]) -> None:
        index, args = case
        root = tmp_path / str(index) / "examples"
        shutil.copytree(
            EXAMPLES, root, ignore=shutil.ignore_patterns("__pycache__", "*-runs", ".forge")
        )
        completed = subprocess.run(
            [sys.executable, "-B", "-c", PROBE, str(root), json.dumps(STEPS), *args],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=45,
        )
        assert completed.returncode == 0, (args, completed.stdout, completed.stderr)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(check, enumerate(((), *OFFLINE))))
