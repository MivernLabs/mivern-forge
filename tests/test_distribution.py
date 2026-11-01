"""Opt-in acceptance against a wheel installed outside the repository.

MIVERN_FORGE_BASE_PYTHON selects a clean base-only environment. The learning
check additionally requires MIVERN_FORGE_LEARNING_PYTHON and an exact prepared
MIVERN_FORGE_MINILM_MODEL. No environment is built or downloaded by these tests.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "examples/standalone"
SAMPLE = ROOT / "examples/learning/minilm-smoke"

BOOTSTRAP = """
import importlib.abc
import importlib.metadata
import json
import os
from pathlib import Path
import runpy
import socket
import sys

class NoEmbed(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] == 'mivern_embed':
            raise AssertionError('Standalone Forge must not import Embed')

def no_network(*args, **kwargs):
    raise AssertionError('Installed-package acceptance must stay offline')

sys.meta_path.insert(0, NoEmbed())
socket.socket.connect = no_network
socket.socket.connect_ex = no_network
socket.create_connection = no_network
repository = Path(os.environ['FORGE_ACCEPTANCE_REPOSITORY']).resolve()
assert not Path.cwd().resolve().is_relative_to(repository)
assert all(not Path(p).resolve().is_relative_to(repository) for p in sys.path if p)
import mivern_forge
origin = Path(mivern_forge.__file__).resolve()
assert origin.is_relative_to(Path(sys.prefix).resolve()), origin
assert not origin.is_relative_to(repository), origin
distribution = importlib.metadata.distribution('mivern-forge')
direct = distribution.read_text('direct_url.json')
assert direct is not None
assert 'archive_info' in json.loads(direct)
assert not json.loads(direct).get('dir_info', {}).get('editable', False)
assert all(d.metadata['Name'].lower() != 'mivern-embed' for d in importlib.metadata.distributions())
mode, target, *arguments = sys.argv[1:]
sys.argv = [target, *arguments]
if mode == 'file':
    runpy.run_path(target, run_name='__main__')
elif mode == 'module':
    runpy.run_module(target, run_name='__main__')
else:
    exec(compile(target, '<installed-acceptance>', 'exec'))
"""


def _python(variable: str) -> Path:
    configured = os.environ.get(variable)
    if configured is None:
        pytest.skip(f"Set {variable} to a clean external wheel environment")
    selected = Path(configured).absolute()
    assert selected.is_file(), selected
    assert not selected.is_relative_to(ROOT)
    configuration = (selected.parent.parent / "pyvenv.cfg").read_text()
    assert "include-system-site-packages = false" in configuration.lower()
    return selected


def _run(python: Path, cwd: Path, mode: str, target: str, *arguments: str) -> str:
    environment = os.environ.copy()
    for name in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "UV_PROJECT"):
        environment.pop(name, None)
    environment.update(
        FORGE_ACCEPTANCE_REPOSITORY=str(ROOT),
        PYTHONDONTWRITEBYTECODE="1",
        HF_HUB_OFFLINE="1",
        TRANSFORMERS_OFFLINE="1",
        HF_DATASETS_OFFLINE="1",
        TOKENIZERS_PARALLELISM="false",
        OMP_NUM_THREADS="1",
        MKL_NUM_THREADS="1",
        OPENBLAS_NUM_THREADS="1",
        VECLIB_MAXIMUM_THREADS="1",
    )
    completed = subprocess.run(
        [str(python), "-I", "-B", "-c", BOOTSTRAP, mode, target, *arguments],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return completed.stdout


def _copy(root: Path, name: str) -> None:
    for suffix in ("py", "yaml"):
        shutil.copyfile(FIXTURES / f"{name}.{suffix}", root / f"{name}.{suffix}")


def _inventory(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_standalone_learning_declarations_keep_identical_training_inputs() -> None:
    """Keep the tested, copyable file aligned with the independently authored sample."""
    standalone = yaml.safe_load((FIXTURES / "learning.yaml").read_text())
    sample = yaml.safe_load((SAMPLE / "pipeline.yaml").read_text())
    assert standalone["steps"]["training"] == sample["steps"]["training"]
    assert standalone["adapters"] == sample["adapters"]
    assert standalone["steps"]["inference"]["inputs"] == {"model": "step://training/result"}


def test_base_wheel_runs_python_and_yaml_without_optional_dependencies(tmp_path: Path) -> None:
    python = _python("MIVERN_FORGE_BASE_PYTHON")
    _copy(tmp_path, "core")
    _run(
        python,
        tmp_path,
        "code",
        "import importlib.util\n"
        "for name in ('pandas', 'pyarrow', 'torch', 'modal', "
        "'sentence_transformers'):\n"
        "    assert importlib.util.find_spec(name) is None, name\n",
    )
    first = json.loads(_run(python, tmp_path, "file", "core.py"))
    second = json.loads(_run(python, tmp_path, "file", "core.py"))
    assert first == second
    assert first["status"] == "succeeded" and first["value"] == 10
    _run(
        python,
        tmp_path,
        "file",
        str(python.parent / "forge"),
        "plan",
        "core.yaml",
        "--workspace",
        "planned",
    )
    assert not (tmp_path / "planned").exists()
    arguments = ("run", "core.yaml", "--workspace", "yaml-runs", "--run-id", "first")
    cli = json.loads(_run(python, tmp_path, "module", "mivern_forge", *arguments))
    restored = json.loads(_run(python, tmp_path, "module", "mivern_forge", *arguments))
    assert cli == restored and cli["status"] == "succeeded"
    _run(
        python,
        tmp_path,
        "code",
        "from pathlib import Path\n"
        "from mivern_forge.config import load_pipeline\n"
        "result = load_pipeline('core.yaml').run('yaml-runs', run_id='first')\n"
        "assert result['doubled'].value == 10\n"
        "payload = result['doubled'].path / 'value.json'\n"
        "payload.write_text('999')\n"
        "try:\n"
        "    result['doubled'].value\n"
        "except ValueError:\n"
        "    pass\n"
        "else:\n"
        "    raise AssertionError('Corrupt output was accepted')\n",
    )


def test_installed_modal_selection_keeps_the_graph_remote_and_requires_authority(
    tmp_path: Path,
) -> None:
    python = _python("MIVERN_FORGE_BASE_PYTHON")
    document = yaml.safe_load((FIXTURES / "learning.yaml").read_text())
    document["executor"] = yaml.safe_load((SAMPLE / "pipeline.modal.yaml.example").read_text())[
        "executor"
    ]
    document["executor"]["deadline"] = "2030-10-29T12:00:00Z"
    document["executor"]["profile"]["python_references"] = [
        "/opt/application/learning.py:verify_embeddings"
    ]
    document["steps"]["inference"]["operation"] = {
        "python": "/opt/application/learning.py:verify_embeddings"
    }
    (tmp_path / "remote.yaml").write_text(yaml.safe_dump(document))
    # No model, CSV, application code or optional SDK is present on this client.
    _run(
        python,
        tmp_path,
        "code",
        "import sys\n"
        "from pathlib import Path\n"
        "from mivern_forge.config import load_pipeline\n"
        "from mivern_forge.execution._modal_sdk import ModalLiveExecutionDisabled\n"
        "pipeline = load_pipeline('remote.yaml')\n"
        "assert pipeline.steps == ()\n"
        "document = pipeline.to_document()\n"
        "assert set(document['steps']) == {'pairs', 'training', 'inference'}\n"
        "assert document['steps']['training']['inputs']['request']['dataset']['fields'] "
        "== {'query': 'question', 'positive': 'paraphrase'}\n"
        "try:\n"
        "    pipeline.run('remote-controller', run_id='first')\n"
        "except ModalLiveExecutionDisabled:\n"
        "    pass\n"
        "else:\n"
        "    raise AssertionError('Fresh remote launch was admitted without authority')\n"
        "assert not Path('remote-controller').exists()\n"
        "assert not {'modal', 'pandas', 'torch', 'sentence_transformers'} & sys.modules.keys()\n",
    )


def test_learning_wheel_runs_real_minilm_through_both_interfaces(tmp_path: Path) -> None:
    python = _python("MIVERN_FORGE_LEARNING_PYTHON")
    configured = os.environ.get("MIVERN_FORGE_MINILM_MODEL")
    assert configured, "A separately prepared exact MiniLM model is required"
    model = Path(configured)
    assert model.is_absolute() and model.is_dir()
    pins = json.loads((SAMPLE / "model.lock.json").read_text())["files"]
    expected = {item["path"]: item["sha256"] for item in pins}
    assert _inventory(model) == expected
    _copy(tmp_path, "learning")
    shutil.copyfile(SAMPLE / "data/train.csv", tmp_path / "train.csv")
    shutil.copytree(model, tmp_path / "model")
    programmatic = json.loads(_run(python, tmp_path, "file", "learning.py").splitlines()[-1])
    assert programmatic["status"] == "succeeded"
    assert programmatic["inference"] == {
        "examples": 2,
        "dimensions": 384,
        "all_finite": True,
        "normalized": True,
    }
    before = set((tmp_path / "learning-runs/work").iterdir())
    assert (
        json.loads(_run(python, tmp_path, "file", "learning.py").splitlines()[-1]) == programmatic
    )
    assert set((tmp_path / "learning-runs/work").iterdir()) == before
    arguments = ("run", "learning.yaml", "--workspace", "yaml-learning-runs", "--run-id", "first")
    cli = json.loads(_run(python, tmp_path, "file", str(python.parent / "forge"), *arguments))
    assert cli["status"] == "succeeded"
    assert json.loads(_run(python, tmp_path, "module", "mivern_forge", *arguments)) == cli
    _run(
        python,
        tmp_path,
        "code",
        "from pathlib import Path\n"
        "from mivern_forge.config import load_pipeline\n"
        "result = load_pipeline('learning.yaml').run('yaml-learning-runs', run_id='first')\n"
        "assert result['inference'].value == " + repr(programmatic["inference"]) + "\n"
        "assert result['pairs'].value.shape == (16, 2)\n"
        "assert result['training'].path.is_dir()\n"
        "from safetensors import safe_open\n"
        "import torch\n"
        "with safe_open('model/model.safetensors', framework='pt', device='cpu') as initial, "
        "safe_open(str(result['training'].path / 'model.safetensors'), "
        "framework='pt', device='cpu') as trained:\n"
        "    names = set(initial.keys()) - {'embeddings.position_ids'}\n"
        "    assert names == set(trained.keys())\n"
        "    assert any(not torch.equal(initial.get_tensor(n), trained.get_tensor(n)) "
        "for n in names)\n"
        "(result['training'].path / 'model.safetensors').write_bytes(b'corrupt')\n"
        "try:\n"
        "    load_pipeline('learning.yaml').run('yaml-learning-runs', run_id='first')\n"
        "except ValueError as error:\n"
        "    assert 'permit replay' in str(error), error\n"
        "else:\n"
        "    raise AssertionError('Corrupt model was accepted or retrained')\n",
    )
    assert _inventory(model) == expected
    assert _inventory(tmp_path / "model") == expected
