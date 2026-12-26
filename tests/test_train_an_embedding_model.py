"""Run the embedding example with a tiny model from a loopback Hub, here and on a fake provider."""

from __future__ import annotations

import json
import signal
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import numpy as np
import pytest
import yaml
from hub_standin import serve_hub
from numpy.typing import NDArray
from remote_fakes import FakeProvider
from test_post_train_and_publish import FORGE, _environment, _forge
from test_remote_steps import IMAGE, until

from mivern_forge import Workspace

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/how-to/train-an-embedding-model"
# Compute steps here import PyTorch, Transformers and Sentence Transformers in fresh processes.
_TIMEOUT = 180
MODEL = "test/tiny-embeddings"
# Hold the trainer after one checkpoint. Forge still saves it, and the test then ends the process.
_PAUSE = """
if "FORGE_CHECKPOINT_DIR" in os.environ and "PAUSE_AFTER" in os.environ:
    from mivern_forge.compute import checkpoints

    complete = checkpoints.complete_checkpoint

    def complete_and_pause(folder):
        complete(folder)
        if Path(folder).name == os.environ["PAUSE_AFTER"]:
            time.sleep(180)
            raise RuntimeError("Test did not end the training")

    checkpoints.complete_checkpoint = complete_and_pause
"""


def _tiny_model(root: Path) -> dict[str, bytes]:
    """Write a model whose training uses dropout, and so needs the saved random state."""
    import torch
    from sentence_transformers import SentenceTransformer
    from sentence_transformers.sentence_transformer import modules
    from transformers import BertConfig, BertModel, BertTokenizer

    letters = "abcdefghijklmnopqrstuvwxyz?.,"
    words = ["[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]", *letters, *(f"##{x}" for x in letters)]
    encoder, folder = root / "encoder", root / "model"
    BertTokenizer(vocab={word: index for index, word in enumerate(words)}).save_pretrained(encoder)
    with torch.random.fork_rng(devices=[]):
        torch.manual_seed(7)
        network = BertModel(
            BertConfig(
                vocab_size=len(words),
                hidden_size=16,
                num_hidden_layers=1,
                num_attention_heads=2,
                intermediate_size=32,
                hidden_dropout_prob=0.1,
            )
        )
    network.save_pretrained(encoder)
    model = SentenceTransformer(
        modules=[modules.Transformer(str(encoder), max_seq_length=64), modules.Pooling(16)],
        device="cpu",
    )
    model.save_pretrained(str(folder))
    return {
        path.relative_to(folder).as_posix(): path.read_bytes()
        for path in folder.rglob("*")
        if path.is_file()
    }


def _project(root: Path, revision: str, *, evaluate: bool = True) -> None:
    pipeline = yaml.safe_load((EXAMPLE / "train.yaml").read_text(encoding="utf-8"))
    steps = pipeline["steps"]
    steps["base"]["inputs"].update(repo_id=MODEL, revision=revision)
    # An epoch has six steps, so the second checkpoint is in the middle of the second epoch.
    steps["train"]["inputs"]["request"]["recipe"].update(max_steps=10, save_steps=4)
    if not evaluate:
        del steps["evaluate"], steps["benchmark"]
    (root / "train.yaml").write_text(yaml.safe_dump(pipeline), encoding="utf-8")
    for name in ("steps.py", "pairs.csv", "benchmark.csv"):
        (root / name).write_bytes((EXAMPLE / name).read_bytes())


def _run_until_checkpoint(
    command: list[str],
    root: Path,
    env: dict[str, str],
    act: Callable[[subprocess.Popen[str]], None],
    step: int = 8,
) -> tuple[int, str]:
    """Start a run, wait until Forge has saved the checkpoint of a step, and act."""
    with subprocess.Popen(
        command, cwd=root, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    ) as process:
        try:
            until(
                lambda: process.poll() is not None or bool(_saved(root, f"checkpoint-{step}")),
                _TIMEOUT,
            )
            act(process)
            out, _ = process.communicate(timeout=_TIMEOUT)
        finally:
            process.kill()
    return process.returncode, out


def _saved(root: Path, name: str) -> list[Path]:
    # Forge removes temporary folders during a run, so a search of the whole tree can fail.
    stores = (root / "runs/artifacts/attempts", root / "providers/data/volume/attempts")
    return [
        path
        for store in stores
        for path in store.glob(f"*/gen-*/checkpoints/{name}/checkpoint.json")
    ]


def _weights(root: Path, run: str, step: str) -> dict[str, NDArray[np.float32]]:
    from safetensors.numpy import load_file

    result = Workspace(root / "runs").run(run).steps[step].result
    assert result is not None
    payload = root / "runs/artifacts" / result.outputs["result"].path / "payload"
    (weights,) = payload.rglob("model.safetensors")
    return dict(load_file(weights))


def _attempt_log(folder: Path) -> str:
    return (folder / "log.txt").read_text(encoding="utf-8")


# Step 10 is the last one, in the middle of an epoch.
@pytest.mark.parametrize("stop", [8, 10])
def test_resumed_training_equals_one_that_did_not_stop(tmp_path: Path, stop: int) -> None:
    with serve_hub() as hub:
        repository = hub.add(MODEL, private=False)
        _project(tmp_path, repository.commit("main", _tiny_model(tmp_path / "source")))
        env = _environment(tmp_path, hub.endpoint)
        with (tmp_path / "child/sitecustomize.py").open("a", encoding="utf-8") as setup:
            setup.write(_PAUSE)
        command = [str(FORGE), "run", "train.yaml", "--run-id", "resumed", "--workspace", "runs"]
        code, out = _run_until_checkpoint(
            command,
            tmp_path,
            {**env, "PAUSE_AFTER": f"checkpoint-{stop}"},
            lambda process: process.send_signal(signal.SIGINT),
            stop,
        )
        assert code == 130, out
        _forge(tmp_path, env, "run", "train.yaml", "--run-id", "resumed", "--resume")
        _forge(tmp_path, env, "run", "train.yaml", "--run-id", "whole")

    runs = Workspace(tmp_path / "runs")
    resumed, whole = (runs.run(name).steps["train"] for name in ("resumed", "whole"))
    assert len(resumed.attempts) == 2 and len(whole.attempts) == 1
    assert resumed.result is not None and resumed.result.receipt is not None
    assert f"/checkpoints/checkpoint-{stop}'" in str(resumed.result.receipt["resumed_from"])
    line = "Training starts after step 8" if stop == 8 else "Training was complete at the last"
    for step, start in ((resumed, line), (whole, "Training starts after step 0\n")):
        log = (tmp_path / "runs" / str(step.attempts[-1].log_path)).read_text(encoding="utf-8")
        assert start in log
    assert not _saved(tmp_path, "checkpoint-11")

    base, first, second = (
        _weights(tmp_path, *place)
        for place in (("whole", "base"), ("whole", "train"), ("resumed", "train"))
    )
    # The order of the rows, the dropout and the learning rate all continue where they stopped.
    assert first.keys() == second.keys()
    assert all(np.array_equal(first[name], second[name]) for name in first)
    assert any(not np.array_equal(first[name], base[name]) for name in first)
    scores = json.loads(
        _forge(tmp_path, env, "compare", "resumed", "whole", "--step", "evaluate", "--json")
    )["steps"][0]["scores"]
    assert [(score["metric"], score["better"]) for score in scores] == [
        ("mean_reciprocal_rank", "tie")
    ]


@pytest.fixture
def provider(tmp_path: Path) -> Iterator[FakeProvider]:
    provider = FakeProvider(tmp_path / "providers/data")
    yield provider
    provider.close()


def _provider_command(root: Path) -> list[str]:
    profile = {"provider": "modal", "volume": "data", "image": IMAGE, "max_queue_time": 60}
    (root / "modal.yaml").write_text(yaml.safe_dump(profile), encoding="utf-8")
    script = str(Path(__file__).with_name("remote_forge.py"))
    options = ("--profile", "modal.yaml", "--allow-modal", "--workspace", "runs")
    return [sys.executable, script, "run", "train.yaml", "--run-id", "one", *options]


def test_training_at_a_provider_goes_on_in_a_new_container(
    tmp_path: Path, provider: FakeProvider
) -> None:
    with serve_hub() as hub:
        repository = hub.add(MODEL, private=False)
        revision = repository.commit("main", _tiny_model(tmp_path / "source"))
        _project(tmp_path, revision, evaluate=False)
        env = _environment(tmp_path, hub.endpoint)
        env["FORGE_PROVIDERS"] = str(tmp_path / "providers")
        guard = tmp_path / "container"
        guard.mkdir()
        (guard / "sitecustomize.py").write_text(
            f"import os, time\nfrom pathlib import Path\n{_PAUSE}"
        )
        image = {
            "PYTHONPATH": str(guard),
            "OMP_NUM_THREADS": "2",
            "TOKENIZERS_PARALLELISM": "false",
        }
        provider.change(environment={**image, "PAUSE_AFTER": "checkpoint-8"}, restarts=1)

        def take_the_machine_away(forge: subprocess.Popen[str]) -> None:
            provider.change(environment=image)
            (job,) = (provider.root / "jobs").glob("fc-*")
            provider.signal(job.name, signal.SIGKILL)

        command = _provider_command(tmp_path)
        code, out = _run_until_checkpoint(command, tmp_path, env, take_the_machine_away)
    assert code == 0, out

    result = Workspace(tmp_path / "runs").run("one").steps["train"].result
    assert result is not None and result.receipt is not None and result.location is not None
    assert "/checkpoints/checkpoint-8'" in str(result.receipt["resumed_from"])
    folder = provider.root / "volume" / result.outputs["result"].path
    assert list(folder.rglob("model.safetensors"))
    assert "Training starts after step 8\n" in _attempt_log(folder.parents[1])


def test_local_model_directory_does_not_go_to_a_provider(
    tmp_path: Path, provider: FakeProvider
) -> None:
    _project(tmp_path, "0" * 40, evaluate=False)
    pipeline = yaml.safe_load((tmp_path / "train.yaml").read_text(encoding="utf-8"))
    del pipeline["steps"]["base"], pipeline["steps"]["train"]["inputs"]["request"]["model"]
    pipeline["adapters"]["trainer"]["config"] = {"model": "./model"}
    (tmp_path / "train.yaml").write_text(yaml.safe_dump(pipeline), encoding="utf-8")
    (tmp_path / "model").mkdir()
    (tmp_path / "model/modules.json").write_text("[]")
    env = {
        **_environment(tmp_path, "http://127.0.0.1:1"),
        "FORGE_PROVIDERS": str(tmp_path / "providers"),
    }
    command = _provider_command(tmp_path)
    planned = subprocess.run(
        [str(FORGE), "plan", "train.yaml", "--profile", "modal.yaml"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert planned.returncode == 0
    assert "Note for step train. It reads files of this machine" in planned.stderr
    done = subprocess.run(
        command,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 1
    assert "model must name a local ordinary directory" in done.stderr
    assert "put the output of an earlier step in the model of the training request" in done.stderr


def test_plan_both_pipelines_without_a_network(tmp_path: Path) -> None:
    env = _environment(tmp_path, "http://127.0.0.1:1")
    cpu = json.loads(_forge(tmp_path, env, "plan", str(EXAMPLE / "train.yaml")))["steps"]
    profile = ("--profile", str(EXAMPLE / "modal.yaml"), "--allow-modal")
    gpu = json.loads(_forge(tmp_path, env, "plan", str(EXAMPLE / "train-gpu.yaml"), *profile))[
        "steps"
    ]
    assert cpu["base"]["params"] == gpu["base"]["params"]
    for name in ("train", "evaluate"):
        assert cpu[name]["inputs"] == gpu[name]["inputs"]
        assert cpu[name]["compute"]["device_type"] == "cpu"
        assert gpu[name]["compute"]["device_type"] == "t4"
    for steps, device in ((cpu, "cpu"), (gpu, "cuda")):
        assert (
            steps["train"]["params"]["callable"]["configuration"]["configuration"]["device"]
            == device
        )
