"""Run the post-training example against a loopback Hub."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import yaml
from hub_standin import HubStandIn, serve_hub

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/how-to/post-train-and-publish"
FORGE = Path(sys.executable).with_name("forge")
# Two sequential compute steps each import PyTorch and Transformers in fresh processes.
_TIMEOUT = 180
MODEL = "test/tiny-causal-lm"
DATASET = "test/math-words"
DESTINATION = "test/math-model"

# Pause the real Trainer callback after it completes a checkpoint. Forge still saves it itself.
_CHILD_SETUP = """
import os
import signal
import sys
import time
from pathlib import Path

if signal.getsignal(signal.SIGINT) == signal.SIG_IGN:
    signal.signal(signal.SIGINT, signal.default_int_handler)

def loopback_only(event, args):
    if event in {"socket.connect", "socket.sendto"} and args[1][0] != "127.0.0.1":
        raise AssertionError(f"Unexpected connection: {args[1]}")
    if event in {"socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyaddr"} and args[0] != "127.0.0.1":
        raise AssertionError(f"Unexpected lookup: {args[0]}")

sys.addaudithook(loopback_only)
if "FORGE_CHECKPOINT_DIR" in os.environ and "PAUSE_TRAINING" in os.environ:
    import mivern_forge

    complete = mivern_forge.complete_checkpoint

    def complete_and_pause(folder):
        complete(folder)
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            time.sleep(0.1)
        raise RuntimeError("Test did not interrupt the training")

    mivern_forge.complete_checkpoint = complete_and_pause
"""


def _cpu_model(root: Path) -> dict[str, bytes]:
    import torch
    from tokenizers import Tokenizer, models, pre_tokenizers
    from transformers import PreTrainedTokenizerFast, Qwen2Config, Qwen2ForCausalLM

    words = ["[UNK]", "[EOS]", "Question", "Answer", ":", "?", "How", "many", "+", *"0123456789"]
    vocab = {word: index for index, word in enumerate(words)}
    tokenizer = Tokenizer(models.WordLevel(vocab, unk_token="[UNK]"))
    tokenizer.pre_tokenizer = pre_tokenizers.Whitespace()
    tokenizer_path = root / "tiny-model"
    PreTrainedTokenizerFast(  # type: ignore[no-untyped-call] # Transformers leaves this constructor untyped.
        tokenizer_object=tokenizer, unk_token="[UNK]", eos_token="[EOS]"
    ).save_pretrained(tokenizer_path)
    with torch.random.fork_rng(devices=[]):
        torch.manual_seed(7)
        model = Qwen2ForCausalLM(
            Qwen2Config(
                vocab_size=len(vocab),
                hidden_size=16,
                intermediate_size=32,
                num_hidden_layers=1,
                num_attention_heads=2,
                num_key_value_heads=2,
                max_position_embeddings=256,
                eos_token_id=vocab["[EOS]"],
            )
        )
    model.save_pretrained(tokenizer_path)
    return {path.name: path.read_bytes() for path in tokenizer_path.iterdir()}


def _dataset() -> dict[str, bytes]:
    import pyarrow as pa
    from pyarrow.parquet import write_table

    files: dict[str, bytes] = {}
    for split, values in (("train", range(1, 5)), ("test", range(5, 9))):
        rows = pa.table(
            {
                "question": [f"How many: {number} + 1?" for number in values],
                "answer": [f"#### {number + 1}" for number in values],
            }
        )
        with pa.BufferOutputStream() as stream:
            write_table(rows, stream)
            files[f"main/{split}-00000-of-00001.parquet"] = stream.getvalue().to_pybytes()
    return files


def _fixture_pipeline(root: Path, hub: HubStandIn) -> tuple[str, str]:
    base = hub.add(MODEL, private=False)
    model_revision = base.commit("main", _cpu_model(root), "the pinned model")
    base.card_data[model_revision] = {"license": "apache-2.0"}
    new_head = base.commit("main", {"unrelated.txt": b"The default branch has moved."})
    base.card_data[new_head] = {"license": "other"}

    dataset = hub.add(DATASET, kind="dataset", private=False)
    data_revision = dataset.commit("main", _dataset(), "the pinned data")
    dataset.card_data[data_revision] = {"license": "mit"}

    for file in ("train.yaml", "baseline.yaml"):
        pipeline = yaml.safe_load((EXAMPLE / file).read_text(encoding="utf-8"))
        steps = pipeline["steps"]
        steps["base"]["inputs"].update(repo_id=MODEL, revision=model_revision)
        for name in steps.keys() & {"training_data", "benchmark"}:
            steps[name]["inputs"].update(repo_id=DATASET, revision=data_revision)
        if "train" in steps:
            steps["train"]["inputs"].update(steps=4, save_steps=2)
        (root / file).write_text(yaml.safe_dump(pipeline), encoding="utf-8")
    for name in ("steps.py", "card.md"):
        shutil.copyfile(EXAMPLE / name, root / name)
    return model_revision, data_revision


def _environment(root: Path, endpoint: str) -> dict[str, str]:
    modal_config = root / "modal.toml"
    modal_config.touch()
    guard = root / "child"
    guard.mkdir()
    (guard / "sitecustomize.py").write_text(_CHILD_SETUP, encoding="utf-8")
    return {
        "PATH": os.environ["PATH"],
        "HOME": str(root),
        "PYTHONPATH": str(guard),
        "MODAL_CONFIG_PATH": str(modal_config),
        "HF_HOME": str(root / "hf"),
        "HF_ENDPOINT": endpoint,
        "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1",
        "HF_HUB_DISABLE_XET": "1",
        "HF_HUB_DISABLE_TELEMETRY": "1",
        "HF_HUB_DISABLE_PROGRESS_BARS": "1",
        "OMP_NUM_THREADS": "2",
        "MKL_NUM_THREADS": "2",
        "TOKENIZERS_PARALLELISM": "false",
    }


def _report(command: list[str], code: int, out: str, err: str, started: float) -> None:
    print(f"$ {' '.join(command)}\nexit {code}, {time.monotonic() - started:.2f} s")
    if out:
        print(out, end="")
    if err:
        print(err, end="")


def _forge(root: Path, env: dict[str, str], *args: str, code: int = 0) -> str:
    command = ["forge", *args, "--workspace", "runs"]
    started = time.monotonic()
    result = subprocess.run(
        command,
        executable=FORGE,
        cwd=root,
        env=env,
        text=True,
        capture_output=True,
        timeout=_TIMEOUT,
    )
    _report(command, result.returncode, result.stdout, result.stderr, started)
    assert result.returncode == code, (result.stdout, result.stderr)
    return result.stdout


def _interrupt_training(root: Path, env: dict[str, str]) -> Path:
    command = ["forge", "run", "train.yaml", "--run-id", "resumed", "--workspace", "runs"]
    started = time.monotonic()
    checkpoint = None
    with subprocess.Popen(
        command,
        executable=FORGE,
        cwd=root,
        env={**env, "PAUSE_TRAINING": "1"},
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as process:
        try:
            while process.poll() is None and time.monotonic() - started < _TIMEOUT:
                checkpoints = list(
                    (root / "runs/artifacts/attempts").glob("*/gen-*/checkpoints/*/checkpoint.json")
                )
                if checkpoints:
                    (checkpoint,) = checkpoints
                    break
                time.sleep(0.02)
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
            try:
                out, err = process.communicate(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
                raise
            _report(command, process.returncode, out, err, started)
    assert checkpoint is not None, (out, err)
    assert checkpoint.parent.name == "checkpoint-2"
    assert process.returncode == 130, (out, err)
    return checkpoint


def _fetch_published(
    root: Path, env: dict[str, str], *, repo_id: str, revision: str
) -> dict[str, bytes]:
    pipeline = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "fetch-published",
        "adapters": {"hub": {"type": "hub"}},
        "steps": {
            "model": {
                "operation": "hub.fetch_model",
                "inputs": {"repo_id": repo_id, "revision": revision},
            }
        },
    }
    (root / "fetch-published.yaml").write_text(yaml.safe_dump(pipeline), encoding="utf-8")
    result = json.loads(_forge(root, env, "run", "fetch-published.yaml", "--run-id", "verified"))
    assert result["status"] == "succeeded"
    location = result["outputs"]["model"]["result"]["path"]
    payload = root / "runs/artifacts" / location / "payload"
    return {
        path.relative_to(payload).as_posix(): path.read_bytes()
        for path in payload.rglob("*")
        if path.is_file()
    }


def test_post_train_resume_compare_and_publish(tmp_path: Path) -> None:
    with serve_hub() as hub:
        model_revision, data_revision = _fixture_pipeline(tmp_path, hub)
        env = _environment(tmp_path, hub.endpoint)
        checkpoint = _interrupt_training(tmp_path, env)
        resume = _forge(tmp_path, env, "run", "train.yaml", "--run-id", "resumed", "--resume")
        assert json.loads(resume)["status"] == "succeeded"
        resumed = json.loads(_forge(tmp_path, env, "show", "resumed", "--json"))
        train = resumed["steps"]["train"]
        assert len(train["attempts"]) == 2
        receipt = train["result"]["receipt"]
        assert (
            receipt["resumed_from"]["path"]
            == checkpoint.parent.relative_to(tmp_path / "runs/artifacts").as_posix()
        )
        log = tmp_path / "runs" / train["attempts"][-1]["log_path"]
        assert "Training starts after step 2" in log.read_text(encoding="utf-8")

        requests = list(hub.requests)
        repeated = _forge(tmp_path, env, "run", "train.yaml", "--run-id", "repeated")
        assert json.loads(repeated)["status"] == "succeeded"
        assert hub.requests == requests
        second = json.loads(_forge(tmp_path, env, "show", "repeated", "--json"))
        fetch = second["steps"]["base"]
        assert not fetch["attempts"]
        assert fetch["result"]["origin_id"] == resumed["steps"]["base"]["result"]["result_id"]
        assert second["steps"]["train"]["result"]["attempt_id"] != train["result"]["attempt_id"]

        _forge(tmp_path, env, "run", "baseline.yaml", "--run-id", "baseline")
        assert hub.requests == requests
        trained = _forge(
            tmp_path, env, "compare", "baseline", "resumed", "--step", "evaluate", "--json"
        )
        (against_base,) = json.loads(trained)["steps"]
        assert against_base["scores"][0]["better"] == "b"
        assert against_base["scores"][0]["reasons"] == []

        compare = _forge(
            tmp_path, env, "compare", "resumed", "repeated", "--step", "evaluate", "--json"
        )
        (comparison,) = json.loads(compare)["steps"]
        (score,) = comparison["scores"]
        assert score["metric"] == "mean_answer_loss"
        assert score["better"] == "tie"
        assert score["reasons"] == []
        for side in ("a", "b"):
            assert score[side]["evaluated"] == score[side]["expected"] == 4

        _forge(
            tmp_path,
            env,
            "release",
            "resumed",
            "--model",
            "train",
            "--evaluation",
            "evaluate",
            "--card",
            "card.md",
        )
        (release,) = json.loads(_forge(tmp_path, env, "releases", "--json"))
        release_id = release["sha256"]
        assert release["body"]["findings"] == []
        assert release["publishes"] == []

        preview = _forge(tmp_path, env, "publish", release_id, "--to", DESTINATION, "--files")
        assert hub.writes == []
        assert ("model", DESTINATION) not in hub.repositories
        confirmation = re.search(r"--confirm ([0-9a-f]+)$", preview.strip())
        assert confirmation is not None
        _forge(
            tmp_path, env, "publish", release_id, "--to", DESTINATION, "--confirm", confirmation[1]
        )
        (published,) = json.loads(_forge(tmp_path, env, "releases", "--json"))
        (record,) = published["publishes"]
        assert record["status"] == "published"
        publish_receipt = record["receipt"]
        repository = hub.repositories["model", DESTINATION]
        assert repository.private and publish_receipt["visibility"] == "private"
        assert repository.head == publish_receipt["revision"]
        assert repository.branches.keys() == {"main"}

        payload = {entry["path"]: entry["sha256"] for entry in release["body"]["payload"]}
        card = (tmp_path / "runs/releases" / release_id / "README.md").read_bytes()
        payload["README.md"] = hashlib.sha256(card).hexdigest()
        # The Hub owns .gitattributes. Verify every byte Forge publishes.
        assert {entry["path"]: entry["sha256"] for entry in publish_receipt["files"]} == payload
        assert repository.files.keys() == {*payload, ".gitattributes"}
        assert {
            path: hashlib.sha256(repository.files[path]).hexdigest() for path in payload
        } == payload
        assert f"`{MODEL}` at `{model_revision}`".encode() in card
        assert f"`{DATASET}` at `{data_revision}`".encode() in card
        assert hub.repositories["model", MODEL].head.encode() not in card
        assert (
            _fetch_published(
                tmp_path,
                env,
                repo_id=publish_receipt["repo_id"],
                revision=publish_receipt["revision"],
            )
            == repository.files
        )


def test_plan_cpu_and_modal_without_the_hub(tmp_path: Path) -> None:
    env = _environment(tmp_path, "http://127.0.0.1:1")
    cpu = _forge(tmp_path, env, "plan", str(EXAMPLE / "train.yaml"))
    modal = _forge(
        tmp_path,
        env,
        "plan",
        str(EXAMPLE / "train-qwen.yaml"),
        "--profile",
        str(EXAMPLE / "modal.yaml"),
        "--allow-modal",
    )
    cpu_steps, modal_steps = json.loads(cpu)["steps"], json.loads(modal)["steps"]
    for name in ("train", "evaluate"):
        assert cpu_steps[name]["params"]["callable"] == modal_steps[name]["params"]["callable"]
        assert cpu_steps[name]["compute"]["device_type"] == "cpu"
        assert modal_steps[name]["compute"]["device_type"] == "t4"
