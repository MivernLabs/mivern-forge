"""Fine-tune a causal language model and measure loss on held-out answers."""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

from mivern_forge import Evaluation, Metric, Score, complete_checkpoint
from mivern_forge.adapters.base import ModelExport, current_task_context

if TYPE_CHECKING:
    from transformers import PreTrainedTokenizerBase

ANSWER_LOSS = Metric("mean_answer_loss", version="1", higher_is_better=False)
PROMPT_TOKENS = 192
ANSWER_TOKENS = 63


class Example(TypedDict):
    input_ids: list[int]
    labels: list[int]


def _examples(tokenizer: PreTrainedTokenizerBase, path: Path, count: int) -> list[Example]:
    from pyarrow.parquet import ParquetFile

    with ParquetFile(path) as data:
        rows = next(data.iter_batches(batch_size=count, columns=["question", "answer"]), None)
    if rows is None:
        raise ValueError(f"Expected at least one question in {path.name}")

    examples = []
    for row in rows.to_pylist():
        prompt = f"Question: {row['question']}\nAnswer:"
        answer = " " + row["answer"].rsplit("####", 1)[-1].strip()
        head = tokenizer.encode(prompt, add_special_tokens=False)[-PROMPT_TOKENS:]
        tail = tokenizer.encode(answer, add_special_tokens=False)[:ANSWER_TOKENS]
        tail.append(tokenizer.eos_token_id)
        examples.append(Example(input_ids=head + tail, labels=[-100] * len(head) + tail))
    return examples


def train(base: ModelExport, training_data: Path, steps: int, save_steps: int) -> ModelExport:
    import torch
    from transformers import (
        AutoModelForCausalLM,
        AutoTokenizer,
        Trainer,
        TrainerCallback,
        TrainerControl,
        TrainerState,
        TrainingArguments,
    )

    checkpoint_dir = Path(os.environ["FORGE_CHECKPOINT_DIR"])

    class Checkpoints(TrainerCallback):
        def on_train_begin(
            self,
            args: TrainingArguments,
            state: TrainerState,
            control: TrainerControl,
            **kwargs: object,
        ) -> None:
            print(f"Training starts after step {state.global_step}", flush=True)

        def on_save(
            self,
            args: TrainingArguments,
            state: TrainerState,
            control: TrainerControl,
            **kwargs: object,
        ) -> None:
            complete_checkpoint(checkpoint_dir / f"checkpoint-{state.global_step}")

    tokenizer = AutoTokenizer.from_pretrained(base.path, local_files_only=True)
    model = AutoModelForCausalLM.from_pretrained(
        base.path, dtype=torch.float32, local_files_only=True
    )
    examples = _examples(tokenizer, training_data / "main/train-00000-of-00001.parquet", 64)
    arguments = TrainingArguments(
        output_dir=str(checkpoint_dir),
        max_steps=steps,
        save_steps=save_steps,
        save_total_limit=2,
        per_device_train_batch_size=1,
        learning_rate=5e-5,
        use_cpu=not torch.cuda.is_available(),
        fp16=torch.cuda.is_available(),
        report_to=[],
        disable_tqdm=True,
        seed=0,
    )
    trainer = Trainer(model, arguments, train_dataset=examples, callbacks=[Checkpoints()])
    trainer.train(resume_from_checkpoint=os.environ.get("FORGE_RESUME_DIR"))

    output = current_task_context().workdir / "model"
    model.half()  # type: ignore[no-untyped-call] # Transformers leaves its PyTorch override untyped.
    model.save_pretrained(output)
    tokenizer.save_pretrained(output)
    return ModelExport(output)


def evaluate(model: ModelExport, benchmark: Path) -> Evaluation:
    import torch
    from transformers import AutoModelForCausalLM, AutoTokenizer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    tokenizer = AutoTokenizer.from_pretrained(model.path, local_files_only=True)
    network = AutoModelForCausalLM.from_pretrained(
        model.path, dtype=torch.float32, local_files_only=True
    ).to(device)
    network.eval()
    examples = _examples(tokenizer, benchmark / "main/test-00000-of-00001.parquet", 16)
    losses = []
    with torch.inference_mode():
        for example in examples:
            inputs = torch.tensor([example["input_ids"]], device=device)
            labels = torch.tensor([example["labels"]], device=device)
            losses.append(network(input_ids=inputs, labels=labels).loss.item())
    count = len(losses)
    return Evaluation(
        benchmark="benchmark",
        settings={
            "examples": 16,
            "max_prompt_tokens": PROMPT_TOKENS,
            "max_answer_tokens_before_eos": ANSWER_TOKENS,
            "averaging": "per_question",
        },
        scores=[Score(ANSWER_LOSS, sum(losses) / count, evaluated=count, expected=count)],
    )
