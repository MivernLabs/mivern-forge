"""Train a PEFT adapter with TRL and score held-out completions."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import TYPE_CHECKING

from mivern_forge import (
    Evaluation,
    Metric,
    ModelExport,
    Score,
    complete_checkpoint,
    current_task_context,
)

if TYPE_CHECKING:
    from transformers import PreTrainedModel, PreTrainedTokenizerBase

ANSWER_LOSS = Metric("mean_answer_loss", version="1", higher_is_better=False)


def read_rows(path: Path) -> list[dict[str, str]]:
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        rows.append(
            {
                "prompt": f"Question: {row['instruction']}\nAnswer:",
                "completion": f" {row['answer']}",
            }
        )
    return rows


def train(base: Path, training_data: Path, steps: int, save_steps: int) -> ModelExport:
    import torch
    from datasets import Dataset
    from peft import LoraConfig
    from transformers import (
        AutoModelForCausalLM,
        AutoTokenizer,
        TrainerCallback,
        TrainerControl,
        TrainerState,
        TrainingArguments,
    )
    from trl import SFTConfig, SFTTrainer

    checkpoint_dir = Path(os.environ["FORGE_CHECKPOINT_DIR"])
    resume = os.environ.get("FORGE_RESUME_DIR")
    use_gpu = torch.cuda.is_available()
    if not use_gpu:
        torch.set_num_threads(2)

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

    tokenizer = AutoTokenizer.from_pretrained(base, local_files_only=True)
    model = AutoModelForCausalLM.from_pretrained(base, dtype=torch.float32, local_files_only=True)
    trainer = SFTTrainer(
        model=model,
        processing_class=tokenizer,
        train_dataset=Dataset.from_list(read_rows(training_data)),
        peft_config=LoraConfig(
            task_type="CAUSAL_LM", r=8, lora_alpha=16, target_modules=["q_proj", "v_proj"]
        ),
        callbacks=[Checkpoints()],
        args=SFTConfig(
            output_dir=str(checkpoint_dir),
            max_steps=steps,
            save_steps=save_steps,
            save_total_limit=2,
            max_length=64,
            per_device_train_batch_size=1,
            learning_rate=5e-4,
            completion_only_loss=True,
            activation_checkpointing=False,
            use_cpu=not use_gpu,
            bf16=use_gpu and os.environ.get("FORGE_PRECISION") == "bf16",
            report_to=[],
            disable_tqdm=True,
            seed=0,
        ),
    )
    trainer.train(resume_from_checkpoint=resume)

    output = current_task_context().workdir / "adapter"
    trainer.model.save_pretrained(output)
    return ModelExport(output)


def mean_answer_loss(
    model: PreTrainedModel, tokenizer: PreTrainedTokenizerBase, rows: list[dict[str, str]]
) -> float:
    import torch

    model.eval()
    losses: list[float] = []
    with torch.inference_mode():
        for row in rows:
            prompt = row["prompt"]
            full = prompt + row["completion"] + tokenizer.eos_token
            prompt_ids = tokenizer.encode(prompt, add_special_tokens=False)
            input_ids = tokenizer.encode(full, add_special_tokens=False)
            if input_ids[: len(prompt_ids)] != prompt_ids:
                raise ValueError("Use a prompt whose tokens stay the same when the answer is added")
            inputs = torch.tensor([input_ids])
            labels = inputs.clone()
            labels[:, : len(prompt_ids)] = -100
            losses.append(float(model(input_ids=inputs, labels=labels).loss.item()))
    return sum(losses) / len(losses)


def evaluate(base: Path, adapter: ModelExport, benchmark: Path) -> Evaluation:
    import torch
    from peft import PeftModel
    from transformers import AutoModelForCausalLM, AutoTokenizer

    torch.set_num_threads(2)
    tokenizer = AutoTokenizer.from_pretrained(base, local_files_only=True)
    model = AutoModelForCausalLM.from_pretrained(base, dtype=torch.float32, local_files_only=True)
    rows = read_rows(benchmark)
    base_loss = mean_answer_loss(model, tokenizer, rows)
    # PEFT adds the adapter to this model in place, so score the base model first.
    tuned_loss = mean_answer_loss(PeftModel.from_pretrained(model, adapter.path), tokenizer, rows)
    count = len(rows)
    return Evaluation(
        benchmark="benchmark",
        settings={"averaging": "per_answer", "include_eos": True},
        scores=[
            Score(ANSWER_LOSS, base_loss, scope="base", evaluated=count, expected=count),
            Score(ANSWER_LOSS, tuned_loss, scope="lora", evaluated=count, expected=count),
        ],
    )
