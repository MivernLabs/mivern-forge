---
title: Carry a finished result into a new run
description: Keep a finished step result from an earlier run after editing code or packages, using --carry or Pipeline.preview_carry.
---

You trained a model for hours, then fixed a typo in the training script. Because the code changed, Forge now wants to train again. You can carry the finished model from the earlier run into a new run and go on with evaluation.

Carry a result only when you know the change cannot alter it, such as a typo in a log message. If the change can alter the result, let the step run again.

## Set up the example

Save `steps.py` and `pipeline.yaml` in a fresh folder.

`steps.py`
```python
from mivern_forge import ModelExport, current_task_context


def train(epochs: int) -> ModelExport:
    print("Trainign model")
    out = current_task_context().workdir / "model"
    out.mkdir()
    (out / "weights.txt").write_text(f"epochs={epochs}\n", encoding="utf-8")
    return ModelExport(out)


def evaluate(model: ModelExport) -> dict[str, str]:
    raise ValueError("Missing score formula")
```

`pipeline.yaml`
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: train-and-evaluate
steps:
  train:
    operation: {python: ./steps.py:train}
    inputs: {epochs: 3}
    cache: reuse
  evaluate:
    operation: {python: ./steps.py:evaluate}
    inputs: {model: step://train/result}
```

Run the pipeline:

```bash
forge run pipeline.yaml --run-id first
```

`train` finishes and saves the model, then `evaluate` fails and exits with status 1.

## Preview and confirm the carry

Fix `evaluate` and fix the typo in `train` (`"Trainign model"` to `"Training model"`):

`steps.py`
```python
from mivern_forge import ModelExport, current_task_context


def train(epochs: int) -> ModelExport:
    print("Training model")
    out = current_task_context().workdir / "model"
    out.mkdir()
    (out / "weights.txt").write_text(f"epochs={epochs}\n", encoding="utf-8")
    return ModelExport(out)


def evaluate(model: ModelExport) -> dict[str, str]:
    weights = (model.path / "weights.txt").read_text(encoding="utf-8").strip()
    print(f"Evaluating {weights}")
    return {"weights": weights}
```

Ask Forge to carry `train` from run `first` into a new run `second`:

```bash
forge run pipeline.yaml --run-id second --carry train=first
```

Forge prints a preview, starts nothing, and exits with status 1 (paths shortened):

```text
forge: Carrying a result needs a confirmation. Nothing was started.
Carry train from run first, made today 00:20
  Changed since then:
    code_sha256
      .../steps.py  f7c9f146235f to 08e3ad3371c8
  Files: verified
These steps will not run.
To accept exactly this, run the command below. Replace TEXT with your reason.
forge run .../pipeline.yaml --run-id second --carry train=first --confirm d7af6496333a --reason TEXT
```

The preview names the source run and what changed since then, including changed code files with digests and changed packages. It also lists any untraced files and says whether Forge verified the files. Steps before a carried step come along too, because their outputs made the carried result. The preview lists those steps and says why. When Forge cannot follow all code of a step, it prints `Forge found no change in the code it can follow.` and names the reason.

You can repeat `--carry STEP=RUN` to carry several steps. Running `forge plan pipeline.yaml --workspace .forge --carry train=first` prints the same preview and changes nothing in the workspace.

Replace `TEXT` with your reason and run the printed command:

```bash
forge run pipeline.yaml --run-id second --carry train=first --confirm d7af6496333a --reason "Fixed typo in log message only"
```

Forge takes the verified model from `first` and runs only `evaluate` (timestamps vary):

```text
forge: 00:20:37 Run second of pipeline train-and-evaluate, 2 steps
forge: 00:20:37 ✓ train     carried   from run first
forge: 00:20:37 · evaluate  started   in this process
Evaluating epochs=3
forge: 00:20:37 ✓ evaluate  done      in 0.01s
forge: 00:20:37 ✓ Run second succeeded in 0.02s, 1 step carried and 1 done

Results of the last steps
  evaluate  result  .forge/artifacts/attempts/82f7d8c3276e4c81895ca896ba6f97ce/result
→ forge show second
```

## Inspect the carried step

Forge saves your reason with the run. Check what changed and why `train` did not run:

```bash
forge explain second train
```

Output (path shortened):

```text
second  train  succeeded
The result was carried from run first.
  Reason: Fixed typo in log message only
It keeps the result key that it got in run first.
Changed since run first:
  code_sha256
    .../steps.py  f7c9f146235f to 08e3ad3371c8
```

`forge show second` marks the step with `carried from run first`. `forge compare` lists carried steps above the scores when comparing two runs. When ranking runs or parts, it lists them below the table. If a release contains a carried model or dataset made by earlier code or packages, `forge release` adds one sentence to the card. The card does not name the run or your reason.

## Keep the finished parts of a step with each

A step that [runs once for each value of a list](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file) carries its results part by part. Each part that has a valid result in the earlier run keeps it. New values, failed parts and parts that did not finish run.

You need this most often after an upgrade of Forge. The Forge version is part of every result key, so a new run would clean all files again. `--resume` also refuses a run that another version started, so a carry is the way to go on after an interrupted run.

This example uses the folder from [Run a step for each file](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file). Run `first` cleaned three files with Forge 0.3.0. After the upgrade there is one new file:

```bash
echo "A new file runs on its own" > raw/d.txt
forge run clean_files.yaml --run-id second --carry clean=first
```

Forge prints a preview, starts nothing, and exits with status 1 (path shortened):

```text
forge: Carrying a result needs a confirmation. Nothing was started.
Carry the parts of clean from run first
  3 of its 3 parts have a result that this run can take
  A value that has none of these results runs. Forge knows how many when files is done
  3 parts made in run first, today 13:06
    Changed since then:
      environment_sha256
        mivern-forge  ["0.3.0 (69f11f0eb01e)"] to ["0.4.0.dev0 (73fa485609fc)"]
  Files: verified
To accept exactly this, run the command below. Replace TEXT with your reason.
forge run .../clean_files.yaml --run-id second --carry clean=first --confirm 0b165493fd14 --reason TEXT
```

Parts that the same code and packages made are one group, also if several earlier runs made them.

The step `files` makes the list, and it runs again to find new files. So the preview cannot say yet how many parts will run. It gives exact numbers, such as `3 of 4 values take a result, and 1 run`, if the list is written in the pipeline or if you also carry the step that makes it.

Run the printed command with your reason. Forge takes three results and cleans only the new file (timestamps vary):

```text
forge: 13:06:14 Run second of pipeline clean-files, 3 steps
forge: 13:06:14 · files   started   in this process
forge: 13:06:14 ✓ files   done      in 0.01s
forge: 13:06:14 · clean   running   4 parts
forge: 13:06:14 ✓ clean   carried   3 of 4 parts from run first
forge: 13:06:14 ✓ clean   done      4 parts in 0.04s
forge: 13:06:14 · corpus  started   in this process
forge: 13:06:14 ✓ corpus  done      in 0.01s
forge: 13:06:14 ✓ Run second succeeded in 0.08s, 3 steps done
```

`forge explain second clean` counts the parts, prints your reason and shows what changed:

```text
second  clean  succeeded
The step has 4 parts. 3 were carried from run first and 1 ran in this run.
  Reason: Forge does not change the cleaning
Changed since run first:
  environment_sha256
    mivern-forge  ["0.3.0 (69f11f0eb01e)"] to ["0.4.0.dev0 (73fa485609fc)"]
  upstream
    files  6b4d8c6036a2 to bd95f967db89
  upstream_artifacts
    file  04c1bb9fdfd9 to 8095468ebd24
```

The last four lines say that `files` made another list. Add `--part 0` to compare one part with the run that made its result.

These rules apply to the parts:

- A part finds its result by its value, parameters and inputs. Its position in the list does not matter. Equal values share one result.
- In a chain of steps with `each`, carrying the later step brings the parts of the earlier one along. A later part keeps its result only if the earlier part that it read keeps its result too.
- You can carry a step that read all parts, such as `corpus`. All parts and their list then come along, so Forge does not look for new files. If a part has no valid result or a list in the pipeline changed, Forge refuses. Carry `clean` instead, and let `corpus` run.
- The confirmation code stands for the results that the run can take. It does not stand for how many parts run. If the new list is not empty and none of its values has a carried result, Forge starts no part and stops. An empty list finishes with no parts.
- If a file of a part on this machine is damaged, the preview leaves the part out, names it, and the part runs. If the damage comes after the preview, Forge finds it before it starts another part, starts none and names the damaged ones. Preview the carry again for a new run.
- For files on a Modal Volume or in an R2 bucket, Forge checks before it starts another part only that each one is there with its size. It checks the content when a step or you read the file. If a file changed and kept its size, new parts can already have run and cost money by then.
- A part of the earlier run can still run on Modal or Vast.ai. The preview names the values of such parts, because the new run would start the same work again and you would pay twice. If the preview knows the new list, it leaves out values that are no longer in it. Run `forge cancel` for the earlier run first.

## Carry a result in Python

With the same `steps.py` and run `first` in `.forge`, save `run_carry.py`:

```python
from pathlib import Path

from mivern_forge import Pipeline, Step
from steps import evaluate, train

fit = Step("train", train, {"epochs": 3}, cache="reuse")
score = Step("evaluate", evaluate, {"model": fit.output})
pipeline = Pipeline("train-and-evaluate", [fit, score], base_dir=Path(__file__).resolve().parent)

preview = pipeline.preview_carry({"train": "first"}, workspace=".forge")
print(preview)

result = pipeline.run(
    ".forge",
    run_id="third",
    carry={"train": "first"},
    confirm=preview.code,
    reason="Fixed typo in log message only",
)
print(result["evaluate"].value)
```

Run `python run_carry.py` (path shortened):

```text
Carry train from run first, made 2026-12-26T05:20:35.605672+00:00
  Changed since then:
    code_sha256
      .../steps.py  f7c9f146235f to 08e3ad3371c8
  Files: verified
These steps will not run.
Confirmation code: d7af6496333a
Evaluating epochs=3
{'weights': 'epochs=3'}
```

This script confirms right away to stay short. In your own work, print the preview and read it first, then pass its code in a second call.

Calling `pipeline.run` with `carry` and a missing or old `confirm` code raises `CarryNotConfirmed` without starting any step.

## Rules and limits

- Only code and environment may differ between the source run and the new plan. Forge refuses a carry if a parameter changed or a function moved to another file.
- The confirmation code stands for exactly the carried steps and results in the preview. After another edit to a carried step, the old code no longer matches. Forge prints a new preview and starts nothing. An edit to a later step, such as `evaluate`, keeps the code. If a carried file is damaged, Forge refuses to use it and does not run the step in its place. For a step with `each`, see [the rules for parts](https://docs.mivern.ai/forge/guides/carry-a-result#keep-the-finished-parts-of-a-step-with-each).
- The carry holds for one new run. A later run without `--carry` does not use it. A run ID that already exists cannot take a carry, and a result from another workspace cannot be carried.
- To resume a carried run, pass its run ID and `--resume` without `--carry`. Forge reads the carried steps from the saved plan.
- With a Modal or Vast.ai profile, the matching `--allow-modal` or `--allow-vast` flag is still required even when every remote step is carried. A carried remote step starts no job. Files on a Modal Volume or R2 bucket show as `at a provider, unchecked` in the preview. The run checks that they are there with their sizes, and checks the content when a step reads them.

See [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery), [`forge run`](https://docs.mivern.ai/forge/reference/cli/run), [`forge plan`](https://docs.mivern.ai/forge/reference/cli/plan), and [Pipelines, steps and compute](https://docs.mivern.ai/forge/reference/python/pipelines) for full option details.
