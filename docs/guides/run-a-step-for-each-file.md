---
title: Run a step for each file
description: Run one step once per item of a list, keep each finished result on its own, and rerun only failed or changed files.
---

You have a folder of 2,000 raw text files, and cleaning them takes hours. If one step cleans the whole folder, one bad file stops everything. Adding one new file also starts all the work over.

With `each`, you write the step for one file, and Forge runs it once for every value in a list. Each part keeps its own saved result. If one file fails, the other parts still finish. After you fix that file or add a new one, a new run cleans only the changed or new files. Forge reuses the rest.

## Run a step for each file in Python

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/run-a-step-for-each-file` to a working folder and run every command below from there.

The folder has three small text files under `raw/`. The pipeline lists them, cleans each file on its own, and joins the cleaned files into one corpus.

[`examples/how-to/run-a-step-for-each-file/clean_files.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-for-each-file/clean_files.py)
```python
import sys
from hashlib import sha256
from pathlib import Path

from mivern_forge import FileExport, Pipeline, Step, current_task_context

RAW = Path(__file__).parent / "raw"


def digest(data: bytes) -> str:
    return sha256(data).hexdigest()[:16]


def list_files() -> list[dict[str, str]]:
    # The digest gives a changed file a new value, so Forge does not reuse its old result.
    return [
        {"name": path.name, "digest": digest(path.read_bytes())}
        for path in sorted(RAW.glob("*.txt"))
    ]


def clean(file: dict[str, str]) -> FileExport:
    data = (RAW / file["name"]).read_bytes()
    if digest(data) != file["digest"]:
        raise ValueError(f"{file['name']} changed after Forge listed it. Start a new run")
    lines = [" ".join(line.split()) for line in data.decode("utf-8").splitlines()]
    kept = [line for line in dict.fromkeys(lines) if line]
    if not kept:
        raise ValueError(f"{file['name']} has no text")
    path = current_task_context().workdir / "clean.txt"
    path.write_text("\n".join(kept) + "\n", encoding="utf-8")
    return FileExport(path)


def join(parts: list[Path]) -> FileExport:
    path = current_task_context().workdir / "corpus.txt"
    with path.open("w", encoding="utf-8") as corpus:
        for part in parts:
            with part.open(encoding="utf-8") as lines:
                corpus.writelines(lines)
    return FileExport(path)


def main() -> None:
    files = Step("files", list_files)
    cleaned = Step("clean", clean, each={"file": files.output}, replay_safe=True, cache="reuse")
    corpus = Step("corpus", join, inputs={"parts": cleaned.output})
    pipeline = Pipeline(
        "clean-files", [files, cleaned, corpus], base_dir=Path(__file__).parent, concurrency=2
    )
    run_id = sys.argv[1] if len(sys.argv) > 1 else "first"
    result = pipeline.run("file-runs", run_id=run_id)
    print(result[corpus].value.path.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
```

Run the script:

```bash
python clean_files.py
```

```text
Forge runs steps
A step makes one result
Each file is one part
The last step joins the parts
```

Each part keeps its own saved result, keyed by the value in the list rather than its position. With `cache="reuse"`, a later run reuses any part whose value, code, parameters, and environment match.

That is why `list_files` returns both the file name and a content digest. If the list held only file names, editing `b.txt` would keep the same value and Forge would reuse the old result. A digest gives a changed file a new value, so Forge cleans it again.

The list can also stand directly in the pipeline as a literal list instead of coming from an earlier step.

## Write the same pipeline in YAML

[`examples/how-to/run-a-step-for-each-file/clean_files.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-for-each-file/clean_files.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: clean-files
executor: {type: local, concurrency: 2}
steps:
  files:
    operation: {python: ./clean_files.py:list_files}
  clean:
    operation: {python: ./clean_files.py:clean}
    each: {file: step://files/result}
    replay_safe: true
    cache: reuse
  corpus:
    operation: {python: ./clean_files.py:join}
    inputs: {parts: step://clean/result}
```

`each: {file: step://files/result}` runs `clean` once for each value returned by `files`. `corpus` receives the cleaned files as a list of paths in the same order.

## Plan and run it

Plan the pipeline first, then run it:

```bash
forge plan clean_files.yaml
forge run clean_files.yaml --run-id first
```

Because the list comes from `files`, `forge plan` prints a note on stderr before the plan JSON:

```text
forge: clean runs once for each value of file in the result of files. Forge knows the number when files has a result
```

Running `first` cleans all three parts, two at a time, and joins them (timestamps and path vary):

```text
forge: 01:41:56 Run first of pipeline clean-files, 3 steps
forge: 01:41:56 · files   started   in this process
forge: 01:41:56 ✓ files   done      in 0.02s
forge: 01:41:56 · clean   running   3 parts
forge: 01:41:56 · clean   running   1 of 3 parts done
forge: 01:41:56 · clean   running   2 of 3 parts done
forge: 01:41:56 ✓ clean   done      3 parts in 0.12s
forge: 01:41:56 · corpus  started   in this process
forge: 01:41:56 ✓ corpus  done      in 0.02s
forge: 01:41:56 ✓ Run first succeeded in 0.18s, 3 steps done

Results of the last steps
  corpus  result  .forge/artifacts/attempts/f95e6a6b7e42438785d3cebb81d9fe52/result
→ forge show first
```

If the files are large, pass [`--prune-work`](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run) to `forge run` so Forge deletes each part's working copy as soon as it checks the saved result.

## When a file fails

Empty `raw/b.txt` and start a new run `one`:

```bash
: > raw/b.txt
forge run clean_files.yaml --run-id one
```

Part `1` fails, and Forge exits with status `1`. The other two parts still finish, while `corpus` does not start (timestamps vary):

```text
forge: 01:41:57 Run one of pipeline clean-files, 3 steps
forge: 01:41:57 · files   started   in this process
forge: 01:41:57 ✓ files   done      in 0.02s
forge: 01:41:57 · clean   running   3 parts
forge: 01:41:57 · clean   running   1 of 3 parts done
forge: 01:41:57 ✗ clean:1  failed    after 0.02s
forge: 01:41:57 · clean   running   2 of 3 parts done
forge: 01:41:57 ✗ clean   failed    1 of 3 parts of step clean failed.
forge: 01:41:57 · corpus  skipped   Forge did not start the step
forge: 01:41:57 ✗ Run one failed in 0.08s, 1 step done
forge: Step clean failed. 1 of 3 parts of step clean failed.
  Part 1, {"name":"b.txt","digest":"e3b0c44298fc1c14"}. ValueError: b.txt has no text
2 parts have a saved result. Resume the run to start only the others. After a change of the list, use a new run ID, and it takes these results too. After a change of the step's code, every part runs again unless you carry these results.
  1 step has results
  1 step did not start: corpus
  → forge show one
  → forge retry one clean --part 1
  Changed the code? Start a new run instead
```

A failed part does not stop the others. By default, Forge stops the step after 10 different failed parts. To change that number, see [Choose how many parts may fail](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file#choose-how-many-parts-may-fail). `corpus` starts only when every part has a verified saved result.

Read the failed run with `forge show one` (or `forge status one` for counts only):

```bash
forge show one
```

```text
Run one  ✗ failed
Pipeline  clean-files
Started   today 01:41, last change today 01:41

  STEP    STATUS       TIME   WHERE
  files   ✓ succeeded  0.02s  this machine
  clean   ✗ failed
    3 parts, 1 failed, 2 succeeded
  corpus  · pending

clean:1, value {"name":"b.txt","digest":"e3b0c44298fc1c14"}, 1 attempt
  e16f901661834ec48c613c6dd887b961
    ✗ failed after 0.02s
    ValueError: b.txt has no text

→ forge show one --all
  Also shows result paths, keys and saved code.
```

The list inside a run never changes. After you fix `raw/b.txt`, start a new run ID so `files` reads the new digest and Forge reuses the unchanged files:

```bash
printf 'The file is good now\n' > raw/b.txt
forge run clean_files.yaml --run-id two
```

Run `two` cleans only `b.txt`, reuses the other two parts, and builds `corpus`. Check the summary with `forge explain`:

```bash
forge explain two clean
```

```text
two  clean  succeeded
The step has 3 parts. 1 ran in this run and 2 reused a saved result.
Changed since run one:
  upstream_artifacts
    file  623304884f31 to 854a3582d9e7
```

If a run failed without any change to your files or code, pass `--resume` with the same run ID. Forge then runs only the parts that have no result yet.

## Choose how many parts may fail

By default, Forge stops a step after `10` different failed parts, even if good files are still waiting. To finish every good file in one run, set `max_failed_parts` next to `each`. It takes an integer from `1` through `10,000`.

Set it higher than the number of failures you expect. With `max_failed_parts: 12`, the 12th failure stops the step, and files that have not finished yet stay undone.

```yaml
  clean:
    operation: {python: ./clean_files.py:clean}
    each: {file: step://files/result}
    max_failed_parts: 20
    replay_safe: true
    cache: reuse
```

The limit is not part of the plan or of any result key. If run `batch` stopped at the limit, raise the number and continue the same run:

```bash
forge run clean_files.yaml --run-id batch --resume
```

Forge keeps the saved results of the finished parts, runs the failed parts again, and starts the rest.

The step still fails if any part failed, and later steps wait until every part succeeds. The error shows the first 10 failures. This excerpt is from a run with 12 empty files and 3 good ones:

```text
forge: Step clean failed. 12 of 15 parts of step clean failed.
  Part 0, {"name":"bad-01.txt","digest":"e3b0c44298fc1c14"}. ValueError: bad-01.txt has no text
  ...
  Part 9, {"name":"bad-10.txt","digest":"e3b0c44298fc1c14"}. ValueError: bad-10.txt has no text
  And 2 more. forge show lists all of them with value and error
3 parts have a saved result. Resume the run to start only the others. After a change of the list, use a new run ID, and it takes these results too. After a change of the step's code, every part runs again unless you carry these results.
```

Run `forge show batch` to list every failed part with its value and error, or add `--json` for a script.

On Modal and Vast.ai, a failed part has already cost money. A higher limit can cost more when many parts fail.

### Raise the limit in Python

In Python, keep the pipeline in its own file. A change in `clean_files.py` counts as a change of the step's code, even if you edit only the limit. Forge then refuses to resume the run, and a new run cleans every file again.

Save this as `clean_batch.py` next to `clean_files.py`:

```python
import sys
from pathlib import Path

from clean_files import clean, join, list_files

from mivern_forge import Pipeline, Step

files = Step("files", list_files)
cleaned = Step(
    "clean",
    clean,
    each={"file": files.output},
    max_failed_parts=20,
    replay_safe=True,
    cache="reuse",
)
corpus = Step("corpus", join, inputs={"parts": cleaned.output})
pipeline = Pipeline(
    "clean-files", [files, cleaned, corpus], base_dir=Path(__file__).parent, concurrency=2
)
pipeline.run("file-runs", run_id="batch", resume="--resume" in sys.argv)
```

Start the run. If it stops at the limit, raise `max_failed_parts` in `clean_batch.py` and resume:

```bash
python clean_batch.py
python clean_batch.py --resume
```

This script saves its runs in `file-runs`, so pass that folder to `forge show`:

```bash
forge show batch --workspace file-runs
```

## Look at one part

Part positions start at `0`. In this example, part `0` is `a.txt`, part `1` is `b.txt`, and part `2` is `c.txt`.

Read the saved events for part `1` in run `one`:

```bash
forge logs one --step clean --part 1
```

```text
21	2026-12-26T06:41:57.346592+00:00	clean:1	started	e16f901661834ec48c613c6dd887b961
22	2026-12-26T06:41:57.364065+00:00	clean:1	failed	b.txt has no text
```

Because `clean` runs inside the Forge process, it records events only. `forge logs --output` needs a step with `compute`.

Check why part `0` reused a saved result in run `two`:

```bash
forge explain two clean --part 0
```

```text
two  clean:0  succeeded
Value: {"name":"a.txt","digest":"151880773c39a125"}
Forge reused a verified saved result.
The result comes from run first.
The result key is the same as in run one.
```

To retry a single failed part when the file itself did not change, pass `--part` to `forge retry`:

```bash
forge retry one clean --part 1
```

Forge approves part `1`, runs it first, and then continues like `forge run --resume`. In this walkthrough, `raw/b.txt` already changed after run `one` listed it. Running that command here fails with `ValueError: b.txt changed after Forge listed it. Start a new run`. That is why an edited file needs a new run ID instead of retrying the old run.

If the list has equal values, they share the part at the first position. Passing a later position shows that shared part and prints a note on stderr.

## Run a second step for each result

A second step with `each` can run once for each saved result of the first. Point its `each` at the first step's output so part `1` of `tokenize` reads the file that part `1` of `clean` made.

The example folder has a second pipeline that splits each cleaned file into words and counts them all:

[`examples/how-to/run-a-step-for-each-file/tokenize_files.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-for-each-file/tokenize_files.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: tokenize-files
executor: {type: local, concurrency: 2}
steps:
  files:
    operation: {python: ./clean_files.py:list_files}
  clean:
    operation: {python: ./clean_files.py:clean}
    each: {file: step://files/result}
    replay_safe: true
    cache: reuse
  tokenize:
    operation: {python: ./tokenize_files.py:tokenize}
    each: {shard: step://clean/result}
    replay_safe: true
    cache: reuse
  count:
    operation: {python: ./tokenize_files.py:count}
    inputs: {tokens: step://tokenize/result}
```

`tokenize` takes one cleaned file, and `count` takes the list of all the results:

[`examples/how-to/run-a-step-for-each-file/tokenize_files.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-for-each-file/tokenize_files.py)
```python
def tokenize(shard: Path) -> list[str]:
    return re.findall(r"[a-z0-9]+", shard.read_text(encoding="utf-8").lower())


def count(tokens: list[list[str]]) -> dict[str, int]:
    return {"files": len(tokens), "tokens": sum(len(part) for part in tokens)}
```

In Python, pass the output of the first step to `each` of the second, as `each={"shard": cleaned.output}`. The parameter needs the type of one result, such as `Path` for a file or `ModelExport` for a model. A wrong type fails when Forge plans the pipeline.

Run it after the runs above, then print the words of `b.txt`:

```bash
forge run tokenize_files.yaml --run-id tokens
forge get tokens tokenize --part 1 --json
```

```text
["the", "file", "is", "good", "now"]
```

`clean` is unchanged, so run `tokens` reuses its three saved results from run `two`. Change one file and run again:

```bash
printf 'Another good file\n' > raw/c.txt
forge run tokenize_files.yaml --run-id tokens-two
forge explain tokens-two tokenize
```

```text
tokens-two  tokenize  succeeded
The step has 3 parts. 1 ran in this run and 2 reused a saved result.
Changed since run tokens:
  upstream
    clean  c5d0d5eb0257 to 0448153980dc
  upstream_artifacts
    shard  ab37fc98f557 to 3965339c3601
```

Editing one file reruns only its own part in each step. Editing `tokenize` reruns no part of `clean`, and editing `clean` reruns both steps.

Forge shows a part of the second step with the value from the first list, so you can tell which file it belongs to:

```bash
forge explain tokens-two tokenize --part 0
```

```text
tokens-two  tokenize:0  succeeded
Value: {"name":"a.txt","digest":"151880773c39a125"}
Forge reused a verified saved result.
The result comes from run tokens.
The result key is the same as in run tokens.
```

These rules hold for such a chain:

- Forge starts the second step only after every part of the first step finishes.
- If a part of the first step fails, Forge still finishes its other parts and does not start the second step. After you fix the file, a new run reuses the finished parts of `clean` and then runs `tokenize`.
- If a part of the second step fails, the saved results of the first step stay. Run `forge retry <run> tokenize --part N` to approve that part and resume the run without repeating `clean`.
- If a saved result of the first step is missing or damaged, Forge runs that part again first.
- If each part of the first step returns a list, Forge passes that whole list to one part of the second step without splitting it. To run once per entry, add a step between them that joins the lists into one list.
- A chain can have more than two steps, and several steps can read the parts of the same step.

## Rules and limits

- The step must be a Python function.
- `each` names one parameter of that function.
- `replay_safe` must be `true` (`replay_safe=True` in Python).
- `concurrency` sets how many parts run at the same time, from `1` through `64`.
- The list holds at most `10,000` values and at most `1` MiB of JSON.
- Forge stops a step after `10` different failed parts by default. Equal values count as one part, and each step in a chain has its own limit.
- Set `max_failed_parts` (`1` through `10,000`) to change that limit without changing plan or result keys. See [Choose how many parts may fail](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file#choose-how-many-parts-may-fail) for resume rules and Modal or Vast.ai costs.
- Positions start at `0`, and equal values share the part at the first position. Dictionaries with the same entries in a different order count as different values.
- The list never changes inside a run. After a changed file, start a new run ID.
- After a code edit or a Forge upgrade, a new run repeats every part. If the change cannot alter the saved results, [carry the finished parts](https://docs.mivern.ai/forge/guides/carry-a-result#keep-the-finished-parts-of-a-step-with-each) into the new run.

See [Limits](https://docs.mivern.ai/forge/reference/limits) and [YAML schema](https://docs.mivern.ai/forge/reference/yaml-schema) for full field rules. For command options, see [`forge logs`](https://docs.mivern.ai/forge/reference/cli/logs), [`forge explain`](https://docs.mivern.ai/forge/reference/cli/explain), and [`forge retry`](https://docs.mivern.ai/forge/reference/cli/retry).

## When not to use each

Skip `each` in these cases:

- One step finishes fast anyway.
- The parts need each other's results, such as whole-corpus deduplication. Use a data engine inside one step instead, as in [Clean and deduplicate text with datatrove](https://docs.mivern.ai/forge/guides/clean-text-with-datatrove) or [Process data with Ray Data](https://docs.mivern.ai/forge/guides/process-data-with-ray).
- A costly model has to stay loaded between parts. Each part runs the step function on its own.
- You want to train on all parts as one table. Bind a sharded dataset instead, as in [Bind a dataset](https://docs.mivern.ai/forge/guides/bind-a-dataset).
