# Using Forge outside the monorepo

Forge can be installed as a Python package without Embed. Python pipelines use
functions and adapter methods directly; YAML names the same behaviors and lets the
`forge` command load them. Neither interface requires an application registry.

The examples below use an ordinary directory outside this checkout. They do not
create a sample project, install Embed, or depend on `PYTHONPATH`.

## Install the distribution

Build the current package from the package checkout root. Replace `/absolute/dist` with
an output directory outside the checkout:

```bash
uv build --no-sources --out-dir /absolute/dist
```

This builds a source distribution and wheel. It does not publish either to PyPI.
In your own directory, create a fresh environment and install the actual wheel:

```bash
uv venv .venv
uv pip install --python .venv/bin/python \
  /absolute/dist/mivern_forge-0.1.0-py3-none-any.whl
.venv/bin/forge --help
```

The base install needs Pydantic and PyYAML. Add only the integrations you need:

| Extra | Adds |
| --- | --- |
| `pandas` | Pandas and Arrow dataset support |
| `sentence-transformers` | The Pandas extra, Sentence Transformers, datasets and accelerate; their dependencies include Torch |
| `modal` | The separately pinned Modal SDK |

For example, install the training integration into the same environment with:

```bash
uv pip install --python .venv/bin/python \
  '/absolute/dist/mivern_forge-0.1.0-py3-none-any.whl[sentence-transformers]'
```

Dependency installation can download large runtime packages. Choose the appropriate
CPU or GPU Torch distribution for your platform before training. The repository's
workspace dependency settings do not configure a separately installed wheel.
Network access during installation is separate from model acquisition and execution.

## One complete Python file

Save this as `core.py`. It needs only the base installation:

```python
"""A complete application using only Forge's base installation."""

import json
from pathlib import Path

from mivern_forge import Pipeline, Step


def add(left: int, right: int) -> int:
    return left + right


def double(value: int) -> int:
    return value * 2


def make_pipeline() -> Pipeline:
    summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True)
    doubled = Step(
        "doubled", double, inputs={"value": summed.output}, cache="reuse", replay_safe=True
    )
    return Pipeline("standalone-core", [summed, doubled], base_dir=Path(__file__).parent)


if __name__ == "__main__":
    result = make_pipeline().run("./core-runs", run_id="first")
    print(
        json.dumps(
            {
                "status": result.status,
                "value": result["doubled"].value,
                "path": str(result["doubled"].path),
                "ref": result["doubled"].ref.model_dump(mode="json"),
            }
        )
    )
```

Run it from that directory:

```bash
.venv/bin/python core.py
```

The value is `10`. Forge publishes each result as a verified artifact. `.value`
loads its supported Python representation after verification, `.path` opens its
verified local payload directory, and `.ref` identifies the committed artifact.
They are accessed through `result[step]` or `result["step_name"]`.

Run the command again to reattach to the same completed run and verify its outputs.
Keep the code, inputs and environment unchanged for that run ID. Changed code or
inputs require a new run ID. `cache="reuse"` also permits verified reuse in another
run; `replay_safe=True` declares that these particular pure functions may run again.
Those settings are not appropriate defaults for every operation or trainer.

## The matching file interface

Keep `core.py` and save this as `core.yaml` beside it:

```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: standalone-core
steps:
  sum:
    operation: {python: ./core.py:add}
    inputs: {left: 2, right: 3}
    cache: reuse
    replay_safe: true
  doubled:
    operation: {python: ./core.py:double}
    inputs: {value: step://sum/result}
    cache: reuse
    replay_safe: true
```

```bash
.venv/bin/forge plan core.yaml --workspace yaml-runs
.venv/bin/forge run core.yaml --workspace yaml-runs --run-id first
.venv/bin/forge run core.yaml --workspace yaml-runs --run-id first
```

CLI output is JSON containing artifact references; it does not return live Python
objects. To retrieve the verified value from this YAML pipeline in Python:

```python
from mivern_forge.config import load_pipeline

result = load_pipeline("core.yaml").run(workspace="yaml-runs", run_id="first")
print(result["doubled"].value)
```

The Python and YAML examples use separate workspaces. Equivalent results do not
promise identical run or plan identities across separately authored interfaces.
`step://sum/result` creates a data dependency. Use `needs: [sum]` for ordering
without passing a value; independent branches can run with a larger local
`concurrency`. YAML Python references are explicit trusted imports, not a sandbox.

The executable versions are [core.py](../examples/standalone/core.py)
and [core.yaml](../examples/standalone/core.yaml).

## Dataset adapters and MiniLM training

Use [the complete learning Python file](../examples/standalone/learning.py)
and [its matching YAML](../examples/standalone/learning.yaml) with the
training extra installed. Copy [the authored CSV](../examples/learning/minilm-smoke/data/train.csv)
as `train.csv` beside them. These files use Forge's Pandas and Sentence Transformers
adapters, without Embed. The Python file includes an ordinary inference function;
the YAML imports that function and declares the same dataset and training adapter
calls. The surrounding repository is not a runtime dependency.

The division of responsibility is:

- `PandasAdapter` reads bounded, pinned CSV bytes and supplies reusable dataset
  operations. An ordinary function can transform its DataFrame output.
- `DatasetBinding(source=..., fields={...})` reconciles physical column names with
  a consumer's semantic roles. For a pair dataset, map `query` to your question
  column and `positive` to its matching document column. Extra physical columns
  need not be renamed or deleted in the original dataset.
- `TrainingRequest(dataset=..., recipe={...})` supplies the dataset binding and
  optimization settings to `SentenceTransformersAdapter.train`. The adapter owns
  conversion, supported loss selection, optimization and safe model export.
- Dataset preparation can be an explicit upstream function or adapter operation.
  Inline `Preparation` and runtime `Resolve` bindings are also available when a
  consumer needs preprocessing or column names determined from metadata; see
  [Dataset bindings](forge-dataset-bindings.md).

A training recipe changes parameters, not the adapter implementation. Supported
objectives include pairs (`mnrl`), pairs with one text negative
(`mnrl_hard_negatives`), and triplets (`triplet`). Their role requirements are
checked before native training. They do not silently select negatives or discard
incompatible columns.

The trainer requires an existing local Sentence Transformers model directory.
Passing a Hub model name does not trigger an implicit download. For this exercise,
copy [prepare_model.py](../examples/learning/minilm-smoke/prepare_model.py) and
[model.lock.json](../examples/learning/minilm-smoke/model.lock.json) together into
your directory, then explicitly prepare its pinned public MiniLM:

```bash
.venv/bin/python prepare_model.py --destination ./model --download
```

This helper permits only its pinned 11 files, totaling 91,578,415 bytes. Without
`--download`, it only verifies an existing exact initialization. Alternatively,
provide your own verified local model and use its path in the adapter configuration.
The trainer pins admitted local model bytes during binding and rechecks them before
training. Keep initialization, generated artifacts and workspace paths separate.

Run offline after dependency installation and model preparation:

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
.venv/bin/python learning.py
```

The Python file prints the verified model path/reference and an inference report
for two finite, normalized, 384-dimensional embeddings. To run the YAML instead,
keep `learning.py` beside it and use the same offline environment settings:

```bash
.venv/bin/forge run learning.yaml --workspace yaml-learning-runs --run-id first
```

This uses a separate workspace, so it starts its own training task.

Training is non-replayable with `cache="never"`. Reattaching to a completed,
unchanged run verifies its outputs; a new run normally trains again. Pipeline
resume does not restore Sentence Transformers optimizer state automatically.

## Moving the graph to Modal

The graph can retain the same dataset, mapping and training behavior. Its execution
configuration must describe an actual remote environment: a digest-pinned image
containing the matching installed Forge package and application code, an existing
Volume v1, staged resource/model files, admitted mounted paths, resource limits and
an absolute deadline. Python references must name code in that image: use an
installed module reference or an explicitly admitted absolute image path in place
of the local `./learning.py` reference.

See [the complete Modal configuration](forge-modal-configuration.md) and
[the MiniLM template](../examples/learning/minilm-smoke/pipeline.modal.yaml.example).
Launch with `forge run pipeline.yaml --allow-modal` only after reviewing the exact
configuration and allocation. Remote planning may itself launch a worker.

Local paths do not become Modal storage by changing an executor name. Resources
must already be staged remotely, and remote artifact references are not readable
as laptop directories. Storage and mounted publication belong to the executor's
environment. Reattach with the same YAML, controller workspace, run ID and deadline;
an ambiguous submission must be reconciled before replacement work is considered.

The [bounded live CPU evidence](validation/forge-minilm-modal-completion.md) covers the existing
sample's dataset preparation, two optimizer steps, inference and fresh-worker
verification. It does not validate production capacity, GPU placement, model
quality or live checkpoint recovery.

## Installed-package validation

On 2026-10-31, Forge's source distribution was built offline, rebuilt into a wheel,
and installed noneditably into two fresh environments outside the checkout. The
base environment contained seven distributions and no Embed, Pandas, Torch or
Modal. The second installed the training and Modal extras, with 78 distributions;
neither inherited system site packages or repository import paths. Dependency
compatibility checks passed for both.

The four acceptance cases passed in 30.79 guarded seconds, peaking at
1,236,287,488 bytes of process-tree RSS under 120-second, 2-GiB memory and 1-GiB
disk-growth bounds. They exercised the exact complete files linked above:

- Base Python and YAML execution, console/module entry points, verified result
  access, same-run reattachment and corrupt-value refusal.
- Real CPU MiniLM optimization through both interfaces, role mapping from the
  unchanged physical columns, model publication and finite normalized inference.
  A native safetensors comparison confirmed learned tensors changed. Reattachment
  created no new training work directories; corrupt model output failed without
  automatic replay. Initial model pins remained unchanged.
- Modal document selection in the base-only environment, without importing
  application code, data, ML libraries or the SDK. Missing launch authority was
  rejected before creating controller state; no provider call was made.

During execution, Embed imports and Python socket connections were explicitly
blocked and Hugging Face offline flags were enabled. Initialization reused an
existing exact pinned copy; no model was downloaded. Dependency installation used
bounded package acquisition where the cache lacked Pandas, with versions recorded
in the [machine-readable evidence](validation/forge-standalone-validation.json). This checks
the recorded versions and macOS/Python 3.12 environment, not every allowed
dependency combination or platform. Native imports make the learning check heavier
than ordinary dataset-only tests.

The broader Forge/legacy-pipeline selection passed 1,065 tests with five skips:
three new installed-environment cases passed separately above, while two existing
opt-in native tests were not enabled in that broad run. Strict scoped mypy passed
the three new Python files, with optional third-party runtimes retained as checker
boundaries; Ruff and Python 3.11 grammar checks passed. Independent static review
found no actionable issues. Generated test workspaces were removed afterward;
their artifact references are not retained as usable outputs.

To repeat the installed-package cases, point the tests at separately prepared
external environments and the exact model directory:

```bash
MIVERN_FORGE_BASE_PYTHON=/absolute/base-env/bin/python \
MIVERN_FORGE_LEARNING_PYTHON=/absolute/learning-env/bin/python \
MIVERN_FORGE_MINILM_MODEL=/absolute/prepared-model \
python -m pytest -q tests/test_distribution.py
```

The tests do not create environments, acquire models or enable live execution.
Use equivalent resource guards for the real learning check. No PyPI publication,
new Modal deployment, model quality or production capacity is implied.
