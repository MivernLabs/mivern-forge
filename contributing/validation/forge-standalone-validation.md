# Standalone package validation

## Installed-package validation

On 2026-10-31, Forge's source distribution was built offline, rebuilt into a wheel,
and installed noneditably into two fresh environments outside the checkout. The
base environment contained seven distributions and no Embed, Pandas, Torch or
Modal. The second installed the training and Modal extras, with 78 distributions;
neither inherited system site packages or repository import paths. Dependency
compatibility checks passed for both.

The historical acceptance cases passed in 30.79 guarded seconds, peaking at
1,236,287,488 bytes of process-tree RSS under 120-second, 2-GiB memory and 1-GiB
disk-growth bounds. They exercised the [standalone examples](https://github.com/MivernLabs/mivern-forge/blob/main/examples/standalone/README.md):

- Base Python and YAML execution, console/module entry points, verified result
  access, same-run reattachment and corrupt-value refusal.
- Real CPU MiniLM optimization through both interfaces, role mapping from the
  unchanged physical columns, model publication and finite normalized inference.
  A native safetensors comparison confirmed learned tensors changed. Reattachment
  created no new training work directories; corrupt model output failed without
  automatic replay. Initial model pins remained unchanged.
- Historical serial Modal document selection in the base-only environment, without importing
  application code, data, ML libraries or the SDK. Missing launch authority was
  rejected before creating controller state; no provider call was made.

During execution, Embed imports and Python socket connections were explicitly
blocked and Hugging Face offline flags were enabled. Initialization reused an
existing exact pinned copy; no model was downloaded. Dependency installation used
bounded package acquisition where the cache lacked Pandas, with versions recorded
in the [machine-readable evidence](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-standalone-validation.json). This checks
the recorded versions and macOS/Python 3.12 environment, not every allowed
dependency combination or platform. Native imports make the learning check heavier
than ordinary dataset-only tests.

The broader Forge/legacy-pipeline selection passed 1,065 tests with five skips:
the installed-environment cases passed separately above, while two existing
opt-in native tests were not enabled in that broad run. Strict scoped mypy passed
the three new Python files, with optional third-party runtimes retained as checker
boundaries; Ruff and Python 3.11 grammar checks passed. Independent static review
found no actionable issues. Generated test workspaces were removed afterward;
their artifact references are not retained as usable outputs.

To run the current installed-package cases, point the tests at separately prepared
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
