---
title: Run a Forge pipeline from a notebook
description: Write Forge steps to a Python file from Jupyter, run them in a cell, and open a saved result.
---

Run the cells in a Jupyter kernel that has [Forge installed](https://docs.mivern.ai/forge/getting-started/install). Start in an empty working folder. Write the step to a Python file so Forge can read and hash its source.

## Write and run the step

In the first cell, save the function as `steps.py`:

```python
%%writefile steps.py
def double(value: int) -> int:
    return 2 * value
```

In the next cell, import the module and run a pipeline:

```python
import steps
from mivern_forge import Pipeline, Step, Workspace

double = Step("double", steps.double, inputs={"value": 4}, cache="reuse")
Pipeline("notebook-demo", [double]).run("runs", run_id="first")
```

Read the verified saved result from the workspace in another cell:

```python
print(Workspace("runs").result("first", "double").value)
```

```text
8
```

## Edit a step

After rerunning `%%writefile` with a changed function, reload the module before rebuilding the step and pipeline. Use a new run ID for the new source:

```python
import importlib

importlib.reload(steps)
double = Step("double", steps.double, inputs={"value": 4}, cache="reuse")
Pipeline("notebook-demo", [double]).run("runs", run_id="edited")
```

You can also restart the kernel and rerun the import and pipeline cell with the new run ID. Restart the kernel after you change a helper module or a constant that the step uses. For details, see [Identity](https://docs.mivern.ai/forge/concepts/identity) and [the reload error in Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting#loaded-python-code-has-changed-source-reload-it).
