# Identity

Forge assigns content-based identities to plans, steps, code, environments, and runs. Those identities decide when Forge can safely reuse a verified artifact and when a change requires fresh execution under a new run ID.

## Plan keys

When Forge compiles a local pipeline, it builds a canonical snapshot and hashes it with SHA-256 over sorted, compact, UTF-8, finite JSON. That digest is the `plan_key`.

The compiled snapshot includes:

- The internal compiled API version (`mivern.pipeline/v1`).
- Every step name.
- Each step's operation name, code digest (`code_sha256`), environment digest (`environment_sha256`), and typed input and output port contracts.
- Bound semantic parameters (for callables, this includes the identity version, the function's file or installed module, its qualified name and its number among functions of that name, the class of a method's object, default values, values captured from an enclosing function, adapter configuration, and bound literal arguments).
- Input edges (`step://<step>/<port>`) and immutable input artifact identities (`artifact_id`, `kind`, and `contract`).
- Sorted ordering dependencies (`needs`).
- Each step's effective `cache` policy (`reuse` or `never`).
- The effective `replay_safe` flag of each callable step and each step with a compute request, after combining the step and adapter policies.

The compiled snapshot omits:

- The pipeline display `name`.
- YAML comments and key order.
- The `run_id` and local `workspace` path.
- `LocalExecutor` `concurrency`.
- Step `limits`. A limit accepts or refuses a finished output and never changes what the step computes.
- Physical input file paths, unless an operation explicitly records a path in its bound semantic parameters.

Changing `replay_safe` on a callable step or a step with a compute request changes `plan_key`, so the step needs a new run ID. It does not change the task key, so the new run can reuse the saved result. For a registered operation without a compute request, `replay_safe` is in neither key.

## Run IDs

A `run_id` names one logical run inside a workspace.

- If you omit `run_id` (or pass an empty string) on a local run, Forge derives `run-` plus the first 24 hex characters of `plan_key`. A suffix follows if [the running Python session can hold older code](#edits-in-a-running-python-session) than your files.
- Explicit run IDs must start with an ASCII letter or digit and may continue with letters, digits, dots, underscores, or hyphens.
- If you pass an existing `run_id` with a pipeline whose `plan_key` changed, Forge refuses to mix plans and raises `ValueError("Run ID already belongs to a different semantic plan; use a new run ID")`.

For built-in Modal profiles, the default logical run ID is `run-` plus the first 24 hex characters of the digest of the pipeline declaration (with its `deadline` removed) combined with the worker base path. The declaration includes any step `limits`, so setting or changing them gives a new default run ID on Modal. A directly constructed `ModalExecutor` without an explicit `run_id` hashes its full exported document and base path instead.

## Task keys

Within a run, each step receives a `task_key` derived from its operation identity, bound semantic parameters, and the actual verified immutable identities of its input artifacts by port. Shared cache lookup (`cache="reuse"`) matches on `task_key`, so two different pipelines in the same workspace can share an identical step output even when their overall `plan_key` differs.

Renaming a callable step changes its `task_key`, because Forge synthesizes the operation name from the step name (`python.<digest>@1`).

For a step with a compute request, the device type, GPU count, and precision are part of the result key, so a result from an `h100` is not reused on an `a100-80gb`. `cpu`, `memory`, `local_disk`, and `max_duration` are outside both the result key and the plan key, so you can change them and keep saved results, raise a limit and resume the same run if the step has `replay_safe=True`, or approve one more attempt with `forge retry` or `Pipeline.retry`. A step without `compute` keeps its existing key, and adding `compute` gives it a different key.

## Callable code identity

For a step made from a Python function or an adapter method, Forge reads the source files that the step uses and hashes them into `code_sha256`. It does not run them. An edit that the step can see runs it again, and other edits do not:

| Change | Effect on a step with `cache="reuse"` |
| --- | --- |
| A function that the step calls, in its own file or in a helper module | Runs again |
| A class, a constant or a decorated function in a file that the step reaches | Runs again |
| A default value of the step function | Runs again |
| A comment, a blank line, or a plain function that nothing in the step's code names | Reused |
| The project folder moved to another place | Reused |

Forge starts at the file that defines the function and follows every `import` into your own source, also through other helpers and inside functions. Installed packages belong to the [environment](#environment-identity). A package that you installed in editable mode counts as your own source if its folder is in the same Git repository as the pipeline or contains the pipeline.

Forge also records where the function comes from, its qualified name, typed defaults, values captured from an enclosing function, and adapter configuration or bound owner instance attributes inside its semantic parameters. Forge does not capture mutable module globals, so pass any value that changes behavior through `inputs`.

Step functions must live in a `.py` file. Forge refuses a function typed into a notebook cell or a Python prompt.

### Decorated functions and class methods

A step function can have decorators, such as a timer or a retry. Each decorator must use `functools.wraps`, so that Forge sees the parameters of your function. The step runs again if you change the function, the code of a decorator, or a setting such as the `3` in `@retry(3)`. Class methods also work as steps.

A decorator can hold numbers, text, functions, classes, and lists, tuples or dictionaries of these. Some decorators hold another object, such as a client, a logger or the policy object of a retry library. Forge cannot tell when such an object changes, so it refuses to plan the step and names the type of the object. It also refuses a step made with `functools.partial` or `functools.lru_cache`, and an object with `__call__`. In each case, write a plain function that calls it. Use the plain function as the step:

```python
@retry_policy
def fetch(url: str) -> str: ...


def download(url: str) -> str:
    return fetch(url)


step = Step("download", download, inputs={"url": "https://example.com/data"})
```

Forge follows `download` to `fetch` and to the line that made `retry_policy`. An edit to any of them runs the step again.

### Files that Forge cannot find

Some code or data is found only while the step runs. List such files in `code_dependencies`:

- A file loaded with a computed `import_module`, `exec`, `eval`, `runpy`, or by its path.
- A script that the step starts in a new process. Forge follows the imports of a listed Python script.
- A configuration file that the step opens by its path.

A listed file counts as a whole. In Python, `code_dependencies` accepts `Path` objects resolved from the current working directory during `Step` construction. In YAML, `code_dependencies` strings resolve relative to the YAML file.

If the step's code uses a call from the first bullet above and lists no file, Forge cannot tell which code runs. The step then always runs, and other runs do not reuse its result. If the step has `cache="reuse"`, `forge plan` names the line and says what to list. If the step needs no other file, list the file that defines it.

If a step with `cache="reuse"` starts a process and lists no file, `forge plan` prints a warning. Reuse stays on.

When a step with a compute request loads one of your files that Forge did not find during planning, the step still succeeds. Forge does not offer that result to other runs and adds a `warning` event naming those files. List them in `code_dependencies`.

## Environment identity

Forge computes `environment_sha256` from the Python implementation, version and `-O` level, the operating system, the machine type, and the name and version of every installed package. Adding, removing or upgrading any package therefore runs every callable step again. This works the same with uv, pip, Poetry and conda, and needs no lockfile.

Some packages can change without a new version. For these, Forge adds the Git commit, the archive digest, or a digest of the installed files. An editable package that is not your own source counts with every file in its folder that Git does not ignore. A Forge checkout counts in the same way.

The digest does not cover system libraries, GPU drivers, environment variables, or a file that you edited by hand inside an installed package. If a step depends on one of these, pass it as an input.

`packages` on a step or an adapter does not change the digest. Forge refuses to plan a step when a package named there is not installed.

## Edits in a running Python session

A notebook or a long session can hold an older version of your code than the files on disk. Forge compares the two before it plans a step and again before the step runs.

- If a function or class in the code that counts for the step changed on disk and the old one is in memory, Forge stops with `Loaded Python code has changed source; reload it: <file>`. Reload the module and construct the `Pipeline` again to run the new code without reuse. Restart Python to run it with reuse.
- If a file changed after Python started and the functions still match, a constant in memory can be an old one. The step runs. Forge does not reuse a saved result for it, and other runs do not reuse its result. `forge explain` names the file if the step has `cache="reuse"`. Restart Python to get reuse back. The same holds if only an old copy of a class or function is left in memory, for example after you reloaded a helper but not the module that imports it. It also holds for an edit to a file in `code_dependencies`, because a module can read it when Python loads it, and for an edit to a library that you installed in editable mode from another folder.
- In both cases, the default run ID ends in a random suffix. Each run without a run ID is then a new run, also after a reload. If you chose the run ID yourself, choose a new one after a reload or a restart, because the old one still has the results of the old code.
- On a system that hides when Python started, such as a container without `/proc`, Forge cannot tell whether a file changed. Every Python function or adapter step then runs without reuse, and the default run ID gets the random suffix.
- If Python loaded an old compiled file from `__pycache__`, the same rules hold. Delete that folder and restart Python.
- If the code on disk changes between planning and the start of the step, the run stops with `The code of step <step> changed after planning`. Start the run again.
- `Pipeline.to_document()` writes references to your files, not the code in memory. A pipeline that you export after an edit runs the files as they are when it is loaded.

Forge does not detect these changes while Python runs. Restart Python after them:

- You upgrade an installed package.
- You edit an editable library from another folder after the run started.
- You delete a file of such a library.
- You point a symbolic link to another file.

## Names that identity needs

Forge knows an object by the name of its class. If a module does not hold the class under that name, Forge cannot tell it from another class. That happens when a second class takes the name, or when a function makes the class. The step then runs without reuse, and the default run ID gets a random suffix. Define the class at the top of the module, with a name of its own.

Results do not depend on how you load a file. A step that returns or saves `__name__` or `__module__` can therefore reuse a result that holds the name from another way of loading. Do not put these names in a result.

## Related pages

- [Pipelines, steps, and runs](pipelines-steps-runs.md)
- [Artifacts](artifacts.md)
- [Reuse and recovery](reuse-and-recovery.md)
