# Identity version 2

This page says when Forge runs a step again and when it reuses a saved result. The rules for a
local step are Done, with and without a compute request, and so are the keys that Forge plans for a
step in an image. Every new local run uses them and saves `identity_version` 2
([authoring.py, lines 344 to 656](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/authoring.py#L344-L656)). The
rules for a remote worker are Proposed and come with phase 3a. The labels and terms are explained
in [How to read this page](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#how-to-read-this-page) and
[Terms](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#terms).

The owner decided five rules behind the page. Four of them are Done. The installed packages stand
for the environment of a local step, `replay_safe` leaves the result key, and the trainer-visible
compute settings enter it while placement does not (Q3). The image digest enters it for a step that
runs in an image. The fifth is Planned and comes from issue #9. Forge sends a step's own source
files to a remote worker.

## What version 1 missed

Version 1 made the keys of every run up to commit `7fb442d`.

- It hashed the whole file that defines a step. A new comment or an edit to another function in that
  file ran the step again.
- It did not hash a helper module that the step imports, unless the user listed it in
  `code_dependencies`. An edit to such a helper reused the old result without a word.
- Its environment part covered the Python version, Forge, Pydantic, the packages that the user or an
  adapter names, and the packages of the data formats. An upgrade of any other package reused the
  old result.

## What the user sees

Planning the keys in both columns is Done. Running a step in an image is Planned.

| Change | Local step | Step in an image |
| --- | --- | --- |
| A helper that the step imports, directly or through another helper | Runs again | Runs again |
| A comment, a blank line, or a plain function that nothing in the step's code names | Reused | Reused |
| A class, a constant or a decorated function in a file that the step reaches | Runs again | Runs again |
| A default value of the step function | Runs again | Runs again |
| The order of the entries of a dictionary that the step gets | Runs again | Runs again |
| Any package added, removed or upgraded on the Forge machine | Runs again | Reused |
| A new image digest | Does not apply | Runs again |
| A new Forge version | Runs again | Runs again |
| The project folder moved to another place | Reused | Reused |
| A renamed callable step | Runs again, as today | Runs again, as today |
| `replay_safe` turned on or off | Reused under a new run ID | Reused under a new run ID |

"Reused" needs `cache="reuse"` on the step, as today.

## The parts of the result key

Forge computes the digest as today, over the operation, the semantic parameters and the input
identities ([tasks.py, lines 36 to 50](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/tasks.py#L36-L50)). The table
shows what version 2 puts in each part.

| Part | Callable step | Registered operation |
| --- | --- | --- |
| Name and ports | As in version 1. | As in version 1. |
| `code_sha256` | The digest from [Code](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#code). | The operation's own digest. Forge does not trace it. |
| `environment_sha256` on the Forge machine | The digest from [Environment](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#environment), with or without a compute request. | The operation's own digest. |
| `environment_sha256` in an image | A digest of the image digest and the Forge identity. | A digest of the operation's own digest, the image digest and the Forge identity. |
| Semantic parameters | `binding` and `callable` as in version 1, plus `identity` with the value 2. `policy` is gone, and with it `replay_safe`. `order` is there if a dictionary in one of the values is not in sorted order, see [Order of entries](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#order-of-entries). | As in version 1. |
| `compute` | Only with a compute request. A fourth field next to `operation`, `params` and `inputs`, with `world_size`, `device_type` and `precision`. A precision that is not set is `null`. | Same. |

- An input that is a list of step outputs has one port for each entry. The ports of the parameter
  `all` are `all.0`, `all.1` and so on, in the order of the list. The order and the number of
  entries therefore count for the key. A list of plain values stays one value in `binding`, as in
  version 1.
- A part of a step with `each` has the key of the same step with that one value as an input. If the
  value is the result of a part of another step with `each`, the parameter is a port with that one
  artifact, and not a value in `binding`. Neither the position nor the other parts count, so a
  changed value repeats only its own part in each step of the chain
  ([test_each_chain.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_each_chain.py)).
- `callable` no longer holds the bytecode fingerprint, because the code digest covers the function.
  The fingerprint held line numbers, so a line added above a function changed it. It also differed
  between Python versions.
- `callable` gets `origin`, which says where the function comes from. For the user's own source it
  is the file's path from the pipeline's folder, however Python loaded it. For an installed function
  it is the name of its module. `owner` names the class of a method's object in the same way,
  because an inherited method can use what that class defines. The type of a default value has the
  same form. If the module does not hold the class under its name, the key cannot tell it from
  another class. The step then takes and offers no saved result, and the default run ID gets a
  random suffix.
- `callable` also gets `index`. It tells apart two functions with the same qualified name in one
  file, such as two lambdas or a function that is defined twice. Forge numbers them from 0 in the
  order of the file and finds the right one by the line and column that Python keeps for the code.
  If it cannot find exactly one, the step takes and offers no saved result. Two lambdas with the
  same text on one line can share a number, because some Python versions compile them into one.
- `closure` holds the values that a function captured. A decorated function, or one that captured
  a value that JSON cannot hold, has `wrapper` instead. It describes the function that Forge calls
  first, with its origin, name, index, own default values, captured values and `__wrapped__`. It
  describes a captured function in the same way, so the entry goes down to the user's own function.
  Each value carries a tag for its type. A dictionary keeps its order, and a list that is held twice
  is told from two equal lists. Two settings that differ in Python therefore differ in the key
  ([identity_callable.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/identity_callable.py)).
- Forge refuses to plan a step whose function holds another kind of value, such as a client or a
  retry object, because it cannot tell when that object changes. A plain function that calls the
  decorated one works, because the code digest covers what the file says about the object.
- A class method has its class as `owner`. The code digest covers the attributes of the class.
- The training wrapper that Forge builds around an adapter follows the same rules. Its configuration
  holds `callable` in the new form. Forge traces from the adapter's own `train`, so the user's files
  are starting files, not listed ones ([lowering.py, line
  389](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/lowering.py#L389)).
- An input identity is that of the verified artifact. Forge knows it once the producer is done, so
  it forms the result key when the step is ready to run, as today ([planning.py,
  lines 148 to 154](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L148-L154)).

The plan key covers the same parts, with two differences. An input that another step makes enters as
a reference to that step, as today. The entry of a callable step or a step with a compute request
also holds `replay_safe`, next to `needs` and `cache` ([planning.py,
lines 496 to 553](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L496-L553)). A plan that has only registered
operations and no compute request keeps its version 1 plan key and its default run ID.

## Order of entries

Canonical JSON sorts every dictionary, and Forge uses it for all its digests. A step gets the entries
of a dictionary in the order in which the user wrote them, so that order can change its result. This
is Done ([entry_order.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/entry_order.py),
[test_entry_order.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_entry_order.py)).

- The semantic parameters of a callable step have the field `order` next to the values. It has the
  SHA-256 of the unsorted JSON for each input, default value and captured value whose order is not
  the sorted one. The values keep the form that they have in Forge 0.1. A step whose values are all
  in sorted order has no such field, so this rule does not change its key.
- The entry of each callable step in the plan has its own field `order`, for a list of `each` in the
  pipeline. It is always there, and its content is empty if every item is in sorted order. A part has
  its value in `binding`, so the key of a part covers the order in the same way as that of a step.
- Forge writes `value.json` and `evaluation.json` in the order of the result. The digest of the file
  is in the identity of the artifact, so a later step runs again if the order changes.
- The order of the names of the inputs does not count, because a function gets them by name.
- A plan without the field `order` in the entry comes from Forge 0.1. A carry, `forge explain` and
  `forge compare` then leave the order out, because nobody recorded it.
- Forge sorts the values of a set by their canonical JSON before it makes any digest.
- A registered operation keeps the parameters and the key of version 1. Its order does not count.

## Carried results

A new key means that Forge runs the step again. Sometimes the user knows that the change does not
matter, for example after an upgrade of a package that the training does not use. The user can then
carry the finished result of an earlier run into one new run. This is Done in the runner
([carry.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/carry.py),
[test_carry.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry.py)). The public
entry points are Done ([test_carry_entry.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry_entry.py)).

- A carry changes no result key. It changes the plan key, because the plan saves the choice. The
  result keeps the key under which its files were made, because their manifests name that key. Its
  row in the new run has the old key too.
- A parameter whose entries have another order is a changed parameter. Forge cannot see this if the
  result comes from Forge 0.1.
- Only `code_sha256` and `environment_sha256` may differ between the plan that made the result and
  the new plan. `needs`, `cache` and `replay_safe` may differ too, because they are not in the
  result key. If the operation's name or ports, a parameter, an input reference or a compute setting
  differs, Forge refuses the carry and names the field. A function that moved or got another name
  is refused for the same reason, because `params` holds both.
- Forge compares the input references with the plan of the run that the user named, and the rest
  with the plan that made the result. The two can differ, because an equal step can have made the
  result.
- A result whose files are at a provider needs a compute profile in the new run too. Without one,
  Forge refuses the carry and does not ask the provider.
- Every step whose output the carried step read comes along from the same run, directly or through
  other steps. The files name those exact artifacts in their lineage. A step that is only in `needs`
  follows its normal rules.
- Forge starts such a run only with a code that stands for the planned key of each carried step and
  the attempt that made its result. An edit to another step keeps the code. The user also gives a
  reason.
- The choice is in the entry of the step in the plan, as
  [`carried`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#runs). The run therefore has its own plan key and default run ID. A
  plan without a carry keeps both. A resume or a retry reads the choice from the saved plan.
- `forge plan --carry` and `Pipeline.preview_carry` show the result's origin and changes. A
  preview verifies local files and reports provider files as unchecked. A confirmed run verifies
  local files when it takes the result. For provider files it checks the manifest and the sizes
  then, and whoever reads a file checks its digest. A carried provider step submits no job.
- The choice holds for one run. Other runs do not find the result under the new key.
- A step with `each` carries its parts one by one. This is Done
  ([test_carry_each.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry_each.py),
  [test_each_remote.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_each_remote.py)).
  - Every valid result of a part in the named run counts, also if that run failed or stopped.
  - A part takes the result whose key it would have with the earlier `code_sha256` and
    `environment_sha256`. The key covers the value, the order of its entries and the inputs, so the
    position in the list does not count. The keys of Forge 0.1 do not cover the order.
  - The step that makes the list runs again, unless the user carries it too, also from another run.
    The preview then reads the list from the carried artifact, if that is on this machine. A
    carried step that read all results needs the same list and every part. The step that made the
    list then comes along.
  - The plan holds the choice as
    [`carried_parts`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#runs). The
    confirmation code stands for these results and for the planned key of the step without its
    list. It does not stand for the number of parts that run.
  - Forge checks all carried parts and takes them in one transaction before another part starts. A
    changed provider file that kept its size passes this check, like any result there, so new parts
    can run before a reader finds it. If a list has values and none of them matches, Forge starts no
    part. An empty list finishes without parts.
  - A resume counts the parts that run from the saved choice and the list, so its costs leave out
    the carried ones too. `forge retry` refuses a part as soon as the part takes a carried result.
  - A preview leaves out a part whose files are damaged and names it. That part runs. A plain step
    with a damaged file is still refused, and so is a preview that cannot read the store.
- The keys of later steps hold the ID of the artifact that they read, so they name the old result.
- A result with version 1 keys cannot be carried.

## Code

For a callable step, Forge reads the step's source files and the files they import. It does not run
them. It hashes each file as a whole and in order, and leaves out only the functions that the step
cannot be using. When Forge is not sure, the code counts.

### Which files count

1. Forge starts at the file that defines the function. For a bound method, it adds the file of the
   object's class and of each parent class. For a decorated function, it adds the file of the
   wrapper and of each function it wraps. It does the same for functions, classes and objects that
   the step holds in a default value, a closure or an attribute of its object.
2. It follows every `import` in the code that counts, at the top of the file or inside a function. A
   package's `__init__.py` counts when anything in the package is imported.
   `importlib.import_module` with a plain string is an import too.
3. It follows an import only into the user's own source, as defined below. Installed packages belong
   to the environment part.
4. A file in `code_dependencies` counts with nothing left out. If it is a Python file, Forge follows
   its imports, and the usual rules hold for the files it reaches that way.

To find a module, Forge does what Python would do, without running code. If the module is already
loaded, its file counts. Otherwise Forge looks in these places, in order, and takes the first match.

1. The folder of the step's file, unless the step was imported from a package. For a bound method,
   that is the file of the object's class.
2. The folders of `sys.path`.
3. The finder that setuptools installs for some editable packages.

A YAML file reference loads a file with its folder first on the import path. While the step runs,
Python looks in that folder after every other place. Forge does this with an import finder of its
own and leaves `sys.path` as it is, because the installed packages in the key come from `sys.path`
([sibling_imports.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/sibling_imports.py)).
Two parallel steps do not see each other's folders.

Python keeps one module per name in a process, so a step can get the file of another folder. Forge
refuses the plan if an import of the step finds such a module in memory and its own folder has
another file of that name. After the step function returns, Forge checks once more that Python used
the files that the plan counted. A file that Python finds on its normal import path comes first and
is no conflict.

A step can also run a listed file as a script. Python then searches the folder of the script first
and has nothing loaded. Forge cannot tell, so it also looks up every import in that way, and both
files count if they differ.

If Forge finds no such module, it may still exist while the step runs, for example after the step
changes `sys.path`. The step then takes and offers no saved result until `code_dependencies` lists a
file. Two kinds of missing module do not matter: one of the standard library, such as `winreg`, and
one imported in a `try` block that handles `ImportError`.

For a step in an image, a module outside the user's own source is one of the image, and the image
digest covers it. The key is therefore the same whether or not the Forge machine has the package,
and the step can take a saved result either way.

An installed package with the same name as one of the user's modules is an exception. Forge looks
for a module in the order of Python on the Forge machine, as for a local step. If the package comes
first there, Forge neither counts nor sends the user's module, and the step uses the module of the
image. The key then differs from the key on a machine without the package. A saved result still
matches its key.

A Python file is the user's own source in these two cases.

- It is outside the standard library and outside every installed package.
- It belongs to a package installed in editable mode, and that package's folder is in the same Git
  repository as the pipeline or contains the pipeline. That is the normal state of a project that
  `uv sync` has installed.

Any other editable package, such as a fork of a library in its own checkout, belongs to the
environment part. So does Forge. A file in such a folder that the package's digest leaves out, for
example because Git ignores it, is the user's own source again.

### What counts in a file

Forge parses the file and takes its top-level statements in order. Everything counts as written,
with three exceptions.

1. A plain function that no counted code names, in any of the files.
2. The body of `if TYPE_CHECKING:`, if the file imports that name from `typing` and binds it nowhere
   else. `typing.TYPE_CHECKING` and another name for either one work too. An `else` branch counts.
3. The body of `if __name__ == "__main__":`, unless Python runs that file as the script. For a step
   with a compute request it never counts, because the step's own process does not run it.

The first exception needs exact terms, because it decides the key.

- A plain function has no decorator. Its defaults and evaluated annotations are only literals and
  names. Attributes, `[...]` and operators such as `|` are fine too when every name in them is a
  builtin or comes from an installed package or the standard library. Anything else could run the
  user's code when the file is loaded.
- Code names a function if the word appears in it as a variable, an attribute, an imported name, or
  a word in a string that is not a docstring. Forge compares spelling only and ignores scopes.
- A function called `_Name__other` always counts, because Python turns `__other` inside a class
  `Name` into that name.
- Forge starts with all statements except the plain functions, plus the step's own function. It adds
  each plain function that counted code names, and repeats until nothing changes. Two unused
  functions that name each other therefore stay out.
- If the name of an imported module appears without a dot after it, as in
  `inspect.getmembers(helpers)` or `inspect.getmembers(package.helpers)`, every function of that
  module counts.
- If counted code looks something up by a computed name, every function in every file counts. That
  means `getattr` with a name that is not a plain string, `globals`, `locals`, `vars`, `dir`,
  `eval`, `exec`, `__import__`, a computed `import_module`, `sys.modules`, `__dict__`, `__globals__`
  and `f_globals`.

Two effects are worth knowing.

- An edit to an unrelated class or constant in a reached file runs the step again. Moving it to a
  file that the step does not import avoids that.
- When a pipeline is started with `python pipeline.py`, the code under the main guard can change
  what the steps in that file see. It counts, and it usually names most of the file. Steps in a file
  of their own avoid that, and the quickstart is written that way. A step with a compute request
  avoids it too.

### How the digest is formed

`code_sha256` is the SHA-256 of canonical JSON, in the form that Forge uses for every digest
([artifacts.py, lines 16 to 29](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/artifacts.py#L16-L29)).

```json
{"files": [
  {"path": "../configs/lora.yaml", "sha256": "<digest of its bytes>"},
  {"path": "steps.py", "statements": [["Import", {"names": [["alias", {"name": "torch"}]]}]]}
]}
```

- The list is sorted by `path`. A path is relative to the pipeline's folder, with `/` and with `..`
  where needed, so a moved project keeps its keys.
- A listed file that is not Python has `sha256`. Every Python file has `statements`.
- A syntax node is a list of its type name and an object with its fields. A field that is absent or
  an empty list is left out, because newer Python versions add empty fields such as `type_params`.
  The fields `ctx`, `kind` and `type_comment` and all positions are left out too. A field that holds
  a plain string or number, such as the name in `Name`, keeps it as it is.
- A constant is `["Constant", <type name>, <repr of the value>]`. A missing entry inside a list,
  such as the key of `**extra` in a dictionary, is `null`.
- Comments, blank lines and formatting do not count. Docstrings do, because code can read them.
- The digest must be the same on every Python version that Forge supports. A test compares them.

Step functions must live in a `.py` file, as today. A function typed into a notebook cell has no
such file, and Forge refuses it.

### Code already loaded in the process

A local step without a compute request runs in the user's own process. In a notebook, that process
may have loaded `helpers.py` before an edit, so it runs the old code while the file shows the new
code. A check of the functions in memory does not see a changed constant.

- Forge compares the functions in memory with their files and ignores line numbers in it
  ([identity_code.py, lines 549 to
  579](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/identity_code.py#L549-L579)). The code digest took the place
  of the raw file digests that Forge saved when it loaded a file, so a new comment no longer stops a
  run.
- If a counted file changed after the process started, and its module is loaded, Forge cannot tell
  which version is in memory. The step runs, but it neither takes a saved result nor offers its own
  (`reusable` 0). Forge names the file and says that a restart of Python brings reuse back. The
  default run ID gets a random suffix that is new for each plan, because the plan key is that of the
  files. After a reload or a restart, the same command then starts a new run instead of finding the
  old one.
- The same holds for a listed file that is not Python and for a file of an editable package that
  belongs to the environment part, if the package is loaded. A module can read such a file when
  Python loads it.
- If the system does not say when the process started, no callable step takes or offers a saved
  result.
- Forge does not see a link that gets another target, a file that is deleted from an editable
  package, or an edit to such a package after planning. The guide tells users to restart Python
  after them.
- Forge uses the file's change time for this (`st_ctime`), not its modification time. Tools that
  copy files can set the modification time back. A process made by `fork` counts from the start of
  the process it came from.
- Forge computes the code digest again before the step runs. If it differs from the plan, the run
  stops, as today.

A step with a compute request starts in a new process, so only the last point applies to it.

### What Forge cannot see

Forge reads source text. It misses code and data that a step finds only while it runs.

| Case | What the user does |
| --- | --- |
| A computed `import_module` or `__import__`, `exec`, `eval`, `runpy`, or a file loaded by path with `spec_from_file_location` or `SourceFileLoader` | List the files in `code_dependencies`. |
| A script that the step starts in a new process, such as a `torchrun` script | List the script. Forge then follows its imports. |
| A data or configuration file that the step opens by path | Read local data through `FilesAdapter` or pass a content digest. List helper and configuration files in `code_dependencies`. |
| A class that a library looks up by name | List the file. |

Forge makes some of these cases visible during planning and execution.

- If counted code uses a call from the first row and `code_dependencies` is empty, the step takes
  and offers no saved result. `forge plan` names the line. Listing a file says that the list is
  complete, and reuse is back. A step that needs no other file can list the file it is defined in.
- If counted code starts a process and the step lists no file, Forge only warns. Many steps start a
  tool such as `nvidia-smi` that has nothing to do with their own code.
- A plan warns when an input literal names an existing file and the step requests reuse. It omits
  paths counted by `code_dependencies`, pinned by an adapter, or supplied beside a digest in the
  same mapping. It suggests `FilesAdapter` first. The warning is outside the plan snapshot and
  does not change reuse.
- After a step with a compute request on the Forge machine, the wrapper compares the user's own
  modules that were loaded with the files that counted. If one was not counted, the receipt names it
  in `untraced_files`, and Forge saves the result with `reusable` 0. The run goes on. The check does
  not see into processes that the step started.

### Local file inputs

`FilesAdapter` binds a SHA-256 digest of a map from export paths to file digests. The paths are the
input file's basename or each file's folder-relative path. Source placement, modification times,
and export limits stay outside the key. During execution the adapter checks the copied bytes
against the accepted digest, including when a worker rebuilds the callable. A later step consumes
the file or directory through the ordinary artifact verification path. See
[`FilesAdapter`](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/adapters/files.py)
and [its tests](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_files_adapter.py).

The run's source metadata also records the supplied path for display. It preserves the user's
spelling outside the plan snapshot and result keys. A new run that reuses or carries a result
records its own path. Resume and retry keep the path saved at registration.

### Files sent to a worker

This section is Done
([remote_job.py, lines 37 to 216](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_job.py#L37-L216),
[test_remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_worker.py)).

Forge sends every counted file and every file in `code_dependencies`, complete. Below the closest
folder that holds them all, they keep their places. The folders in which Forge found the modules go
first on the worker's import path, in the order in which Forge searched them. Forge also sends the
files that hold the registry, the adapters and the operation of the step. It sends the content of a
file without its permissions, so a step has to start a sent script through its interpreter, such as
`bash run.sh`.

- The job holds the SHA-256 of each file sent. The wrapper checks them before step code runs. It
  does not compute the code digest again, so the image may have another Python version than the
  Forge machine.
- The wrapper also checks that each module name leads to the file that was sent. If an installed
  module of the same name wins, the attempt fails with `code-failure` before step code runs.
- Forge does not follow the imports of a registry. A helper of a registered operation has to be in
  `code_dependencies` of the step, or the import fails on the worker.
- A helper that Forge could not see is absent on the worker. The import fails, or it finds an
  installed module of that name in the image. The step may then do something else than on the Forge
  machine, but a saved result still matches its key, because the image digest covers that module.

## Environment

### On the Forge machine

This part is the SHA-256 of canonical JSON with these fields.

| Field | Value |
| --- | --- |
| `python` | `sys.implementation.name`, `platform.python_version()` and `sys.flags.optimize`, as a list. |
| `system` | `sys.platform` and `platform.machine()`, as a list, such as `["linux", "x86_64"]`. The version of the operating system does not count. |
| `packages` | One list of name, version and origin per installed package, sorted. Names are normalized as in PEP 503. If a name is installed twice, the first on `sys.path` counts, as for Python. The copies that a package bundles have their own rule below. |

This needs no lockfile and works the same with uv, pip, Poetry or conda.

Some packages carry copies of others in a folder of their own, and add that folder to `sys.path`
when Python imports them. Ray does this with `ray/thirdparty_files` and Setuptools with
`setuptools/_vendor`. Without a rule for them, a step would get another key after an earlier step
imported Ray in the same process. A copy is a package whose metadata folder is in the `RECORD` of
another installed package.

| Copy | What counts |
| --- | --- |
| The package is not installed on its own | Nothing. The version of the outer package fixes the version of the copy. A name in a step's `packages` must be installed on its own. |
| It comes after the installed package on `sys.path` | The installed package, which is the one that Python uses. |
| It comes first, and both have the same version from a package index | The installed package. |
| It comes first, and the version or the origin differs | The copy, because a new import uses it. |

In the first case, a step can import the copy only after something in the process imported the
outer package. A step that behaves differently when an optional package is missing should name it
in its `packages`.

The last case has two limits. Python keeps a version that it loaded before the copy came first, but
the key names the copy. And a local compute step that was planned before the import stops, because
its own process sees the copy.

The origin matters for a package that can change without a new version.

| Installed from | Origin |
| --- | --- |
| A package index | `null`. The version is enough. |
| A Git commit or an archive URL | The commit or the archive digest that the installer recorded. |
| A folder, not editable, or a URL without a recorded digest | A digest of the installed files, from the SHA-256 values in the package's `RECORD`. Scripts outside the package folder do not count, because they name the Python of one machine. If `RECORD` has no such values, as in many conda packages, the origin is `null` and the version has to be enough. |
| A folder, editable, and the user's own source | `null`. The code part covers it. |
| A folder, editable, anything else | A digest of every file in that folder that Git does not ignore. Without Git, or if Git refuses to read the folder, every file except caches and virtual environments. A link counts with its target, and also with the content if it leads to a file. |

The Forge identity is the entry of the `mivern-forge` package in that list. A Forge checkout
therefore enters through its files, for a step in an image too.

- Forge saves the full list in `run_details`, so `forge explain` can name the package that changed.
- If the project has a lockfile, Forge records its digest for display. It does not enter the key.
- `packages` on a step or an adapter no longer affects the key. Forge still refuses to plan a local
  step when a named package is missing. For a step in an image it does not look.
- Some things are not covered: system libraries, GPU drivers, environment variables, and a file that
  someone edited by hand inside an installed package. A user who depends on one of them passes it as
  an input.

The strict rule has one explicit way around it. The phase 1 item for carrying a selected result into
a new run lets the user keep a chosen result after an upgrade.

### In an image

Planning this identity is Done. The environment part is the SHA-256 of canonical JSON with
`image`, the `sha256:…` digest from the selected image reference, and `forge`, the Forge entry
from the package list above. For a registered operation it also has `operation`, the operation's
declared environment digest. The compiler uses this environment for both the plan snapshot and
the result key. ([identity_environment.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/identity_environment.py#L274),
[planning.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L504))

On Modal, a locked image uses `locked:` followed by the SHA-256 of the pinned base digest, Python patch version, build uv version and sorted wheel names, versions and hashes. Forge saves the list under `images/<environment_sha256>.json`. Matching locked identities promise the same base and wheel bytes. Registry images keep their digest identity and cross-provider reuse.

The step's image takes precedence over the Modal profile's default image. A registry mirror
with the same digest gives the same result key. Forge leaves placement and the controller's
other packages out of that key.
([modal_limits.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal_limits.py#L139),
[test_modal_compute_request.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute_request.py))

## Moving from version 1

- Each run keeps the identity version it was created with (see [`runs`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#runs)). Old
  runs, results and artifacts stay readable.
- Each callable step runs once more after the upgrade. A version 1 key cannot prove that a helper
  stayed the same, so Forge does not translate it. A registered operation keeps its results.
- An unfinished version 1 run that has only registered operations and no compute request can go on,
  because its plan key stays the same.
- An unfinished version 1 run with a callable step cannot go on under version 2. The user finishes
  it before the upgrade. After it, the choices are a new run, or the older Forge on the copy from
  before the migration ([Migration](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#migration-from-version-1-to-version-2)). When
  Forge migrates a workspace, it lists such runs next to the name of the copy. It names the Forge
  version that made a run if `run_details` holds it.
- The historical compatibility fixture keeps its version 1 keys and stays unchanged.

## Tests

The tests of phase 2 are in [test_identity.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_identity.py),
[test_identity_examples.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_identity_examples.py) and
[test_identity_runs.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_identity_runs.py). The last one runs whole pipelines, each
in a new process.

| Test | Checks | Phase |
| --- | --- | --- |
| `test_identity_code_trace` | One small project per case. A helper edit changes the key for a plain import, an import inside the function, a helper of a helper, a constant, a parent class, a method of a subclass, a decorator, a closure, a second function with the same name, a private name, an operator in a default value, a rebound `TYPE_CHECKING`, the main guard of a script, a function registered on import and one replaced on import. Swapping two imports, two assignments or two re-exported names changes it. An edit to a function that nothing names, a comment and a moved line do not. | 2 |
| `test_identity_code_digest_is_portable` | The same files give the same digest on each supported Python version and in a moved project. | 2 |
| `test_identity_trace_covers_examples` | Every step function in `examples/` is traced. The offline ones run under a profiler, and none of the user's functions that ran was left out. | 2 |
| `test_identity_dynamic_code` | A computed import without a listed file gives no reuse, for lookup and for saving. A started process gives the warning. Once a file is listed, an edit to it changes the key. A listed script brings its helpers. | 2 |
| `test_identity_stale_module` | A helper constant edited after it was loaded gives no reuse in that process, also when the edit keeps the modification time. The result is not offered to another run. The same holds for a listed settings file and for an editable library. A run without a run ID after a reload does not find the older result. An old method or function that the step reaches stops the run. | 2 |
| `test_identity_tells_installed_functions_with_the_same_name_apart` | Two installed functions with one name, and two classes that inherit one method, each get their own result. | 2 |
| `test_identity_of_a_decorated_step` | A step with a decorator from a helper file runs again after an edit to the helper, the decorator or its setting, but not after a comment or a move. YAML and Python give the same key. | 2 |
| `test_identity_tells_wrapped_functions_apart` | Two decorators, two orders, two settings, two wrapped functions and two classes each give their own key. Loading the file again gives the same one. | 2 |
| `test_identity_of_a_trainer_in_a_yaml_pipeline` | A trainer from a YAML pipeline keeps its result after an edit to an unused function and in a moved project. | 2 |
| `test_identity_environment` | A package change, a changed editable library, a changed Git commit and `-O` each change the key. A changed lockfile alone does not. An edit to an unused function in the user's own editable package does not. | 2 |
| `test_identity_environment_leaves_out_bundled_packages` and `test_identity_reuses_after_a_step_imported_a_package_that_bundles_others` | Done. A folder of copies on `sys.path` does not change the key if none of them replaces another version or origin. | 2 |
| `test_identity_environment_counts_a_bundled_package_that_hides_an_installed_one` and `test_identity_environment_counts_a_nested_package_that_no_other_lists` | Done. A copy counts when Python uses it instead of an installed package with another version or origin. A package that nobody bundles counts, also next to a copy. | 2 |
| `test_identity_keeps_an_installation_that_a_copy_hides_out_of_the_user_source` | Done. A file of an installed package is never the user's own source, also if a copy hides that package. | 2 |
| `test_identity_replay_safe` | Changing `replay_safe` on a callable step keeps the result key and changes the plan key. | 2 |
| `test_identity_untraced_files` | A local compute step that loads a file Forge did not see completes, and another run does not reuse its result. | 3a |
| `test_identity_image` | Two image digests give two keys, for a callable step and for a registered operation. A package change on the Forge machine does not change the key of a callable step in an image. Both parts are Done, in `test_g4_placement_does_not_change_result_key` and `test_g4_controller_packages_do_not_change_a_step_in_an_image`. An installed module that hides a sent one stops the attempt. | 3a |
| `test_g4_placement_does_not_change_result_key` | See [G4](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#g4-result-identity-excludes-placement-and-execution). | 2, then 3a |
