# State version 1 workspace

Forge at commit `f790ed4`, the last one with state version 1, wrote this workspace. `control.sql` is
a dump of its `control.sqlite`. `tests/forge_state_fixture.py` defines the operations and the
pipelines, and rebuilds the database. The tests convert copies of it. Do not change these files.

| Run | What happened |
| --- | --- |
| `executed` | Ran one step and saved it in the cache. |
| `reused` | Took the result of `executed` from the cache. |
| `first` | Ran a step. After `second`, its file was damaged and a resume ran the step again. |
| `second` | Took the first result of `first`. No task holds that result any more. |
| `twins` | Ran two equal `cache="never"` steps, each with its own files. |
| `half-twins` | Like `twins`, but Ctrl-C stopped the second step. |
| `failed-reuse`, `failed-never` | Failed on a full disk after the step had saved its outputs. |
| `stuck` | Like `failed-reuse`, but the run could not save its own status either. |
| `interrupted` | Stopped by Ctrl-C in its second step, which is not replay-safe. |
| `outside` | Stopped by Ctrl-C in its second step. Its files are in the store `outside`. |
| `mixed` | Took the result of `executed` for `a`. Ctrl-C then stopped the equal `cache="never"` step `b`. |
| `cancelling` | Stopped by Ctrl-C, then got a cancel request. |
