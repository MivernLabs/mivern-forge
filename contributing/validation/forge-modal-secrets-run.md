# Give Modal steps named Secrets

Completed 2026-12-27 with Forge at commit `bfdd401` and Modal SDK 1.7.0. Every step ran on one CPU
container, with the `forge` command as a user runs it. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-secrets-run-result.json)
holds the observations.

The test Secrets held made-up values. The steps returned and printed only a digest of each value,
so a value in a saved file could not come from step code.

| Case | Result |
| --- | --- |
| The profile names a Secret that does not exist. | The run failed in less than a second. The Volume was empty, no app existed and the step had no attempt. The message named the Secret and the command that creates it. |
| A Secret sets `PATH`. | The same, with a message that names `PATH`. |
| The first run resumes with two other Secrets. | The step succeeded and got the variables of both. |
| Two Secrets set the same variable. | The step got the value of the Secret that the list names last. |
| `modal secret create NAME VARIABLE=-` | The command asked for Enter, opened the editor and saved what the editor wrote. |
| A Secret is edited while its step runs. Then the container kills itself. | Modal started the step again in the same attempt. The first container had the old value, the second one the new value. |
| A Secret is deleted while its step runs. Then the container kills itself. | Modal tried to start the step again and could not, because the Secret was gone. Forge stopped the job at its deadline, 15 minutes and 35 seconds after the start, and marked the attempt `timed-out`. The checkpoint of the first container stayed on the Volume. |

No made-up value was in the workspaces or in the files on the Volume. `forge show` named the
Secrets of each attempt.

The Modal command refuses to create a Secret without a variable, so that check of Forge has only
offline tests.

## Cost

Modal's billing report shows less than $0.01 for the four jobs, before allowances and credits. The
limit was $1. The report can add costs later. All apps are stopped, and the Volume and the Secrets of the check are deleted.

## Not checked

- Secrets on several nodes. Modal refuses several nodes without GPUs, and this check used none.
- A container that Modal itself stops, or that waits in the queue while someone edits the Secret.
- A tracker or a gated model with a real key.
