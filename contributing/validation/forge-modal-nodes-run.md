# Train on two Modal nodes

Completed 2026-12-26 with Forge at commit `9dd8b22` and Modal SDK 1.7.0. Four runs trained on two
nodes with 4 A10 GPUs each, with the `forge` command as a user runs it. A node is one machine. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run-result.json)
holds the measured values.

The first run used the
[example of the guide](https://docs.mivern.ai/forge/guides/run-on-modal#train-on-several-machines)
with a time limit of 5 minutes. The other runs used the same training loop, slowed down to one
second per step, with a checkpoint every 15 steps and a planned fault. The image was the PyTorch
image `huggingface/trl`, pinned by its digest.

The times come from the logs of the commands, the times of the files on the Volume and Modal's list
of containers, which was read every 3 seconds.

| Run | What happened | Result |
| --- | --- | --- |
| Example | Nothing went wrong. | Eight processes, four on each node, trained one model through NCCL. Its weight was 3.0, the mean of the targets of all eight processes. |
| Failing node | A process on node 1 raised an error in step 23. | Forge ended the step on both nodes. Its record of the failure is a `code-failure` and names node 1. `forge retry` went on after step 15. |
| Dying node | Node 1 killed its own container after step 25. | Node 0 recorded an `infrastructure-failure`. Modal started two new containers for the same job. The step went on after step 15. |
| Forge stops | `SIGKILL` ended Forge while the nodes worked. `forge run --resume` started 5 seconds later. `forge cancel` then ended the run. | The resume followed the same job. The cancel ended both containers. |

## What the runs show

| Question | Answer |
| --- | --- |
| Do the checkpoints hold the files of both nodes? | Yes. The checkpoint of step 15 had the files of all eight processes, and node 0 listed all eight in `FORGE_RESUME_DIR` after the retry and after the restart. |
| How long does such a checkpoint take? | 11 to 17 seconds from the end of the training step until the checkpoint could be used. It had eight files of 2 kB each. |
| How fast does the other node stop after an error? | The failure was recorded 12 seconds after the error. The app stopped 10 seconds later. |
| Does a dying node look like a bug in the training code? | No. The training code on node 0 failed too, because it lost its connection. Forge still recorded a stop by the provider. |
| How fast does Modal restart the nodes? | New containers ran 50 seconds after the kill. An [earlier probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-cluster-probe.md) saw 111 seconds. |
| How fast does `forge cancel` work? | Both containers were gone after at most 20 seconds. The command returned after 65 seconds, because Forge waits for late uploads first. |
| Does `forge logs --follow` show both nodes? | Yes. The lines of node 1 start with `[node 1]`. |
| Does `forge prune` find the checkpoints? | Yes. It listed the two checkpoints of the run with the dying node and deleted exactly those. |

## What the check changed

The log of the example said that a checkpoint still needs the files of node 1. It also said how to
correct the training code, although that code was right. The files of node 1 reached the Volume
within a second of those of node 0, but the step had already completed its next checkpoint, which
triggered the message. Forge now waits about 30 seconds before it names a node.

## Cost

The four runs and the retry used five Modal apps. Modal's billing report shows $0.80 for them,
before allowances and credits. The limit was $5. The report can add costs later. All apps are
stopped, and the Volume of the check is deleted.

## Not checked

- More than two nodes, and nodes with other GPUs than A10.
- A real preemption. A container that kills itself is not proof of what Modal does then.
- The time limit of a step on several nodes, and checkpoints of many gigabytes.
- RDMA, which Forge does not request.
