# Train, stop and resume a small Qwen model on Modal

Completed 2026-12-24 with Forge at commit `da49e53` and Modal SDK 1.7.0. The run fetched
[Qwen2.5-0.5B-Instruct](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct) at commit
`7ae557604adf`, trained it on a T4, killed the training on purpose, resumed it from a checkpoint and
scored the result. The [machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run-result.json) holds the
measured values.

| Step | Where it ran | What it did |
| --- | --- | --- |
| `base` | Modal, 2 CPU cores | Fetched 8 files, 1.0 GB, from the Hub with `HubAdapter`. |
| `facts` | This machine | Wrote 16 made-up questions and answers. |
| `train` | Modal, one T4 | Trained all weights with the Hugging Face `Trainer`, in two attempts. |
| `evaluate` | Modal, one T4 | Answered the 16 questions and returned an `Evaluation`. |

A second run scored the model as it came from the Hub, and `forge compare` compared the two runs.

## Results

| Question | Answer |
| --- | --- |
| Can a worker fetch a model from the Hub? | Yes. The step took 17 seconds, with the upload to the Volume. |
| Does a killed training keep its checkpoints? | Yes. The trainer ended itself with `SIGKILL` after step 25. The checkpoints of steps 10 and 20, 5.9 GB each, were on the Volume before the job ended. |
| Does a retry resume? | Yes. `forge retry` went on after step 20 and ended at step 60. The receipt names the checkpoint. |
| Did the model learn? | Yes. It answered 16 of 16 questions. The original model answered 0 of 16. |
| Does a second run reuse the fetch? | Yes. It used the model on the Volume and fetched nothing. |
| Can Forge compare results that are on a Volume? | Yes. `forge compare` read both and named the better run. |

The questions of the evaluation are the training examples. The score shows that the trained weights
arrived at the next step. It says nothing about the quality of the method.

## What the run showed about checkpoints

The second attempt completed a checkpoint every 10 steps and kept two on its disk. The trainer
deleted steps 30 and 40 while Forge was saving them. Their files reached the Volume, but Forge could
not check them and did not record them as checkpoints. The files of step 50 also reached the Volume.
The training then ended, and Forge stopped that save because the step had its result. Forge now keeps
hard links to the files from the start of a save until its end. This change has tests, and it has
not run on Modal.

## Cost

Modal's billing report shows $1.29 for the five apps before allowances and credits, and the billing
summary shows $0.00 to pay.

| Resource | Cost before allowances |
| --- | --- |
| Outgoing network traffic | $1.18 |
| T4 | $0.06 |
| CPU and memory | $0.04 |

The workers sent five checkpoints of 5.5 GiB (5.9 GB) and two models of 0.9 GiB (1.0 GB) to the
Volume, 29.5 GiB in all. At $0.04 for each GiB, the billed traffic is 29.6 GiB. Modal's page about
[network egress](https://modal.com/docs/guide/network-egress-billing) says that writes to a Volume
do not count. In this run, the billing report did count the uploads through the SDK. Forge uses the
SDK because a worker mounts the Volume read-only.

## Limits

- The run happened once, with one GPU and one small model.
- The step code caused the failure. Modal caused no preemption, retry or time limit.
- The Volume was deleted after the run.
