# First GPU run with a compute profile

Completed 2026-12-22 with Forge at commit `8126d1d` and Modal SDK 1.7.0. One `forge run` with a
[compute profile](https://docs.mivern.ai/forge/guides/run-on-modal) ran five steps, two on this machine and three
on Modal. It allocated one T4 and one A10. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run-result.json) holds the measured values.

| Step | Where it ran | What it did |
| --- | --- | --- |
| `data` | This machine | Wrote 1,000 numbers. |
| `check` | Modal, 1 CPU core | Imported PyTorch, Pydantic and PyYAML from the image. |
| `t4` | Modal, one T4 | Read the numbers and trained a small network for 500 steps. |
| `a10` | Modal, one A10 | The same step code on the other GPU. |
| `report` | This machine | Read the outputs of `t4` and `a10`. |

## Results

| Question | Answer |
| --- | --- |
| Does a run finish with local and Modal steps in it? | Yes. All five steps succeeded in 252 seconds, on their first attempt. |
| Does Modal give the requested GPU? | Yes. PyTorch reported `Tesla T4` and `NVIDIA A10`, and the receipts hold `t4` and `a10`. |
| Do step outputs move both ways? | Yes. Both GPU steps read the output of `data` from the Volume, and `report` read their outputs on this machine. |
| Did the GPUs train? | Yes. The loss fell from 0.449 to 0.030 on the T4 and to 0.033 on the A10. |
| Does Forge stop the apps? | Yes. Modal listed every app as stopped with zero tasks after the run. |
| How long does the first use of an image take? | 150 seconds from the start of `forge run` until Modal had the first job, for an image of 8.3 GB. The later steps did not wait for it again. |
| What did it cost? | Modal's billing report shows $0.014 for both runs on this page. |

## A refused image

An earlier run used `vllm/vllm-openai:v0.35.0`. After 267 seconds Modal refused the first job
and said that it could not determine the Python version of the image. Forge recorded an
`infrastructure-failure`, printed Modal's message, exited with code 1 and started no other step.

That image breaks two of
[Modal's rules for existing images](https://modal.com/docs/guide/existing-images). Its build
commands install `python3` and no `python`, and its entry point, `vllm serve`, does not run the
arguments that it receives. The run does not show which of the two caused the refusal.

## Limits

- The run happened once, with one small job on each GPU.
- It caused no retry, cancel, reconnect, time limit or preemption on Modal.
- It used one GPU for each step, and no other GPU model.
- The Volume was deleted after the run. The Dict `forge-start-markers`, which Forge creates,
  stays in the account.
