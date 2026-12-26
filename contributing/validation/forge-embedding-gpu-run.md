# Train an embedding model on a Modal GPU

Completed 2026-12-25 with Forge at commit `d29eaef` and Modal SDK 1.7.0. The run followed
[Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings) with `train-gpu.yaml`. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-embedding-gpu-run-result.json) holds the measured values.

| Part | Where it ran | What it did |
| --- | --- | --- |
| `base`, `pairs`, `benchmark` | This machine | Fetched the pinned model from the Hub and read both CSV files. |
| `train` | One T4 on Modal | Trained for 40 steps on 48 question and answer pairs. |
| `evaluate` | One T4 on Modal | Scored the trained model on 16 questions that are not in the training data. |

## Results

| Question | Answer |
| --- | --- |
| Does `train-gpu.yaml` run on Modal? | Yes. Both GPU steps succeeded on the first attempt. The whole run took 9 minutes 16 seconds. |
| Does the training use the GPU? | Yes. The log says `Training 48 local examples with mnrl on cuda`. The 40 steps took 4.3 seconds. |
| Does the 22 GB image work? | Yes. The adapter trained with its `datasets` 4.8.5, although the `sentence-transformers` extra asks for version 5 or later. |
| How long does the image take? | 6 minutes 19 seconds passed before Forge could send `train`, the first step with this image. For `evaluate`, it was 1 second. |
| Did the score match the CPU run? | Yes. `mean_reciprocal_rank` was 0.9375, the same as in the CPU run of the guide. |
| Did the model of the earlier step reach the GPU? | Yes. The record of the trained model names the fetched `base` model as a source. |
| Did Forge save a checkpoint? | Yes, the one after step 20, with 14 files and 272 MB. |

Sixteen questions and 40 steps show that the workflow works. They say nothing about how good the
model is for other text.

The recipe also asks for a checkpoint after step 40, the last one. The Volume did not hold it. A
step with a result needs no checkpoint. The
[Qwen run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run.md#what-the-run-showed-about-checkpoints) ended the same way.

## Cost

Modal's billing report shows $0.04 for the two apps before allowances and credits. The billing
summary shows $0.00 to pay.

| Resource | Cost before allowances |
| --- | --- |
| T4 | $0.014 |
| Outgoing network traffic | $0.013 |
| CPU and memory | $0.010 |

## Limits

- The run happened once, with one GPU and one small model.
- Nothing failed or was interrupted. The run does not show a resume of this adapter on a GPU.
- The trained model was not released or published.
- The Volume was deleted after the run.
