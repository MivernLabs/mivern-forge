# Train Qwen on Modal and publish it to the Hub

Completed 2026-12-25 with Forge at commit `ec58561`, Modal SDK 1.7.0 and `huggingface_hub` 2.8.0.
The run followed [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish) with
`train-qwen.yaml`. It ended with a private model repository on the Hugging Face Hub. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run-result.json) holds the measured values.

| Part | Where it ran | What it did |
| --- | --- | --- |
| `baseline` | This machine and one T4 on Modal | Fetched the pinned model and benchmark from the Hub, then scored the original model. |
| `qwen-first` | This machine and one T4 on Modal | Reused both fetches, fetched the training data, trained for 40 steps and scored the result. |
| Compare and release | This machine | Compared both scores, downloaded the trained model and built the release. |
| Publish | This machine | Created a private repository and sent 7 files, 1.0 GB. |
| Prune | This machine and the Volume | Deleted the finished checkpoint and the working copies, 6.9 GB in all. |

## Results

| Question | Answer |
| --- | --- |
| Does `train-qwen.yaml` run on Modal? | Yes. The whole run took 3 minutes 13 seconds. Forge reused the model and the benchmark of the first run. |
| Did the score change? | Yes. `mean_answer_loss` on 16 test questions fell from 7.365 to 1.700. Lower is better. |
| Does `forge publish` work on the real Hub? | Yes. It created the private repository, uploaded through Xet storage and moved the files to `main` in one commit. The temporary branch was gone afterwards. |
| Did the right files arrive? | Yes. A separate script compared the digests that the Hub lists with the local files. All 7 were the same. The Hub added a `.gitattributes` file of its own. |
| Is the repository private? | Yes. A request without a login got the answer that the repository does not exist. |
| Does a second preview find anything to send? | No. It printed that `main` already has exactly these files. |
| Does the live log view work? | Yes. `forge logs --output --follow` showed the lines of two steps while they ran, and ended with each step. For `train`, it showed every line of the saved `log.txt`. |
| Does `forge prune` delete on Modal? | Yes. It removed the 10 files of one checkpoint, 5.9 GB. The other 30 files on the Volume stayed. A second listing found nothing to delete. |

The benchmark questions are not in the training data. Sixteen questions and 40 steps show that the
workflow works. They say nothing about how well the model solves math problems.

## What the run showed about checkpoints

The trainer completed checkpoints after steps 20 and 40. Forge saved the first one to the Volume.
The training ended soon after the second one, and Forge stopped that save because the step had its
result. A step with a result needs no checkpoint.

## Cost

Modal's billing report shows $0.33 for the three apps before allowances and credits. The billing
summary shows $0.00 to pay.

| Resource | Cost before allowances |
| --- | --- |
| Outgoing network traffic | $0.28 |
| T4 | $0.03 |
| CPU and memory | $0.02 |

One checkpoint and one model make up nearly all of the traffic.

## Limits

- The run happened once, with one GPU, one small model and one new repository.
- Nothing failed or was interrupted. The run does not show a resume, a lost reply from the Hub or a
  change of `main` during a publish.
- The token could write to every repository of its owner. A token limited to one repository was not
  tested.
- The Volume was deleted after the run.
