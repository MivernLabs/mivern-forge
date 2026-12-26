# Run steps on rented Vast.ai machines

Completed 2026-12-26 with Forge at commit `b0a56e2` of
[#80](https://github.com/MivernLabs/mivern-forge/pull/80), before its merge. Eight probes first
asked Vast.ai and Cloudflare R2 what no document says. Three runs of a small pipeline then used the
`forge` command as a user does. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-vast-live-run-result.json)
holds the measured values.

Every machine had one RTX 3090 in a verified datacenter and cost $0.26 to $0.34 per hour. The image
was `ghcr.io/berriai/litellm`, pinned by its digest. It has Python 3.13, Pydantic, PyYAML and
`boto3`, and an entrypoint and a user of its own.

## The pipeline

A local step makes four numbers. The step `model` runs on Vast.ai for two minutes, prints a line
every 10 seconds and completes a checkpoint of 5 MB after steps 4, 8 and 12. A local step then reads
its result.

| Run | What happened | Result |
| --- | --- | --- |
| `a` | `SIGKILL` ended Forge after step 3. `forge run --resume` started 2 seconds later, while the machine worked. | Forge found the machine again and followed it to its end. The machine worked once. |
| `b` | `SIGKILL` ended Forge 1 second after it had rented the machine. Forge stayed off until the machine was gone. | The step ran, saved its result and destroyed its own machine. The resume took 2 seconds and rented nothing. |
| `c` | `forge cancel` ended the step after its first checkpoint. `forge retry` started it again. | `forge cancel` returned after the machine and its schedule were gone. The retry read the checkpoint of the first machine from R2 and did steps 5 to 12. |

`forge logs` showed the output of `a` while no Forge process followed the job. After the end it read
the whole `log.txt`. `forge prune` listed 20 MB of checkpoints and 25 log pieces of `a` and `b`, and
deleted exactly those. The results, receipts and `log.txt` files stayed.

## What Vast.ai and R2 do

| Question | Answer |
| --- | --- |
| Does the container run Forge's supervisor? | Yes. It is the first process, although the image has an entrypoint. An argument of 3,958 characters arrives whole. |
| Can the machine destroy itself? | Yes, with the key that Vast.ai gives its container. That key cannot list instances or schedules, read the account or rent. |
| Does a deletion that Forge schedules at Vast.ai work? | Yes. It ran at 17:00:10 UTC with nobody else doing it. Vast.ai runs an hourly job at each full hour. |
| What happens when the container only exits? | Vast.ai starts it again. One container started 69 times in 15 minutes. |
| When does a new instance show up, if the answer to the request was lost? | In less than one second, by its ID, its label and in the whole list. |
| How long does a new image take? | A 559 MB image took 25 to 75 seconds. |
| Do two starts at once agree on one start marker in R2? | Yes. |
| Does a temporary R2 key write outside the folder of its attempt? | No. R2 refused both tries. It also refused the key and a signed address after they had expired. |

## What the check changed

- When somebody else has rented an offer, Vast.ai answers HTTP 400 with the code `invalid_args`, and
  names `no_such_ask` only in its message. Forge stopped there. It now rents the next offer.
- Vast.ai goes on loading an image that does not exist. Forge now destroys the machine as soon as
  Docker says that it cannot get the image.
- Vast.ai has A100 machines with 64 GB. Forge took them for the model with 80 GB, and skips them now.
- A schedule with a fraction of a second is refused. Forge sent whole seconds for the machines of a
  step already, and its client now cuts every fraction.
- R2 answers `SignatureDoesNotMatch` for a temporary key that has expired. The message of Forge now
  names that reason.
- No verified datacenter offered a T4, so the example of the guide asks for an RTX 3090.

## Cost

The check rented 11 machines. Vast.ai's list of charges showed $0.19 for them right after the end, and it can add the last minutes later. The limit was $2. No instance, schedule or
file of the check was left at its end.

## Not checked

- A training step of hours, a step with `each` on several machines, and a machine that fails.
- The end of a step at its time limit, and a price above the limit of the profile.
- `forge compare` and `forge release` with files in a real R2 bucket.
