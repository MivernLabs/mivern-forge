---
title: Roadmap
description: See what is in progress, planned and considered for Mivern Forge, and what works today.
---

This page lists what comes next, in three groups. Work on the first group has started. The second group is decided. The third group holds ideas without a decision.

## In progress

### One step over many parts

A dataset often comes as hundreds of files that all need the same work. You will be able to run one step once for each entry of a list. The list can stand in the pipeline or come from an earlier step. Forge will save each part on its own, so a failed run repeats only the parts that are missing.

Today, a step that handles many files is one unit. If it fails, all of it runs again, unless the step saves [checkpoints](https://docs.mivern.ai/forge/guides/checkpoints). One step can already [read the results of several steps as a list](https://docs.mivern.ai/forge/guides/run-parallel-steps#join-outputs-from-many-branches).

### Carry a finished result into a new run

You fix a typo in the training script after a long training. The code changed, so Forge would train again. You will be able to say that a named run should take the finished result anyway, with a reason. Forge will show what changed before you confirm, and it will keep a record of the choice.

Today, a step runs again after any change to its code. You can only pass the old result by hand, as an input of a new pipeline.

## Planned

### Training on several machines

You will be able to ask for a training step on several Modal machines. Your training code will use its own launcher, such as `torchrun`. Forge will start the machines together and stop them together.

Today, a step on Modal runs on one machine with up to 8 GPUs.

### Compute on Vast.ai

You will be able to run compute steps on Vast.ai, with a profile file like the one for Modal.

Today, compute steps run on your own machine or on Modal.

### A release on PyPI

You will be able to install Forge with `uv pip install mivern-forge`.

Today, Forge installs from GitHub.

## Considered

### Ray Data

Ray Data would spread the work of one data step over several machines. Today, you can use libraries such as [datatrove](https://docs.mivern.ai/forge/guides/clean-text-with-datatrove) inside a step on one machine.

### Shared state on object storage

Two people would be able to work with the same runs from two machines. Today, the state of all runs is in a folder on the machine that started them.
