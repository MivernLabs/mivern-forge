---
title: Roadmap
description: See what is in progress, planned and considered for Mivern Forge, and what works today.
---

This page lists what comes next, in three groups. Work on the first group has started. The second group is decided. The third group holds ideas without a decision.

## In progress

### Training on several machines

You can ask for a training step on [several Modal machines](https://docs.mivern.ai/forge/guides/run-on-modal#train-on-several-machines). Your training code uses its own launcher, such as `torchrun`. Forge starts the machines together and stops them together.

What is missing is a run on Modal itself. Until then, the tests use a stubbed Modal server.

## Planned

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
