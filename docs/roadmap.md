---
title: Roadmap
description: See what is planned and considered for Mivern Forge, and what works today.
---

This page lists what comes next, in two groups. The first group is decided. The second group holds ideas without a decision.

## Planned

### A release on PyPI

You will be able to install Forge with `uv pip install mivern-forge`.

Today, Forge installs from GitHub.

## Considered

### Ray Data

Ray Data would spread the work of one data step over several machines. Today, you can use libraries such as [datatrove](https://docs.mivern.ai/forge/guides/clean-text-with-datatrove) inside a step on one machine.

### Shared state on object storage

Two people would be able to work with the same runs from two machines. Today, the state of all runs is in a folder on the machine that started them.
