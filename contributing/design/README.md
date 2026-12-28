# Design specifications

These pages are specifications. Local state, identity version 2 and local compute are built. Each
statement says whether it is done, planned or proposed.

- [Execution guarantees](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md) defines completed work, the faults Forge
  covers and one test per guarantee.
- [Compute contract](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md) lists the fields and operations of a compute
  adapter, covers local compute, and maps each item to Modal and SkyPilot.
- [State and receipt format](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md) defines what Forge saves about runs, what a
  worker writes when it finishes, and the calls that read saved runs.
- [Identity version 2](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md) defines when a step runs again and when Forge reuses a
  saved result.
- [Locked Modal images](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/locked-modal-images.md) describes how to update the base and uv pins and verify the image build.
