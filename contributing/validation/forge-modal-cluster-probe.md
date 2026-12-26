# Modal cluster probe

Completed 2026-12-26 with Modal SDK 1.7.0. Five cases ran once each on two nodes with 4 A10 GPUs
each. A separate script ran them, so no code of Forge ran on Modal. Every case used a new app and a
new version 2 Volume. The apps are stopped and the Volumes are deleted. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-cluster-probe-result.json)
holds the measured values.

The [rules for several nodes](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#multi-node-jobs)
depend on the answers.

| Question | Answer |
| --- | --- |
| Do the nodes get new IDs after a kill? | Yes. The second start had a new cluster ID and two new container IDs. The function call ID stayed. |
| Does Modal restart a cluster with `retries=0` after a container was killed? | Yes. Both nodes started again 111 seconds after the kill. |
| How fast do the containers end after SIGKILL on node 1? | Node 1 ended 5.5 seconds after the kill and node 0 ended 11.7 seconds after it. |
| Do the others end after an exception on node 1? | No. Node 0 ran its full 35 seconds, and the call returned a success. The error of node 1 did not reach the caller. |
| Do the others go on when node 1 returns early? | Yes, to their end. |
| When does the other node see an upload through the Volume API? | 0.52 to 1.48 seconds after the upload returned, with a median of 0.95 seconds, in 40 of 40 uploads. |

The fourth answer differs from Modal's guide. It says that Modal "will terminate all remaining
containers and mark the entire call as failed" when an input fails on one container
([Modal multi-node clusters](https://modal.com/docs/guide/multi-node-clusters)).

The probe also saw the following.

- Both nodes had 4 A10 GPUs in `nvidia-smi` and 512 GiB of free disk.
- A TCP connection from node 1 to node 0 worked over IPv4 and over IPv6.
- The two nodes started their functions within 0.02 seconds of each other. The first one started 12
  to 28 seconds after the call.
- A container ended 5 to 6 seconds after its function returned.

## Method

`modal.clustered(size=2)` wrapped one function with `retries=0`, `max_containers=2` and
`single_use_containers=True`. Each node asked for 0.125 cores and 128 MiB, with limits of 1 core and
512 MiB. The function named no region and no RDMA. Each node read its rank, the addresses and the IDs
from `modal.Cluster.from_context()`.

- Baseline. Both nodes recorded their GPUs and disk and opened the TCP connections.
- Early return. Node 1 returned, and node 0 went on for 35 seconds.
- Exception. Node 1 raised an error, and node 0 went on for 35 seconds.
- Kill. Node 1 killed its own process with SIGKILL. It did so only on the first start.
- Visibility. Each node uploaded 20 files, and the other node read each path every 0.25 seconds
  through the Volume API until it had the file.

The times of the ends are those that Modal records for its containers.

## Limits

- Each case ran once, in regions that Modal chose.
- A killed process is not proof of what Modal does after a real preemption.
- An exception on node 0 while node 1 still works was not tested.
- Nodes with other GPUs than A10, and more than two nodes, were not tested.
- The visibility delays compare the clocks of two machines and include the time between two reads.
- The cost was not read from the bill. At list price it was about $0.40.
