# Modal Volume and restart probe

Completed 2026-12-22 with Modal SDK 1.7.0. Three small CPU containers ran once each, plus one
restart. The run used a new version 2 Volume and a new Dict. The probe deleted both and stopped
both apps. The [machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe-result.json) holds every
measured value.

The [compute contract](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md) depends on the answers.

| Question | Answer |
| --- | --- |
| Can a container upload to a Volume that it has mounted read-only? | Yes, with `batch_upload` on a second handle from `Volume.from_name`. |
| What does a write to the mount do? | It fails with `OSError(30, 'Read-only file system')`. |
| What does an upload to a path that exists do? | It raises `modal.exception.InvalidError` and says that the path exists. |
| When does the machine that started the app see an upload? | At most 1.1 seconds after the upload returned, in 10 of 10 rounds. That includes the time between two looks and the read. |
| When does a second container see it after `Volume.reload()`? | At most 0.2 seconds after the upload returned, in 10 of 10 rounds. |
| Does `Dict.put(skip_if_exists=True)` keep the first value? | Yes. The first call returned `True` and the second `False`. |
| Is `current_function_call_id()` in the container the ID that `spawn` returned? | Yes. |
| Does Modal rerun a killed container with `retries=0`? | Yes, in a detached ephemeral app, with the same function call ID. |
| Does a detached app stop when its calls have settled? | Yes. It was stopped with no container at the second look, about 5 seconds after the first. |

## Method

One container uploaded ten pairs of files, one second apart. Each pair was a payload and then a
small receipt in an upload of its own. Nine payloads had 2,000 bytes and the last one had 64 MiB.
Meanwhile the local process listed the folder every 0.2 seconds, and a second container reloaded
the Volume every 0.1 seconds. Every receipt that either one saw was there with its payload, and
every receipt that the local process read was whole.

Another app had one function that killed its own process on the first start, which it recognized
by an entry in the Dict.

## Limits

- The delays compare the clocks of two machines. One delay in the second container was slightly
  negative.
- The probe ran once, in one region that Modal chose, with one uploading container.
- It used no GPU and caused no preemption. A killed process is not proof of what Modal does after
  a preemption.
- The cost was not read from the bill.
