"""Find rented machines that should not run any more."""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from datetime import UTC, datetime

from mivern_forge.compute.remote import AttemptEnded, ProviderRefused, ProviderUnavailable
from mivern_forge.compute.vast import _AFTER_DEADLINE, _deadline, _key
from mivern_forge.compute.vast_client import VastClient, VastInstance
from mivern_forge.compute.vast_offers import _duration

# An execution key is a UUID, and the deadline is in seconds since 1970.
_LABEL = re.compile(r"forge-[0-9a-f]{32}-[1-9][0-9]{0,10}")


def end_old_machines(
    client: VastClient,
    ended: AttemptEnded,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> Iterator[str]:
    """Destroy the machines of this workspace whose attempt has ended or is overdue.

    ``ended`` knows the attempts of this workspace. A machine of another workspace is only named.
    Return what a person has to know. A Vast.ai that does not answer raises nothing, because the
    machine has two other parts that end it.
    """
    try:
        instances = client.list_instances()
    except (ProviderUnavailable, ProviderRefused) as error:
        yield f"Forge could not look for old machines at Vast.ai. {error}"
        return
    for instance in instances:
        label = instance.label or ""
        if _LABEL.fullmatch(label) is None:
            continue
        late = now() - _deadline(label)
        overdue = late >= _AFTER_DEADLINE
        known = ended(_key(label))
        if known or (overdue and known is not None):
            reason = f"passed its end time {_duration(late)} ago" if overdue else "has ended"
            yield _end(client, instance, f"Its attempt {_key(label)} {reason}")
        elif overdue:
            yield (
                f"Instance {instance.id} of another Forge workspace passed its end time "
                f"{_duration(late)} ago and can cost money. {_advice(instance)}"
            )


def _end(client: VastClient, instance: VastInstance, reason: str) -> str:
    try:
        client.destroy_instance(instance.id)
    except (ProviderUnavailable, ProviderRefused) as error:
        return (
            f"Forge could not destroy instance {instance.id}, which can cost money. {reason}. "
            f"{error}. {_advice(instance)}"
        )
    return f"Vast.ai destroys instance {instance.id}. {reason}"


def _advice(instance: VastInstance) -> str:
    return f"To destroy it: vastai destroy instance {instance.id}"
