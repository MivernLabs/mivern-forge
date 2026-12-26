"""Sign the temporary keys with which the worker of one attempt reaches its files in R2.

The format is the one of Cloudflare for signing without a request to its API:
https://developers.cloudflare.com/r2/examples/authenticate-r2-temp-credentials/
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from urllib.parse import urlsplit

from pydantic import ConfigDict

from mivern_forge.compute.r2_credentials import ParentKey, SignedKey
from mivern_forge.compute.r2_objects import R2Bucket
from mivern_forge.compute.records import ComputeRecord, PathPart
from mivern_forge.compute.remote import RemoteTask

_READ_ACTIONS = ("GetObject", "HeadObject", "ListObjectsV2")
_WRITE_ACTIONS = (
    *_READ_ACTIONS,
    "PutObject",
    "CreateMultipartUpload",
    "UploadPart",
    "CompleteMultipartUpload",
    "AbortMultipartUpload",
)
# A wrapper that is late can still save its last files.
_AFTER_DEADLINE = timedelta(minutes=10)
# The longest lifetime that the API of Cloudflare gives a temporary key.
_LONGEST = timedelta(days=7)
# Each request carries the token in a header. Cloudflare documents 128 KB for all headers of a
# request. R2 documents no limit for the token, so this one is a guess with room to spare.
_TOKEN_BYTES = 64 * 1024


class WorkerAccess(ComputeRecord):
    """What the worker of one attempt needs to reach its files. It holds secrets.

    ``write`` covers the folder of the attempt. ``read`` covers what the step reads from other
    folders, and is None if there is nothing.
    """

    model_config = ConfigDict(hide_input_in_errors=True)

    bucket: R2Bucket
    execution_key: PathPart
    write: SignedKey
    read: SignedKey | None


def sign_worker_access(
    task: RemoteTask, bucket: R2Bucket, key: ParentKey, *, now: datetime
) -> WorkerAccess:
    """Sign the keys for one attempt, which work until 10 minutes after its deadline.

    Raise ValueError if they would have to work for more than 7 days, or if the step reads more
    folders than one key can name.
    """
    expires = task.limits.deadline + _AFTER_DEADLINE
    if expires - now > _LONGEST:
        raise ValueError(
            f"Step {task.attempt.step} can take until {task.limits.deadline:%Y-%m-%d %H:%M %Z}, "
            "and a key for its files in R2 works for at most 7 days. Lower max_queue_time or "
            "max_duration"
        )

    def sign(actions: Sequence[str], folders: Iterable[str]) -> SignedKey:
        # The slash at the end keeps out a folder whose name only starts the same.
        prefixes = [f"{bucket.key(folder)}/" for folder in folders]
        return _sign(bucket, key, actions, prefixes, now, expires)

    folders = _folders_to_read(task)
    read = sign(_READ_ACTIONS, folders) if folders else None
    if read is not None and len(read.session_token) > _TOKEN_BYTES:
        raise ValueError(
            f"Step {task.attempt.step} reads {len(folders)} folders in R2, which is too many for "
            "one key. Join some of its inputs in a step before it"
        )
    return WorkerAccess(
        bucket=bucket,
        execution_key=task.attempt.execution_key,
        write=sign(_WRITE_ACTIONS, [f"attempts/{task.attempt.execution_key}"]),
        read=read,
    )


def _folders_to_read(task: RemoteTask) -> list[str]:
    folders = [ref.path for ref in task.inputs.values()]
    folders += [f"attempts/{earlier}" for earlier in task.checkpoints.earlier_attempts]
    if task.request.resume_checkpoint is not None:
        folders.append(task.request.resume_checkpoint.path)
    return list(dict.fromkeys(folders))


def _sign(
    bucket: R2Bucket,
    key: ParentKey,
    actions: Sequence[str],
    prefixes: Sequence[str],
    now: datetime,
    expires: datetime,
) -> SignedKey:
    claims = {
        "bucket": bucket.bucket,
        "actions": actions,
        "paths": {"prefixPaths": prefixes, "objectPaths": []},
        "sub": bucket.account,
        "iss": key.access_key_id,
        "aud": urlsplit(bucket.endpoint).netloc,
        "iat": int(now.timestamp()),
        "exp": int(expires.timestamp()),
    }
    content = f"{_encoded({'alg': 'HS256', 'typ': 'JWT'})}.{_encoded(claims)}"
    signature = hmac.digest(key.secret_access_key.encode(), content.encode(), "sha256")
    token = f"{content}.{_base64url(signature)}"
    return SignedKey(
        access_key_id=key.access_key_id,
        secret_access_key=hashlib.sha256(token.encode()).hexdigest(),
        session_token=base64.b64encode(f"jwt/{token}".encode()).decode(),
    )


def _encoded(value: Mapping[str, object]) -> str:
    return _base64url(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())


def _base64url(content: bytes) -> str:
    return base64.urlsafe_b64encode(content).rstrip(b"=").decode()
