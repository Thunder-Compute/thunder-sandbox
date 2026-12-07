"""Snapshots of a sandbox's filesystem.

``sandbox.filesystem.snapshot()`` takes one and returns its ID; ``Snapshot``
is a handle on it, and ``Image.from_snapshot`` starts new sandboxes from it.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime
from enum import Enum
from typing import Any
from urllib.parse import quote

from ._common.exceptions import (
    ConnectionError,
    InvalidRequestError,
    SandboxError,
    SandboxTimeoutError,
)
from ._common.timestamps import parse_time
from ._common.types import MAIN_WORKSPACE_ID
from ._sync import bridge, on_bridge
from .client import Client

SNAPSHOT_ID_PREFIX = "snap-"
# A snapshot is polled after 2 seconds, then twice as long each time, up to
# this: the backup takes minutes, and every poll counts against the
# organization's rate limit.
SNAPSHOT_POLL_MAX_DELAY_SECONDS = 15.0


class SnapshotStatus(str, Enum):
    """Where a snapshot is: still being taken, ready to start sandboxes
    from, or failed for good."""

    CREATING = "CREATING"
    READY = "READY"
    FAILED = "FAILED"


class SnapshotFailedError(SandboxError):
    """The snapshot failed and can't be used; take another one."""


class Snapshot:
    """A handle on one snapshot of a sandbox's filesystem.

    Get one with ``from_id`` (from the ID ``sandbox.filesystem.snapshot()``
    returns) or ``list``. ``from_id`` makes no request: the properties are
    None until ``refresh`` or ``wait_until_ready`` reads the snapshot.

    A snapshot holds the sandbox's writable layer (every file it changed over
    its image), the image itself, and the image command it ran (entrypoint,
    cmd, workdir). Memory and running processes are not kept: a sandbox
    started from it boots afresh and runs that command again.
    """

    def __init__(
        self,
        client: Client,
        snapshot_id: str,
        *,
        workspace: str | None = None,
        response: dict[str, Any] | None = None,
    ) -> None:
        self._client = client
        self._id = snapshot_id
        # A workspace name is resolved at the first request, so from_id makes
        # none; once read, the snapshot's own workspace_id replaces it.
        self._workspace = workspace
        self._workspace_id: str | None = None
        self._response: dict[str, Any] = {}
        if response is not None:
            self._update(response)

    @staticmethod
    def from_id(
        snapshot_id: str, *, workspace: str | None = None, client: Client | None = None
    ) -> Snapshot:
        """The snapshot with this ID, without reading it. ``workspace`` is the
        one the sandbox was in (a name or ``ws-`` ID; default
        ``TNR_WORKSPACE``, else main)."""
        _check_snapshot_id(snapshot_id)
        return Snapshot(client or Client.default(), snapshot_id, workspace=workspace)

    @staticmethod
    @on_bridge
    async def list_async(
        *, workspace: str | None = None, client: Client | None = None
    ) -> list[Snapshot]:
        """Awaitable form of ``list``."""
        resolved_client = client or Client.default()
        workspace_id = await resolved_client._resolve_workspace(workspace)
        response = await resolved_client._request_json(
            "GET", "/sandbox-snapshots", query=_scope(workspace_id)
        )
        if not isinstance(response, list):
            raise ConnectionError("Thunder returned an unexpected response")
        return [
            Snapshot(resolved_client, str(item["id"]), workspace=workspace_id, response=item)
            for item in response
            if isinstance(item, dict) and item.get("id")
        ]

    @staticmethod
    def list(*, workspace: str | None = None, client: Client | None = None) -> list[Snapshot]:
        """One workspace's sandbox snapshots (``workspace``,
        ``TNR_WORKSPACE``, or main), newest first."""
        return bridge().run(Snapshot.list_async(workspace=workspace, client=client))

    @on_bridge
    async def refresh_async(self) -> Snapshot:
        """Awaitable form of ``refresh``."""
        response = await self._client._request(
            "GET", _snapshot_path(self._id), query=_scope(await self._resolve_workspace())
        )
        self._update(response)
        return self

    def refresh(self) -> Snapshot:
        """Re-read the snapshot's state from the API."""
        return bridge().run(self.refresh_async())

    @on_bridge
    async def wait_until_ready_async(self, *, timeout_sec: float | None = 3600) -> Snapshot:
        """Awaitable form of ``wait_until_ready``."""
        if timeout_sec is not None and timeout_sec <= 0:
            raise InvalidRequestError("timeout_sec must be positive or None")
        deadline = None if timeout_sec is None else time.monotonic() + timeout_sec
        delay = 2.0
        while True:
            await self.refresh_async()
            if self.status is SnapshotStatus.READY:
                return self
            if self.status is SnapshotStatus.FAILED:
                raise SnapshotFailedError(f"snapshot {self._id} failed", code="snapshot_failed")
            wait = delay
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SandboxTimeoutError(
                        f"snapshot {self._id} was not ready within {timeout_sec} seconds"
                    )
                wait = min(wait, remaining)
            await asyncio.sleep(wait)
            delay = min(SNAPSHOT_POLL_MAX_DELAY_SECONDS, delay * 2)

    def wait_until_ready(self, *, timeout_sec: float | None = 3600) -> Snapshot:
        """Wait for the snapshot to be taken. Raises ``SnapshotFailedError``
        if it fails. Default timeout: an hour; a large disk takes longer.

        Waiting is optional: ``Sandbox.create(image=Image.from_snapshot(id))``
        waits for the snapshot itself.
        """
        return bridge().run(self.wait_until_ready_async(timeout_sec=timeout_sec))

    @on_bridge
    async def delete_async(self) -> None:
        """Awaitable form of ``delete``."""
        # Like a read: a snapshot outside main is found only with its workspace.
        await self._client._request(
            "DELETE", _snapshot_path(self._id), query=_scope(await self._resolve_workspace())
        )

    def delete(self) -> None:
        """Delete the snapshot, stopping it if it is still being taken.
        Sandboxes already started from it keep running."""
        bridge().run(self.delete_async())

    @property
    def id(self) -> str:
        """The snapshot's ID, ``snap-...``."""
        return self._id

    @property
    def workspace_id(self) -> str | None:
        """The workspace the snapshot is in, the sandbox's; None before the
        first read."""
        return self._workspace_id

    @property
    def status(self) -> SnapshotStatus | None:
        """As last read, or None before the first read."""
        value = self._response.get("status")
        try:
            return SnapshotStatus(value) if value else None
        except ValueError:
            raise ConnectionError(f"Thunder returned an unknown snapshot status: {value!r}")

    @property
    def name(self) -> str | None:
        """The snapshot's label; by default the sandbox's ID and the time."""
        return self._response.get("name") or None

    @property
    def sandbox_id(self) -> str | None:
        """The sandbox it was taken of."""
        return self._response.get("sandbox_id") or None

    @property
    def storage_gib(self) -> int | None:
        """That sandbox's disk size, the least a sandbox started from the
        snapshot gets: a smaller ``storage_gib`` is raised to it."""
        value = self._response.get("storage_gib")
        return value if isinstance(value, int) and not isinstance(value, bool) else None

    @property
    def created_at(self) -> datetime | None:
        value = self._response.get("created_at")
        return parse_time(value) if isinstance(value, str) and value else None

    async def _resolve_workspace(self) -> str:
        if self._workspace_id is None:
            self._workspace_id = await self._client._resolve_workspace(self._workspace)
        return self._workspace_id

    def _update(self, response: dict[str, Any]) -> None:
        if response.get("id") not in (None, self._id):
            raise ConnectionError("Thunder returned another snapshot")
        self._response = response
        workspace_id = response.get("workspace_id")
        if isinstance(workspace_id, str) and workspace_id:
            self._workspace_id = workspace_id

    def __repr__(self) -> str:
        status = self.status
        return f"Snapshot({self._id!r}" + (f", status={status.value}" if status else "") + ")"


def _check_snapshot_id(snapshot_id: object) -> None:
    if (
        not isinstance(snapshot_id, str)
        or not snapshot_id.startswith(SNAPSHOT_ID_PREFIX)
        or len(snapshot_id) == len(SNAPSHOT_ID_PREFIX)
        or "/" in snapshot_id
        or any(character.isspace() for character in snapshot_id)
    ):
        raise InvalidRequestError(f"snapshot ID must look like 'snap-...', not {snapshot_id!r}")


def _snapshot_path(snapshot_id: str) -> str:
    # Encoded whole, so a "?", "#" or "%" in an ID can't change the request.
    return f"/sandbox-snapshots/{quote(snapshot_id, safe='')}"


def _scope(workspace_id: str) -> dict[str, object]:
    return {} if workspace_id == MAIN_WORKSPACE_ID else {"workspace_id": workspace_id}
