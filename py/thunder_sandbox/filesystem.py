"""``sandbox.filesystem``: moving files to and from a sandbox.

Transfers follow ``docker cp``; see ``Filesystem`` for how paths resolve.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote

from ._common.exceptions import ConnectionError, InvalidRequestError, SandboxTimeoutError
from ._common.types import TransferPhase, TransferProgress, workspace_scope
from ._sync import bridge, on_bridge
from .channels import ExecutionChannel
from .channels._transfer import parse_transfer_path
from .channels.spec import (
    DownloadRequest,
    TransferMeter,
    TransferOptions,
    TransferResult,
    UploadRequest,
)

if TYPE_CHECKING:
    from .sandbox import Sandbox


def _upload_source(local_path: str | os.PathLike[str]) -> tuple[Path, bool]:
    """The local source, and whether its path asks for only its contents:
    ``dir/.``, as with ``cp`` and ``scp``, or ``.`` alone, as through 0.9.0."""
    text = os.fspath(local_path)
    trimmed = text.rstrip(os.sep) or text
    if trimmed == ".":
        return Path("."), True
    source = parse_transfer_path(trimmed, separator=os.sep)
    return Path(source.path), source.contents_only


async def _absolute(channel: ExecutionChannel, path: str, what: str) -> str:
    """A sandbox path made absolute by the channel. Nothing is expanded."""
    if not isinstance(path, str) or not path:
        # "" would otherwise resolve to the sandbox's / (or home).
        raise InvalidRequestError(f"{what} must be a non-empty path in the sandbox")
    return await channel.absolute(path)


# Transfers running in the background. The event loop keeps only weak
# references to tasks, so a transfer whose handle is dropped is held here
# until it ends.
_RUNNING: set[asyncio.Task[str]] = set()


def _settled(task: asyncio.Task[str]) -> None:
    _RUNNING.discard(task)
    # A failure is kept for wait() to raise, and retrieved here so asyncio
    # doesn't log it when nobody waits, as a Process's exit isn't either.
    if not task.cancelled():
        task.exception()


class Transfer:
    """An upload or download started by ``sandbox.filesystem.start_upload``
    or ``start_download``. It runs in the background whether or not anyone
    waits for it, as long as its client is open.

    ``progress`` says how far it has got; ``wait`` waits for it to finish
    and returns where it was put, or raises why it failed.
    """

    def __init__(self, meter: TransferMeter, operation: Awaitable[TransferResult], what: str) -> None:
        self._meter = meter
        self._what = what
        self._task: asyncio.Task[str] = asyncio.get_running_loop().create_task(self._run(operation))
        _RUNNING.add(self._task)
        self._task.add_done_callback(_settled)

    async def _run(self, operation: Awaitable[TransferResult]) -> str:
        try:
            result = await operation
        except BaseException:
            self._meter.phase(TransferPhase.FAILED)
            raise
        self._meter.phase(TransferPhase.DONE)
        return result.path

    @property
    def progress(self) -> TransferProgress:
        """How far it has got, as last reported: immediate, without asking
        the sandbox, and safe to read from any thread. See
        ``TransferProgress``."""
        return self._meter.progress

    @on_bridge
    async def wait_async(self, *, timeout_sec: float | None = None) -> str:
        """Awaitable form of ``wait``."""
        try:
            # Shielded: giving up on this wait leaves the transfer running.
            return await asyncio.wait_for(asyncio.shield(self._task), timeout=timeout_sec)
        except asyncio.TimeoutError:
            if self._task.done():
                raise  # the transfer's own timeout_sec
            raise SandboxTimeoutError(
                f"{self._what} did not finish within {timeout_sec} seconds"
            ) from None

    def wait(self, *, timeout_sec: float | None = None) -> str:
        """Wait until ``DONE`` and return the path it was put at, as
        ``docker cp`` names it: the destination, or the source's name inside
        it when the destination is an existing directory.

        Raises the transfer's error if it ``FAILED``. ``timeout_sec`` limits
        only this wait: on expiry it raises ``SandboxTimeoutError`` and the
        transfer carries on (the ``timeout_sec`` given to ``upload`` or
        ``download`` bounds the transfer itself)."""
        return bridge().run(self.wait_async(timeout_sec=timeout_sec))


class Filesystem:
    """A sandbox's files, as ``sandbox.filesystem``: copies in and out,
    following ``docker cp``.

    A relative sandbox path starts from ``/``, as ``exec``'s ``workdir``
    does (not from the sandbox's working directory, where ``exec`` starts by
    default). On a sandbox created without an image before SDK 1.0, it starts
    from the default user's home instead. Nothing is expanded: ``~/x`` means
    ``/~/x``. Local paths are relative to this process's working directory.

    ``upload`` and ``download`` return once the copy has finished, and raise
    if it failed. ``start_upload`` and ``start_download`` return a
    ``Transfer`` as soon as it has started, for its progress or to do other
    work meanwhile; ``wait()`` on it for the result.
    """

    def __init__(self, sandbox: Sandbox) -> None:
        self._sandbox = sandbox

    async def _upload(
        self,
        local_path: str | os.PathLike[str],
        remote_path: str,
        contents_only: bool,
        user: int | str | None,
        group: int | str | None,
        timeout_sec: float | None,
        meter: TransferMeter | None,
    ) -> tuple[ExecutionChannel, UploadRequest]:
        """The channel and request for an upload, checked: a bad argument, or
        an option the channel doesn't support, raises here."""
        source, source_contents_only = _upload_source(local_path)
        channel = await self._sandbox._get_channel()
        request = UploadRequest(
            local_path=source,
            destination=await _absolute(channel, remote_path, "upload destination"),
            options=TransferOptions(
                contents_only=contents_only or source_contents_only, timeout_sec=timeout_sec
            ),
            user=user,
            group=group,
            meter=meter,
        )
        # The source (exists, a file or a directory, named), and the
        # channel's support for user and group.
        channel.check_upload(request)
        return channel, request

    async def _download(
        self,
        remote_path: str,
        local_path: str | os.PathLike[str],
        contents_only: bool,
        timeout_sec: float | None,
        meter: TransferMeter | None,
    ) -> tuple[ExecutionChannel, DownloadRequest]:
        """The channel and request for a download, checked: a local
        destination it can't land at, or an option the channel doesn't
        support, raises here."""
        channel = await self._sandbox._get_channel()
        source = parse_transfer_path(
            await _absolute(channel, remote_path, "download source"), separator="/"
        )
        request = DownloadRequest(
            source=source.path,
            local_path=Path(local_path),
            options=TransferOptions(
                contents_only=contents_only or source.contents_only, timeout_sec=timeout_sec
            ),
            meter=meter,
        )
        channel.check_download(request)
        return channel, request

    @on_bridge
    async def upload_async(
        self,
        local_path: str | os.PathLike[str],
        remote_path: str,
        *,
        contents_only: bool = False,
        user: int | str | None = None,
        group: int | str | None = None,
        timeout_sec: float | None = None,
    ) -> str:
        """Awaitable form of ``upload``. Cancelling it cancels the copy."""
        channel, request = await self._upload(
            local_path, remote_path, contents_only, user, group, timeout_sec, None
        )
        return (await channel.upload(request)).path

    def upload(
        self,
        local_path: str | os.PathLike[str],
        remote_path: str,
        *,
        contents_only: bool = False,
        user: int | str | None = None,
        group: int | str | None = None,
        timeout_sec: float | None = None,
    ) -> str:
        """Copy a local file or directory into the sandbox at ``remote_path``,
        and return the path it was put at, as ``docker cp`` names it. Returns
        once the copy has finished; raises if it failed. ``start_upload``
        does the same in the background.

        As with ``docker cp``: if ``remote_path`` is an existing directory, the
        source goes inside it under its own name; otherwise it becomes
        ``remote_path``. Missing parent directories are created. Nothing
        changes until the whole source has arrived. A relative
        ``remote_path`` starts from ``/`` (see ``Filesystem``).

        - ``contents_only`` copies a directory's contents rather than the
          directory itself; a ``local_path`` ending in ``/.`` (or ``.``
          alone) means the same.
        - ``user`` and ``group``, a name or an ID, own what lands. Default
          root.
        - ``timeout_sec`` bounds the whole transfer. Default: no limit.
        """
        return bridge().run(self.upload_async(
            local_path, remote_path, contents_only=contents_only, user=user, group=group,
            timeout_sec=timeout_sec,
        ))

    @on_bridge
    async def start_upload_async(
        self,
        local_path: str | os.PathLike[str],
        remote_path: str,
        *,
        contents_only: bool = False,
        user: int | str | None = None,
        group: int | str | None = None,
        timeout_sec: float | None = None,
    ) -> Transfer:
        """Awaitable form of ``start_upload``."""
        meter = TransferMeter()
        channel, request = await self._upload(
            local_path, remote_path, contents_only, user, group, timeout_sec, meter
        )
        return Transfer(meter, channel.upload(request), f"upload to sandbox {self._sandbox.id}")

    def start_upload(
        self,
        local_path: str | os.PathLike[str],
        remote_path: str,
        *,
        contents_only: bool = False,
        user: int | str | None = None,
        group: int | str | None = None,
        timeout_sec: float | None = None,
    ) -> Transfer:
        """Start ``upload`` in the background and return its ``Transfer``:
        ``progress`` says how far it has got, and ``wait()`` waits for it to
        finish and returns the path, or raises why it failed.

        A bad argument, or an option the sandbox doesn't support, raises
        here; anything after that only from ``Transfer.wait``. The copy is
        cancelled if this process exits first.
        """
        return bridge().run(self.start_upload_async(
            local_path, remote_path, contents_only=contents_only, user=user, group=group,
            timeout_sec=timeout_sec,
        ))

    @on_bridge
    async def download_async(
        self,
        remote_path: str,
        local_path: str | os.PathLike[str],
        *,
        contents_only: bool = False,
        timeout_sec: float | None = None,
    ) -> str:
        """Awaitable form of ``download``. Cancelling it cancels the copy."""
        channel, request = await self._download(remote_path, local_path, contents_only, timeout_sec, None)
        return (await channel.download(request)).path

    def download(
        self,
        remote_path: str,
        local_path: str | os.PathLike[str],
        *,
        contents_only: bool = False,
        timeout_sec: float | None = None,
    ) -> str:
        """Copy a file or directory from the sandbox to ``local_path``, and
        return the path it was put at, as ``docker cp`` names it. Returns
        once the copy has finished; raises if it failed, such as for a source
        that doesn't exist. ``start_download`` does the same in the
        background.

        As with ``docker cp``: if ``local_path`` is an existing directory, the
        source goes inside it under its own name; otherwise it becomes
        ``local_path``. Missing parent directories are created. Nothing
        changes until the whole source has arrived. A relative
        ``remote_path`` starts from ``/`` (see ``Filesystem``).

        - ``contents_only`` copies a directory's contents rather than the
          directory itself; a ``remote_path`` ending in ``/.`` means the same.
        - ``timeout_sec`` bounds the whole transfer. Default: no limit.
        """
        return bridge().run(self.download_async(
            remote_path, local_path, contents_only=contents_only, timeout_sec=timeout_sec,
        ))

    @on_bridge
    async def start_download_async(
        self,
        remote_path: str,
        local_path: str | os.PathLike[str],
        *,
        contents_only: bool = False,
        timeout_sec: float | None = None,
    ) -> Transfer:
        """Awaitable form of ``start_download``."""
        meter = TransferMeter()
        channel, request = await self._download(remote_path, local_path, contents_only, timeout_sec, meter)
        return Transfer(
            meter, channel.download(request),
            f"download {request.source} from sandbox {self._sandbox.id}",
        )

    def start_download(
        self,
        remote_path: str,
        local_path: str | os.PathLike[str],
        *,
        contents_only: bool = False,
        timeout_sec: float | None = None,
    ) -> Transfer:
        """Start ``download`` in the background and return its ``Transfer``:
        ``progress`` says how far it has got, and ``wait()`` waits for it to
        finish and returns the path, or raises why it failed.

        A bad argument raises here; anything after that, such as a source
        that doesn't exist, only from ``Transfer.wait``. The copy is
        cancelled if this process exits first.
        """
        return bridge().run(self.start_download_async(
            remote_path, local_path, contents_only=contents_only, timeout_sec=timeout_sec,
        ))

    @on_bridge
    async def snapshot_async(self, name: str | None = None) -> str:
        """Awaitable form of ``snapshot``."""
        if name is not None and (
            not isinstance(name, str) or not name.strip() or len(name) > 128
        ):
            raise InvalidRequestError("snapshot name must be a non-empty string of at most 128 characters")
        sandbox = self._sandbox
        workspace_id = sandbox.workspace_id
        response = await sandbox._client._request(
            "POST",
            f"/sandboxes/{quote(sandbox.id, safe='')}/snapshot",
            body={"name": name} if name is not None else {},
            query=workspace_scope(workspace_id),
        )
        snapshot_id = response.get("id")
        if not isinstance(snapshot_id, str) or not snapshot_id:
            raise ConnectionError("Thunder did not return a snapshot ID")
        return snapshot_id

    def snapshot(self, name: str | None = None) -> str:
        """Snapshot the sandbox's filesystem, live, and return the snapshot's
        ID at once, while Thunder takes it in the background.

        The filesystem is captured a few seconds after this returns, not as
        it returns: writes made meanwhile may or may not be in the snapshot.
        ``Snapshot.from_id(snapshot_id).wait_until_ready()`` returns once it
        is taken and saved; anything written after that is not in it.

        The snapshot keeps every file the sandbox changed, the image it runs
        and its image command (entrypoint, cmd, workdir), but not memory or
        running processes; files being written as it is taken may be caught
        part-way, as after a power cut. Start sandboxes from it with
        ``Sandbox.create(image=Image.from_snapshot(snapshot_id))``; follow
        it with ``Snapshot.from_id(snapshot_id)``.

        Only a ready sandbox can be snapshotted, one snapshot at a time; the
        API refuses a sandbox it can't snapshot. ``name`` labels it, at most
        128 characters; default, the sandbox's ID and the time.
        """
        return bridge().run(self.snapshot_async(name))
