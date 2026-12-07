"""``sandbox.filesystem``: moving files to and from a sandbox.

Transfers follow the rules in ``channels.spec`` (modelled on ``docker cp``).

Sandbox paths may be relative, resolved here before a request is built, as
through 0.9.0: on VM and container sandboxes from ``/``, as ``docker cp``
does (not from the image's WORKDIR); on image-less sandboxes from the
default user's home (``SSHHostChannel.absolute``). Nothing is expanded: ``~/x`` is
``/~/x``. Local paths are relative to the process's working directory.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote

from ._common.exceptions import ConnectionError, InvalidRequestError
from ._common.types import MAIN_WORKSPACE_ID
from ._sync import bridge, on_bridge
from .channels import ExecutionChannel
from .channels._transfer import parse_transfer_path
from .channels.spec import DownloadRequest, TransferOptions, UploadRequest
from .channels.ssh_host_channel import SSHHostChannel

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
    """A sandbox path made absolute as through 0.9.0: from ``/`` on VM and
    container sandboxes, as ``docker cp`` does, and from the SSH user's home
    on image-less ones. Nothing is expanded."""
    if not isinstance(path, str) or not path:
        # "" would otherwise resolve to the sandbox's / (or home).
        raise InvalidRequestError(f"{what} must be a non-empty path in the sandbox")
    if path.startswith("/"):
        return path
    if isinstance(channel, SSHHostChannel):
        return await channel.absolute(path)
    return "/" + path


class Filesystem:
    """A sandbox's files, as ``sandbox.filesystem``: copies in and out,
    following ``docker cp``.

    A relative sandbox path starts from ``/`` on sandboxes with an image (not
    from the image's WORKDIR, as ``exec`` does), and from the default user's
    home on image-less ones. Nothing is expanded: ``~/x`` means ``/~/x``. Local
    paths are relative to this process's working directory.
    """

    def __init__(self, sandbox: Sandbox) -> None:
        self._sandbox = sandbox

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
    ) -> None:
        """Awaitable form of ``upload``."""
        source, source_contents_only = _upload_source(local_path)
        channel = await self._sandbox._get_channel()
        # The channel checks the source (exists, a file or a directory, named)
        # and its own support for user and group before touching the sandbox.
        await channel.upload(UploadRequest(
            local_path=source,
            destination=await _absolute(channel, remote_path, "upload destination"),
            options=TransferOptions(
                contents_only=contents_only or source_contents_only, timeout_sec=timeout_sec
            ),
            user=user,
            group=group,
        ))

    def upload(
        self,
        local_path: str | os.PathLike[str],
        remote_path: str,
        *,
        contents_only: bool = False,
        user: int | str | None = None,
        group: int | str | None = None,
        timeout_sec: float | None = None,
    ) -> None:
        """Copy a local file or directory into the sandbox at ``remote_path``.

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
        bridge().run(self.upload_async(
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
    ) -> None:
        """Awaitable form of ``download``."""
        channel = await self._sandbox._get_channel()
        source = parse_transfer_path(
            await _absolute(channel, remote_path, "download source"), separator="/"
        )
        await channel.download(DownloadRequest(
            source=source.path,
            local_path=Path(local_path),
            options=TransferOptions(
                contents_only=contents_only or source.contents_only, timeout_sec=timeout_sec
            ),
        ))

    def download(
        self,
        remote_path: str,
        local_path: str | os.PathLike[str],
        *,
        contents_only: bool = False,
        timeout_sec: float | None = None,
    ) -> None:
        """Copy a file or directory from the sandbox to ``local_path``.

        As with ``docker cp``: if ``local_path`` is an existing directory, the
        source goes inside it under its own name; otherwise it becomes
        ``local_path``. Missing parent directories are created. Nothing
        changes until the whole source has arrived. A relative
        ``remote_path`` starts from ``/`` (see ``Filesystem``).

        - ``contents_only`` copies a directory's contents rather than the
          directory itself; a ``remote_path`` ending in ``/.`` means the same.
        - ``timeout_sec`` bounds the whole transfer. Default: no limit.
        """
        bridge().run(self.download_async(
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
            query={} if workspace_id == MAIN_WORKSPACE_ID else {"workspace_id": workspace_id},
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

        Only sandboxes started from an image can be snapshotted, and only
        once ready; one snapshot of a sandbox is taken at a time. The API
        refuses a sandbox it can't snapshot. ``name`` labels it, at most 128 characters; default,
        the sandbox's ID and the time.
        """
        return bridge().run(self.snapshot_async(name))
