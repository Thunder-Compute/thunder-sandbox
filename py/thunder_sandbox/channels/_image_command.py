"""The image's command on the SSH channel, read from the files the sandbox
keeps for it.

A VM or timing-sensitive sandbox runs its image's command (after create's
overrides) and keeps, in one directory:

- ``status.json``: its state, replaced atomically on every change;
- ``stdout`` and ``stderr``: its output, appended across runs and never
  rotated, so a byte offset into either stays valid.

Each read here is one short command over SSH, which reconnects and resends
after a loss, like the durable jobs' reads. ``status.json`` promises:

- ``ended`` means the command won't run again under its restart policy;
- a stream is complete once the state is ``ended`` and ``stdout_open`` /
  ``stderr_open`` is false (missing in files from before those fields);
- a starting, running or restarting state written in another boot
  (``boot_id``) was interrupted by the reboot, and holds no stream: the
  restart policy decides whether it runs again.
"""

from __future__ import annotations

import asyncio
import io
import json
import shlex
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any, NoReturn

from .._common.exceptions import NotFoundError, SandboxFailedError
from .channel import ExecHandle
from .spec import IMAGE_COMMAND_ID, ExecState, ExecStatus, ExitReason

if TYPE_CHECKING:
    from ._ssh_base import _SSHChannelBase

# Where the sandbox keeps the command's state: on a VM sandbox's disk, and in
# a timing-sensitive sandbox's container, where SSH sessions land.
VM_ROOT_COMMAND_STATE = "/var/lib/thunder-sandbox/command"
GVISOR_COMMAND_STATE = "/run/thunder-image-command"
# A VM sandbox holds the command here whenever it has one, from boot: the
# command may start well after SSH does, and its state appears only then.
VM_ROOT_COMMAND_SPEC = "/run/thunder_seed/vmroot/command.json"

# Exit code of the status read when the state directory doesn't exist.
_NO_STATE_DIRECTORY = 3
_POLL_INITIAL_DELAY_SECONDS = 0.1
_POLL_MAX_DELAY_SECONDS = 1.0

_STATES = {
    "starting": ExecState.STARTING,
    "running": ExecState.RUNNING,
    # Waiting to run again: the spec's STARTING, keeping the last exit.
    "restarting": ExecState.STARTING,
    "ended": ExecState.ENDED,
}
# Every way a run ends but "interrupted" has an exit code: a signal's is
# 128 + N, and a failed start's 126 or 127, as a shell reports them.
_EXITED_REASONS = frozenset({"exited", "signaled", "failed_to_start"})


def _settle_stale(data: dict[str, Any], boot_id: str) -> None:
    """Resolve, in place, a state left by an earlier boot, before this
    boot's run has started."""
    written = data.get("boot_id")
    if not written or not boot_id or written == boot_id:
        return
    data["stdout_open"] = data["stderr_open"] = False
    state = data.get("state")
    if state in ("starting", "running"):
        data["reason"], data["exit_code"] = "interrupted", None
    elif state != "restarting":
        return
    restart, reason = data.get("restart"), data.get("reason")
    runs_again = restart == "always" or (restart == "to_exit" and reason in ("signaled", "interrupted"))
    data["state"] = "restarting" if runs_again else "ended"


def _decode_status(text: str, boot_id: str = "") -> tuple[ExecStatus, frozenset[str]]:
    """``status.json`` as an ``ExecStatus``, with the streams still open; empty
    text (no file yet) is ``STARTING``."""
    if not text.strip():
        return ExecStatus(IMAGE_COMMAND_ID, ExecState.STARTING), frozenset()
    try:
        data: Any = json.loads(text)
    except ValueError as exc:
        raise SandboxFailedError(f"the image command's status is not JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise SandboxFailedError("the image command's status is not a JSON object")
    _settle_stale(data, boot_id)
    open_streams = frozenset(name for name in ("stdout", "stderr") if data.get(f"{name}_open") is True)
    state_text = data.get("state")
    # Empty before the first run: the status file is written before the
    # command first launches, and the state only once it has.
    state = _STATES.get(state_text or "starting") if isinstance(state_text, (str, type(None))) else None
    if state is None:
        raise SandboxFailedError(f"the image command has an unknown state: {data.get('state')!r}")
    reason_text = data.get("reason") or None
    if state is ExecState.ENDED and reason_text is None:
        # Ended with no exit recorded: nothing saw how it ended.
        reason_text = "interrupted"
    reason: ExitReason | None
    returncode: int | None = None
    if reason_text is None:
        reason = None
    elif reason_text == "interrupted":
        reason = ExitReason.INTERRUPTED
    elif reason_text in _EXITED_REASONS:
        reason = ExitReason.EXITED
        code = data.get("exit_code")
        if isinstance(code, bool) or not isinstance(code, int):
            raise SandboxFailedError(f"the image command's {reason_text} exit has no exit code")
        returncode = code
    else:
        raise SandboxFailedError(f"the image command ended for an unknown reason: {reason_text!r}")
    try:
        return ExecStatus(IMAGE_COMMAND_ID, state, reason, returncode), open_streams
    except ValueError as exc:
        raise SandboxFailedError(f"the image command's status is inconsistent: {exc}") from exc


async def read_command_status(
    channel: _SSHChannelBase, directory: str, spec: str | None = None
) -> tuple[ExecStatus, frozenset[str]]:
    """The command's status now, with the streams still open.

    Before the sandbox has created ``directory``, the command is
    ``STARTING`` if ``spec`` (where the sandbox holds a command it has) exists.
    ``NotFoundError`` when there is neither: the sandbox has no command."""
    quoted = shlex.quote(directory)
    # Exits 0 with no output, read as STARTING, while only the spec exists.
    has_spec = f"[ -f {shlex.quote(spec)} ] && exit 0; " if spec else ""
    # The first line is this boot's ID (empty if unreadable), the rest the
    # status file.
    result = await channel._run(
        f"[ -d {quoted} ] || {{ {has_spec}exit {_NO_STATE_DIRECTORY}; }}; "
        "cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo; "
        f"[ -f {quoted}/status.json ] || exit 0; cat {quoted}/status.json",
        name=f"sandbox {channel._sandbox_id} image command status",
        check=False,
    )
    if result.returncode == _NO_STATE_DIRECTORY:
        raise NotFoundError(
            f"sandbox {channel._sandbox_id} keeps no image command state at {directory}"
        )
    if result.returncode != 0:
        detail = str(result.stderr or "").strip()
        raise SandboxFailedError(
            f"sandbox {channel._sandbox_id} image command status is unavailable"
            + (f": {detail}" if detail else "")
        )
    boot_id, _, status_text = str(result.stdout or "").partition("\n")
    return _decode_status(status_text, boot_id.strip())


class ImageCommandHandle(ExecHandle):
    """A read-only handle to the image's command: its state and output, never
    its stdin, terminal, termination or cleanup."""

    def __init__(
        self,
        channel: _SSHChannelBase,
        directory: str,
        status: ExecStatus,
        open_streams: frozenset[str],
        spec: str | None = None,
    ) -> None:
        self._channel = channel
        self._directory = directory
        self._spec = spec
        self._status = status
        self._open = open_streams
        self._streamed: set[str] = set()

    @property
    def exec_id(self) -> str:
        return IMAGE_COMMAND_ID

    def last_status(self) -> ExecStatus:
        return self._status

    async def poll(self) -> ExecStatus:
        self._status, self._open = await read_command_status(self._channel, self._directory, self._spec)
        return self._status

    def _complete(self, name: str) -> bool:
        """Whether a stream can grow no more, as of the last poll."""
        return self._status.state is ExecState.ENDED and name not in self._open

    async def wait(self) -> ExecStatus:
        delay = _POLL_INITIAL_DELAY_SECONDS
        while (status := await self.poll()).state is not ExecState.ENDED:
            await asyncio.sleep(delay)
            delay = min(_POLL_MAX_DELAY_SECONDS, delay * 2.0)
        return status

    def stdout(self) -> AsyncIterator[bytes]:
        return self._stream("stdout")

    def stderr(self) -> AsyncIterator[bytes]:
        return self._stream("stderr")

    def _stream(self, name: str) -> AsyncIterator[bytes]:
        if name in self._streamed:
            raise RuntimeError(f"the image command's {name} can be iterated only once per handle")
        self._streamed.add(name)
        return _CommandStream(self, name)

    @staticmethod
    def _read_only() -> NoReturn:
        raise io.UnsupportedOperation(
            "the image's command is read-only: no stdin, terminal, termination or cleanup"
        )

    async def write_stdin(self, data: bytes) -> None:
        self._read_only()

    async def close_stdin(self) -> None:
        self._read_only()

    async def resize(self, rows: int, cols: int) -> None:
        self._read_only()

    async def terminate(self, grace_period_sec: float | None = None) -> ExecStatus:
        self._read_only()

    async def cleanup(self) -> None:
        self._read_only()


class _CommandStream:
    """One of the command's output files, read by byte offset.

    An iterator object rather than a generator, so a read that fails leaves
    the offset where it was and the next step retries the same bytes.
    """

    def __init__(self, handle: ImageCommandHandle, name: str) -> None:
        self._handle = handle
        self._name = name
        self._path = f"{handle._directory}/{name}"
        self._offset = 0
        self._eof = False

    def __aiter__(self) -> _CommandStream:
        return self

    async def __anext__(self) -> bytes:
        handle = self._handle
        delay = _POLL_INITIAL_DELAY_SECONDS
        while not self._eof:
            # End of file is conclusive only when the stream was complete
            # before the read began: one completing during the read may have
            # written more, which the next read collects.
            await handle.poll()
            ended = handle._complete(self._name)
            chunk = await handle._channel._read_file(
                self._path,
                self._offset,
                name=f"sandbox {handle._channel._sandbox_id} image command {self._name}",
                missing_ok=True,
            )
            if chunk:
                # Moved only once the whole chunk is here, so a retry rereads it.
                self._offset += len(chunk)
                return chunk
            if ended:
                self._eof = True
            else:
                # Back off while there is nothing new: a long-running command
                # may stay quiet for hours.
                await asyncio.sleep(delay)
                delay = min(_POLL_MAX_DELAY_SECONDS, delay * 2.0)
        raise StopAsyncIteration
