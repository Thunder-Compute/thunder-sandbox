"""A process running in a sandbox, and its standard streams.

``Process`` is built on a channel's ``ExecHandle``, which deals only in raw
bytes. Reading (``read``, ``readline``, iteration, text decoding) is
implemented once here, so it behaves the same on every channel.

``ImageCommand`` is the read-only view of the image's command, sharing
``Process``'s output, state and exit.

Every method that does I/O comes in two forms: ``x()`` blocks, and
``await x_async()`` doesn't; both run on the SDK's bridge (``_sync``).
"""

from __future__ import annotations

import asyncio
import codecs
import concurrent.futures
import threading
from collections.abc import AsyncIterator
from typing import Generic, TypeVar, cast

from ._common.exceptions import SandboxFailedError, SandboxTimeoutError
from ._common.types import RestartPolicy
from ._sync import bridge, on_bridge
from .channels import DroppingStream, ExecHandle
from .channels.spec import ExecState, ExecStatus, ExitReason

T = TypeVar("T", str, bytes)


class StreamReader(Generic[T]):
    """A captured stdout or stderr: ``str`` with ``text=True``, else ``bytes``.

    Iterate it line by line with ``for`` or ``async for``. A stream that
    wasn't captured is empty. Text is decoded as UTF-8, with any invalid
    bytes replaced by U+FFFD rather than failing the read.
    """

    def __init__(self, chunks: AsyncIterator[bytes], *, text: bool) -> None:
        self._chunks = chunks
        self._text = text
        self._empty: T = cast(T, "" if text else b"")
        self._newline: T = cast(T, "\n" if text else b"\n")
        self._buffer: T = self._empty
        self._decoder = codecs.getincrementaldecoder("utf-8")("replace") if text else None
        self._eof = False
        # One reader at a time, so concurrent reads never interleave chunks.
        self._lock = asyncio.Lock()

    async def _fill(self) -> None:
        """Add the next chunk to the buffer, or reach end of stream. A chunk
        that fails to arrive leaves the buffer as it was, and the channel's
        stream resumes where it was, so the read can be retried."""
        try:
            chunk = await self._chunks.__anext__()
        except StopAsyncIteration:
            self._eof = True
            chunk = b""
        value: str | bytes = chunk
        if self._decoder is not None:
            value = self._decoder.decode(chunk, final=self._eof)
        self._buffer += cast(T, value)

    @property
    def bytes_dropped(self) -> int:
        """How many bytes of this stream the sandbox removed before they were
        read, and so are missing from what was read: 0 unless reading fell
        more than 192 MiB behind (see ``Sandbox.exec``). It counts the gaps
        reached so far, so it is final once the stream has been read to its
        end."""
        return self._chunks.bytes_dropped if isinstance(self._chunks, DroppingStream) else 0

    @on_bridge
    async def read_async(self, n: int = -1) -> T:
        """Awaitable form of ``read``."""
        # bool is an int, but read(True) is a mistake, not read(1).
        if isinstance(n, bool) or not isinstance(n, int):
            raise TypeError(f"read() takes an int (-1 for everything), not {type(n).__name__}")
        if n == 0:
            return self._empty
        async with self._lock:
            if n < 0:
                while not self._eof:
                    await self._fill()
                result, self._buffer = self._buffer, self._empty
                return result
            while not self._buffer and not self._eof:
                await self._fill()
            result, self._buffer = self._buffer[:n], self._buffer[n:]
            return result

    def read(self, n: int = -1) -> T:
        """Up to ``n`` characters or bytes, waiting only until some arrive;
        with ``n`` negative (the default), everything until end of stream.
        Empty at end of stream. ``n`` must be an int."""
        return bridge().run(self.read_async(n))

    @on_bridge
    async def readline_async(self) -> T:
        """Awaitable form of ``readline``."""
        async with self._lock:
            while self._newline not in self._buffer and not self._eof:
                await self._fill()
            position = self._buffer.find(self._newline)
            end = position + 1 if position >= 0 else len(self._buffer)
            result, self._buffer = self._buffer[:end], self._buffer[end:]
            return result

    def readline(self) -> T:
        """One line including its newline; empty at end of stream."""
        return bridge().run(self.readline_async())

    def __iter__(self) -> StreamReader[T]:
        return self

    def __next__(self) -> T:
        line = self.readline()
        if not line:
            raise StopIteration
        return line

    def __aiter__(self) -> StreamReader[T]:
        return self

    async def __anext__(self) -> T:
        line = await self.readline_async()
        if not line:
            raise StopAsyncIteration
        return line


class StreamWriter(Generic[T]):
    """The stdin of a PTY process (its terminal) or of one started with
    ``stdin=True``. Any other process has none, and sending to it raises
    ``io.UnsupportedOperation`` from ``drain``. Stdin is never captured or
    kept.

    ``write`` and ``write_eof`` return at once and start sending in the
    background, in order: what is written while a send is under way goes
    with the next one. ``drain`` waits until everything written so far has
    been accepted by the process, and raises if sending failed. Call it
    from time to time when writing a lot, so the buffer stays small while a
    process reads slowly.

    A send that fails stops sending, and keeps the data it was sending, and
    everything after it, buffered. The next ``drain`` raises the error; the
    ``drain`` after it, or a ``write``, sends again. Whether that helps
    depends on when the sandbox was created:

    - On a sandbox created with SDK 1.0 or later, the process outlives the
      connection: sending again resends from the first byte the process
      hasn't accepted, and the sandbox drops bytes it already has.
    - On one from before SDK 1.0, a failed send means the connection carrying stdin broke: the process attached
      to it is gone, part of the data may already have reached it, and
      sending fails again.
    """

    # The most one send carries; later data waits for the next one.
    _BATCH_BYTES = 1 << 20

    def __init__(self, handle: ExecHandle, *, text: bool) -> None:
        self._handle = handle
        self._text = text
        # Written from any thread, sent from the bridge: guarded by _mutex.
        self._mutex = threading.Lock()
        self._pending: list[bytes] = []
        self._eof_pending = False
        self._closed = False
        self._sending = False
        self._error: Exception | None = None
        self._sender: asyncio.Future[None] | concurrent.futures.Future[None] | None = None
        # On the bridge: the sender notifies it after every step, for drain.
        self._changed = asyncio.Condition()

    def write(self, data: T) -> None:
        """Buffer ``data`` and start sending it; ``drain`` waits for it."""
        if self._text and not isinstance(data, str):
            raise TypeError(f"write() takes str with text=True, not {type(data).__name__}")
        if not self._text and not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(f"write() takes bytes with text=False, not {type(data).__name__}")
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        with self._mutex:
            if self._eof_pending or self._closed:
                raise ValueError("stdin is closed: write_eof() was called")
            if not payload:
                return
            self._pending.append(payload)
        self._start()

    def write_eof(self) -> None:
        """Close stdin once everything written before it has been sent."""
        with self._mutex:
            if self._closed or self._eof_pending:
                return
            self._eof_pending = True
        self._start()

    @on_bridge
    async def drain_async(self) -> None:
        """Awaitable form of ``drain``."""
        async with self._changed:
            while True:
                with self._mutex:
                    error, self._error = self._error, None
                    outstanding = bool(self._pending) or (self._eof_pending and not self._closed)
                if error is not None:
                    # Raised once; the next drain sends again.
                    raise error
                if not outstanding:
                    return
                self._start()
                await self._changed.wait()

    def drain(self) -> None:
        """Return once everything written has been accepted by the process;
        raise if sending failed."""
        bridge().run(self.drain_async())

    def _start(self) -> None:
        """Start the sender unless it is running or a failure is still to be
        reported (by drain, which then calls this again)."""
        with self._mutex:
            if self._sending or self._error is not None:
                return
            self._sending = True
        owner = bridge()
        try:
            if owner.owns_current_loop():
                self._sender = asyncio.ensure_future(self._send())
            else:
                self._sender = owner._submit(self._send())
        except BaseException:
            with self._mutex:
                self._sending = False
            raise

    async def _send(self) -> None:
        """Send what is buffered, a batch at a time, until nothing is left."""
        try:
            while True:
                with self._mutex:
                    count = size = 0
                    while count < len(self._pending) and size < self._BATCH_BYTES:
                        size += len(self._pending[count])
                        count += 1
                    eof = not count and self._eof_pending and not self._closed
                    if not count and not eof:
                        self._sending = False
                        break
                    batch = b"".join(self._pending[:count])
                if count:
                    await self._handle.write_stdin(batch)
                    with self._mutex:
                        # Dropped only once accepted, so a failed send resends it.
                        del self._pending[:count]
                else:
                    await self._handle.close_stdin()
                    with self._mutex:
                        self._closed, self._eof_pending = True, False
                await self._notify()
        except Exception as exc:  # noqa: BLE001 - kept for drain to raise
            with self._mutex:
                self._error, self._sending = exc, False
        except BaseException:
            with self._mutex:
                self._sending = False
            raise
        await self._notify()

    async def _notify(self) -> None:
        async with self._changed:
            self._changed.notify_all()


class _ProcessBase(Generic[T]):
    """What a ``Process`` and the ``ImageCommand`` share: output, state and
    exit. ``state``, ``returncode`` and ``exit_reason`` are as last observed;
    ``refresh``, ``poll`` and ``wait`` observe again."""

    def __init__(self, handle: ExecHandle, *, text: bool) -> None:
        self._handle = handle
        self._status: ExecStatus | None = None
        self.stdout: StreamReader[T] = StreamReader(handle.stdout(), text=text)
        self.stderr: StreamReader[T] = StreamReader(handle.stderr(), text=text)

    def _last_status(self) -> ExecStatus | None:
        # The handle's own record is the newest when it keeps one: its streams
        # and waits observe the process too.
        return self._handle.last_status() or self._status

    def _record(self, status: ExecStatus) -> ExecStatus:
        self._status = status
        return status

    @property
    def state(self) -> ExecState:
        """``STARTING``, ``RUNNING`` or ``ENDED`` (it won't run again)."""
        status = self._last_status()
        # Nothing observed yet: it hasn't been seen running.
        return status.state if status is not None else ExecState.STARTING

    @property
    def returncode(self) -> int | None:
        """The last exit's code; None before the first exit, or if that exit
        was ``INTERRUPTED``. Use ``state`` or ``poll``, not this, to tell
        whether it has ended."""
        status = self._last_status()
        return status.returncode if status is not None else None

    @property
    def exit_reason(self) -> ExitReason | None:
        """How the last exit happened; None before the first exit."""
        status = self._last_status()
        return status.reason if status is not None else None

    @on_bridge
    async def refresh_async(self) -> None:
        """Awaitable form of ``refresh``."""
        self._record(await self._handle.poll())

    def refresh(self) -> None:
        """Observe ``state``, ``returncode`` and ``exit_reason`` again."""
        bridge().run(self.refresh_async())

    @on_bridge
    async def poll_async(self) -> int | None:
        """Awaitable form of ``poll``."""
        status = self._record(await self._handle.poll())
        return status.returncode if status.state is ExecState.ENDED else None

    def poll(self) -> int | None:
        """Refresh, then the exit code once ``ENDED``, else None."""
        return bridge().run(self.poll_async())

    @on_bridge
    async def wait_async(self, *, timeout_sec: float | None = None) -> int:
        """Awaitable form of ``wait``."""
        try:
            status = await asyncio.wait_for(self._handle.wait(), timeout=timeout_sec)
        except asyncio.TimeoutError:
            # Only this wait is abandoned; the process keeps running.
            raise SandboxTimeoutError(
                f"process {self._handle.exec_id} did not end within {timeout_sec} seconds"
            ) from None
        self._record(status)
        if status.returncode is None:
            # ENDED always has an exit; only an INTERRUPTED one has no code.
            raise SandboxFailedError(
                f"process {self._handle.exec_id} was interrupted (the sandbox restarted, "
                "for example) and has no exit code"
            )
        return status.returncode

    def wait(self, *, timeout_sec: float | None = None) -> int:
        """Wait until ``ENDED`` and return the exit code.

        ``timeout_sec`` limits only this wait: on expiry it raises
        ``SandboxTimeoutError`` and nothing is stopped. An exit that was
        ``INTERRUPTED`` has no code, and raises ``SandboxFailedError``;
        ``exit_reason`` then says so."""
        return bridge().run(self.wait_async(timeout_sec=timeout_sec))


class Process(_ProcessBase[T]):
    """A process started by ``Sandbox.exec`` or found by ``Sandbox.get_process``.

    It runs once: its last exit is its only exit, and ends it."""

    def __init__(self, handle: ExecHandle, *, text: bool) -> None:
        super().__init__(handle, text=text)
        self.stdin: StreamWriter[T] = StreamWriter(handle, text=text)

    @property
    def id(self) -> str:
        """The exec ID, not a PID: ``Sandbox.get_process`` finds the process
        by it."""
        return self._handle.exec_id

    @on_bridge
    async def terminate_async(self, *, grace_period_sec: float | None = None) -> None:
        """Awaitable form of ``terminate``."""
        self._record(await self._handle.terminate(grace_period_sec))

    def terminate(self, *, grace_period_sec: float | None = None) -> None:
        """SIGTERM to the process group, then SIGKILL once ``grace_period_sec``
        has passed: exec's ``grace_period_sec`` unless given here. To end the
        process after a time, use ``exec(timeout_sec=...)``."""
        bridge().run(self.terminate_async(grace_period_sec=grace_period_sec))

    @on_bridge
    async def resize_async(self, rows: int, cols: int) -> None:
        """Awaitable form of ``resize``."""
        await self._handle.resize(rows, cols)

    def resize(self, rows: int, cols: int) -> None:
        """Change a PTY process's terminal size; it gets SIGWINCH. A process
        without a PTY raises ``io.UnsupportedOperation``."""
        bridge().run(self.resize_async(rows, cols))

    @on_bridge
    async def cleanup_async(self) -> None:
        """Awaitable form of ``cleanup``."""
        await self._handle.cleanup()

    def cleanup(self) -> None:
        """Wait for the process to end, then remove the output the sandbox
        kept for it. Its exit code and state stay readable on this object.
        Needed for one started with ``exec(retain=True)``, whose output is
        otherwise kept; any other's is removed once it has been read (see
        ``exec``'s ``retain`` for when).

        What else goes depends on when the sandbox was created. One created
        with SDK 1.0 or later keeps the process's record, so
        ``Sandbox.get_process`` still finds it, with no output, for 7 days
        after it ended. On one from before SDK 1.0, the record goes too, and
        ``get_process`` raises ``NotFoundError``.

        A PTY process raises ``io.UnsupportedOperation``: its output isn't
        kept, so there's nothing to remove.
        """
        bridge().run(self.cleanup_async())


class ImageCommand(_ProcessBase[T]):
    """The image's command (ENTRYPOINT + CMD, as overridden at create), from
    ``Sandbox.get_command``. Read-only: it has no stdin and no PTY, and can't
    be terminated, resized or cleaned up.

    Under ``RestartPolicy.NO`` it runs at most once and behaves like a
    ``Process``. Under ``ALWAYS`` it is ``RUNNING``, or ``STARTING`` while
    waiting to run again, and ``returncode`` and ``exit_reason`` describe the
    last exit. It never becomes ``ENDED``, so ``wait()`` and reading a stream
    to its end don't return while the sandbox runs: use ``poll()``, and read
    with ``readline()``, ``read(n)`` or by iterating. ``TO_EXIT`` is like
    ``ALWAYS`` until a run exits on its own or fails to start, which ends
    it. Runs aren't
    told apart: ``stdout`` and ``stderr`` are one stream each across every
    run, as ``docker logs`` shows them, kept for the sandbox's life. The
    sandbox keeps the first 1 GiB of each stream and drops anything written
    after it, so a command that logs heavily stops showing new output.

    ``entrypoint``, ``cmd``, ``workdir`` and ``restart`` are what the sandbox
    runs: the image's own, with ``Sandbox.create``'s overrides applied.

    Its state is separate from the sandbox's: the sandbox stays up whatever
    the command does.
    """

    def __init__(
        self,
        handle: ExecHandle,
        *,
        text: bool,
        entrypoint: tuple[str, ...],
        cmd: tuple[str, ...],
        workdir: str,
        restart: RestartPolicy,
    ) -> None:
        super().__init__(handle, text=text)
        self._entrypoint = entrypoint
        self._cmd = cmd
        self._workdir = workdir
        self._restart = restart

    @property
    def entrypoint(self) -> tuple[str, ...]:
        """The ENTRYPOINT it runs; empty if none."""
        return self._entrypoint

    @property
    def cmd(self) -> tuple[str, ...]:
        """The CMD it runs, after ``entrypoint``; empty if none."""
        return self._cmd

    @property
    def workdir(self) -> str:
        """The absolute directory it runs in."""
        return self._workdir

    @property
    def restart(self) -> RestartPolicy:
        """Whether it runs again after it exits: ``NO``, ``ALWAYS`` or
        ``TO_EXIT``, as described above."""
        return self._restart
