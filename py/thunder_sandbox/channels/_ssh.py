"""Shared SSH connection ownership and retry policy."""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import TypeVar

import asyncssh

from .._common.exceptions import ConnectionError


SSH_RETRY_INITIAL_SECONDS = 0.25
SSH_RETRY_MAX_SECONDS = 5.0
SSH_RETRY_JITTER_RATIO = 0.2
SSH_CONNECT_TIMEOUT_SECONDS = 15.0
# How long an operation may keep failing before it is reported. This bounds
# failures which reconnecting cannot fix, for sandboxes with no TTL to end them.
SSH_RETRY_BUDGET_SECONDS = 600.0

T = TypeVar("T")
OpenConnection = Callable[[], Awaitable[asyncssh.SSHClientConnection]]
SSHOperation = Callable[[asyncssh.SSHClientConnection], Awaitable[T]]


class RetryableSSHOperationError(OSError):
    """An ambiguous short SSH operation which is safe to reconcile and retry."""


def is_transient_ssh_error(error: BaseException) -> bool:
    """Return whether reconnecting can plausibly recover from ``error``."""

    # Retrying these either hides a trust failure or repeatedly presents a
    # credential which was already renewed and rejected.
    if isinstance(error, (asyncssh.HostKeyNotVerifiable, asyncssh.PermissionDenied)):
        return False
    return isinstance(error, (OSError, asyncssh.Error, RetryableSSHOperationError))


def _session_failure(error: BaseException) -> bool:
    """Whether ``error`` was one session's failure on a connection still fit for others."""

    return isinstance(error, (asyncssh.ChannelOpenError, RetryableSSHOperationError))


class JumpSSHClient(asyncssh.SSHClient):
    """Close the dedicated jump connection when the sandbox connection through
    it ends."""

    def __init__(self, jump: asyncssh.SSHClientConnection) -> None:
        self._jump = jump

    def connection_lost(self, exc: Exception | None) -> None:
        self._jump.close()


class SSHConnectionManager:
    """Own one reusable connection and retry explicitly idempotent operations."""

    def __init__(
        self,
        open_connection: OpenConnection,
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        jitter: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self._open_connection = open_connection
        self._sleep = sleep
        self._clock = clock
        self._jitter = jitter
        self._connection: asyncssh.SSHClientConnection | None = None
        self._connection_lock = asyncio.Lock()
        self._closed = False

    async def get(self) -> asyncssh.SSHClientConnection:
        """Return the healthy cached connection, opening at most one replacement."""

        if self._closed:
            raise ConnectionError("sandbox SSH connection manager is closed")
        connection = self._connection
        if connection is not None and not connection.is_closed():
            return connection
        async with self._connection_lock:
            if self._closed:
                raise ConnectionError("sandbox SSH connection manager is closed")
            connection = self._connection
            if connection is not None and not connection.is_closed():
                return connection
            connection = await self._open_connection()
            self._connection = connection
            return connection

    async def discard(self, connection: asyncssh.SSHClientConnection) -> None:
        """Close a failed connection without evicting a newer replacement."""

        if self._connection is connection:
            self._connection = None
        connection.close()
        with suppress(Exception):
            await connection.wait_closed()

    async def connect(
        self, *, name: str, deadline: float | None = None
    ) -> asyncssh.SSHClientConnection:
        """Connect with the manager's retry policy and return the connection."""

        async def connected(
            connection: asyncssh.SSHClientConnection,
        ) -> asyncssh.SSHClientConnection:
            return connection

        return await self.run(connected, name=name, deadline=deadline)

    async def run(
        self,
        operation: SSHOperation[T],
        *,
        name: str,
        deadline: float | None = None,
    ) -> T:
        """Run an idempotent operation, reconnecting after transport failures.

        ``deadline`` is an absolute value in this manager's monotonic clock.
        Retries also stop once attempts have been failing for
        ``SSH_RETRY_BUDGET_SECONDS``. An attempt which ran that long before it
        failed, such as a large transfer, starts a new budget.
        """

        delay = SSH_RETRY_INITIAL_SECONDS
        failing_since: float | None = None
        while True:
            connection: asyncssh.SSHClientConnection | None = None
            attempt_started = self._clock()
            try:
                connection = await self.get()
                return await operation(connection)
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                # Whatever failed on a connection that has just closed failed
                # because it closed; AsyncSSH can then raise even AssertionError
                # from a session it was still opening.
                closed = connection is not None and connection.is_closed()
                if not (closed or is_transient_ssh_error(exc)):
                    raise
                # The connection is shared, so it is replaced only when it is
                # broken: dropping it for one session's failure would fail
                # every other operation in flight on it too.
                if connection is not None and (closed or not _session_failure(exc)):
                    await self.discard(connection)
                now = self._clock()
                if (
                    failing_since is None
                    or now - attempt_started >= SSH_RETRY_BUDGET_SECONDS
                ):
                    failing_since = now
                elif now - failing_since >= SSH_RETRY_BUDGET_SECONDS:
                    raise ConnectionError(
                        f"{name} kept failing for {SSH_RETRY_BUDGET_SECONDS:.0f} "
                        f"seconds: {exc}"
                    ) from exc
                if deadline is not None:
                    remaining = deadline - self._clock()
                    if remaining <= 0:
                        raise ConnectionError(
                            f"{name} did not complete before its SSH retry deadline"
                        ) from exc
                jitter = self._jitter(0.0, delay * SSH_RETRY_JITTER_RATIO)
                pause = delay + jitter
                if deadline is not None:
                    pause = min(pause, max(0.0, deadline - self._clock()))
                await self._sleep(pause)
                delay = min(SSH_RETRY_MAX_SECONDS, delay * 2.0)

    async def close(self) -> None:
        """Close only the transport; remote detached jobs remain untouched."""

        async with self._connection_lock:
            if self._closed:
                return
            self._closed = True
            connection = self._connection
            self._connection = None
        if connection is not None:
            connection.close()
            with suppress(Exception):
                await connection.wait_closed()


__all__ = [
    "RetryableSSHOperationError",
    "SSHConnectionManager",
    "SSH_CONNECT_TIMEOUT_SECONDS",
    "SSH_RETRY_BUDGET_SECONDS",
    "SSH_RETRY_INITIAL_SECONDS",
    "SSH_RETRY_JITTER_RATIO",
    "SSH_RETRY_MAX_SECONDS",
    "is_transient_ssh_error",
]
