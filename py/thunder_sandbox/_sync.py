"""The bridge between the SDK's blocking and asynchronous methods.

Every public method that does I/O comes in two forms, both written out:

    @on_bridge
    async def wait_until_ready_async(self, *, timeout_sec: float | None = 300) -> Sandbox:
        ...  # the implementation

    def wait_until_ready(self, *, timeout_sec: float | None = 300) -> Sandbox:
        return bridge().run(self.wait_until_ready_async(timeout_sec=timeout_sec))

Iterators come in pairs the same way: ``@on_bridge_iterator`` on the async
generator, and a blocking twin that returns ``BlockingIterator`` over it.

Both run on one event loop, the bridge's, on a thread of its own. Sessions,
SSH connections and locks belong to the loop that made them, so with one
loop owning all of them an object can be used through either form, from any
thread, in any mix.

There is one bridge per process, made by the first call that needs one
(``bridge()``). Clients never close it; it stops at interpreter exit, and a
forked child makes its own.

Coroutines that run on the bridge must not block its thread: one that does
stalls every sandbox in the process. Blocking or CPU-heavy work goes through
``asyncio.to_thread``.
"""

from __future__ import annotations

import asyncio
import atexit
import concurrent.futures
import contextlib
import functools
import os
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator
from typing import Any, Generic, ParamSpec, TypeVar

T = TypeVar("T")
P = ParamSpec("P")

# How long interpreter exit waits for the bridge's pending work to unwind.
SHUTDOWN_GRACE_SECONDS = 5.0
# How often a blocking call wakes to notice Ctrl-C while it waits.
WAIT_SLICE_SECONDS = 0.1


class BridgeClosedError(RuntimeError):
    """The bridge stopped (at interpreter exit) and can't run anything more."""


class AsyncBridge:
    """An event loop on a daemon thread, and the two ways to run on it."""

    def __init__(self) -> None:
        self._ready = threading.Event()
        self._closed = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._cleanups: list[Callable[[], Awaitable[object]]] = []
        self.pid = os.getpid()
        self._thread = threading.Thread(
            target=self._run_loop, name="thunder-sandbox-bridge", daemon=True
        )
        self._thread.start()
        self._ready.wait()

    def _run_loop(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        self._ready.set()
        try:
            loop.run_forever()
        finally:
            # Before anything is cancelled, so resources tied to this loop
            # (the shared client's HTTP session) close cleanly.
            for cleanup in self._cleanups:
                with contextlib.suppress(Exception):
                    loop.run_until_complete(cleanup())
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()

    def add_cleanup(self, cleanup: Callable[[], Awaitable[object]]) -> None:
        """Run ``cleanup()`` on this loop when the bridge stops. It must not
        go through ``on_bridge``: a stopping bridge is no longer alive, so
        that would start another one."""
        self._cleanups.append(cleanup)

    @property
    def alive(self) -> bool:
        """Whether this bridge can still run work in this process."""
        return not self._closed and self.pid == os.getpid() and self._thread.is_alive()

    def owns_current_loop(self) -> bool:
        """Whether the caller is running on this bridge's loop."""
        try:
            return asyncio.get_running_loop() is self._loop
        except RuntimeError:
            return False

    @staticmethod
    async def _await(awaitable: Awaitable[T]) -> T:
        return await awaitable

    @staticmethod
    def _discard(awaitable: Awaitable[object]) -> None:
        close = getattr(awaitable, "close", None)
        if close is not None:
            close()  # never awaited: no "coroutine was never awaited" warning

    def _submit(self, awaitable: Awaitable[T]) -> concurrent.futures.Future[T]:
        if not self.alive or self._loop is None:
            self._discard(awaitable)
            raise BridgeClosedError("the thunder-sandbox bridge has stopped")
        return asyncio.run_coroutine_threadsafe(self._await(awaitable), self._loop)

    def run(self, awaitable: Awaitable[T]) -> T:
        """Run ``awaitable`` on the bridge and block until it finishes.

        Interrupting the wait (Ctrl-C) cancels it on the bridge too. Called
        from the bridge's own thread this would deadlock, so it raises.
        """
        if threading.current_thread() is self._thread:
            self._discard(awaitable)
            raise RuntimeError(
                "a blocking thunder-sandbox method was called on the SDK's own event "
                "loop; await its _async form instead"
            )
        future = self._submit(awaitable)
        try:
            # Waiting in slices, not in one call: a pending Ctrl-C is acted
            # on only when a wait returns, and an unbounded lock wait returns
            # only when the work does (on Windows, not even to a signal).
            # The result is read only once done, so a TimeoutError the work
            # itself raised is never mistaken for one of these slices.
            while not future.done():
                concurrent.futures.wait((future,), timeout=WAIT_SLICE_SECONDS)
            return future.result()
        except BaseException:
            if not future.done():
                future.cancel()  # KeyboardInterrupt, SystemExit: stop the work too
            raise

    async def run_async(self, awaitable: Awaitable[T]) -> T:
        """Await ``awaitable`` on the bridge from any event loop.

        Already on the bridge, it is simply awaited. Cancelling the caller
        cancels the work on the bridge.
        """
        if self.owns_current_loop():
            return await awaitable
        future = self._submit(awaitable)
        try:
            return await asyncio.wrap_future(future)
        except asyncio.CancelledError:
            future.cancel()
            raise

    def close(self, timeout: float | None = SHUTDOWN_GRACE_SECONDS) -> None:
        """Cancel pending work, finish async generators and stop the loop."""
        if self._closed:
            return
        self._closed = True
        loop = self._loop
        if loop is not None and self._thread.is_alive() and self.pid == os.getpid():
            loop.call_soon_threadsafe(loop.stop)
            self._thread.join(timeout)


# ============================================================ the singleton

_lock = threading.Lock()
_instance: AsyncBridge | None = None
_hooks_installed = False


def bridge() -> AsyncBridge:
    """The process's bridge, started by the first call that needs it.

    A bridge that can't run work any more (its thread is gone, as in a
    forked child, or it was shut down) is replaced. Objects tied to the old
    one then fail on their next use.
    """
    global _instance, _hooks_installed
    instance = _instance
    if instance is not None and instance.alive:
        return instance
    with _lock:
        instance = _instance
        if instance is None or not instance.alive:
            instance = AsyncBridge()
            _instance = instance
        if not _hooks_installed:
            atexit.register(_shutdown)
            if hasattr(os, "register_at_fork"):
                os.register_at_fork(after_in_child=_forget_after_fork)
            _hooks_installed = True
        return instance


def _shutdown() -> None:
    instance = _instance
    if instance is not None and instance.pid == os.getpid():
        instance.close()


def _forget_after_fork() -> None:
    # The parent's bridge thread doesn't exist in the child, and its lock may
    # be held by a thread that doesn't either: start both afresh.
    global _instance, _lock
    _instance = None
    _lock = threading.Lock()


# ============================================================ methods


def on_bridge(method: Callable[P, Coroutine[Any, Any, T]]) -> Callable[P, Coroutine[Any, Any, T]]:
    """Make an ``_async`` method run on the bridge, whichever loop awaits it.

    Awaited from the bridge's own loop (by its blocking twin, or another
    ``_async`` method) it runs directly; from any other loop it is handed to
    the bridge. The method keeps its signature and docstring.
    """

    @functools.wraps(method)
    async def run_on_bridge(*args: P.args, **kwargs: P.kwargs) -> T:
        current = bridge()
        if current.owns_current_loop():
            return await method(*args, **kwargs)
        return await current.run_async(method(*args, **kwargs))

    return run_on_bridge


def on_bridge_iterator(
    method: Callable[P, AsyncIterator[T]],
) -> Callable[P, AsyncIterator[T]]:
    """``on_bridge`` for an async generator: every step runs on the bridge,
    whichever loop iterates it, and closing it closes the generator there."""

    @functools.wraps(method)
    def iterate_on_bridge(*args: P.args, **kwargs: P.kwargs) -> AsyncIterator[T]:
        return _bridged(method(*args, **kwargs))

    return iterate_on_bridge


async def _bridged(iterator: AsyncIterator[T]) -> AsyncIterator[T]:
    current = bridge()
    try:
        while True:
            try:
                item = await current.run_async(anext(iterator))
            except StopAsyncIteration:
                return
            yield item
    finally:
        close = getattr(iterator, "aclose", None)
        if close is not None:
            await current.run_async(close())


class BlockingIterator(Generic[T]):
    """Iterates an async iterator one step at a time on the bridge.

    Leaving the loop early, by ``break`` or by dropping the iterator, closes
    the async iterator too; ``close`` does it at once.
    """

    def __init__(self, iterator: AsyncIterator[T]) -> None:
        self._iterator = iterator
        self._done = False

    def __iter__(self) -> BlockingIterator[T]:
        return self

    def __next__(self) -> T:
        if self._done:
            raise StopIteration
        try:
            return bridge().run(anext(self._iterator))
        except StopAsyncIteration:
            self._done = True
            raise StopIteration from None

    def close(self) -> None:
        if self._done:
            return
        self._done = True
        close = getattr(self._iterator, "aclose", None)
        if close is not None:
            bridge().run(close())

    def __enter__(self) -> BlockingIterator[T]:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:  # noqa: BLE001 - finalizers must not raise
            pass


__all__ = [
    "AsyncBridge",
    "BlockingIterator",
    "BridgeClosedError",
    "bridge",
    "on_bridge",
    "on_bridge_iterator",
]
