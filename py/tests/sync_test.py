"""The bridge: one loop for blocking and async calls, made once per process."""

from __future__ import annotations

import _thread
import asyncio
import inspect
import os
import subprocess
import sys
import textwrap
import threading
import time
import unittest

from thunder_sandbox import _sync
from thunder_sandbox._sync import AsyncBridge, BridgeClosedError, bridge, on_bridge


def bridge_thread() -> bool:
    return threading.current_thread().name == "thunder-sandbox-bridge"


class Resource:
    """Shaped like an SDK object: a loop-bound lock, and methods in pairs."""

    def __init__(self) -> None:
        self.lock: asyncio.Lock | None = None
        self.calls = 0

    @on_bridge
    async def touch_async(self, amount: int, *, label: str = "x") -> str:
        """Count a call under a lock made on the first loop that runs it."""
        if self.lock is None:
            self.lock = asyncio.Lock()
        async with self.lock:
            await asyncio.sleep(0)
            self.calls += amount
            return f"{label}:{self.calls}:{bridge_thread()}"

    def touch(self, amount: int, *, label: str = "x") -> str:
        """Count a call under a lock made on the first loop that runs it."""
        return bridge().run(self.touch_async(amount, label=label))

    @on_bridge
    async def nested_async(self) -> str:
        return await self.touch_async(1, label="nested")


class BridgeTest(unittest.TestCase):
    def test_run_returns_and_raises(self) -> None:
        async def answer() -> int:
            return 42

        async def fail() -> None:
            raise ValueError("boom")

        self.assertEqual(bridge().run(answer()), 42)
        with self.assertRaisesRegex(ValueError, "boom"):
            bridge().run(fail())

    def test_both_forms_run_on_the_bridge_and_share_one_object(self) -> None:
        resource = Resource()
        self.assertEqual(resource.touch(1), "x:1:True")

        async def from_my_loop() -> str:
            self.assertFalse(bridge_thread())
            return await resource.touch_async(2, label="async")

        # The lock was made on the bridge's loop; another loop would fail on it.
        self.assertEqual(asyncio.run(from_my_loop()), "async:3:True")
        self.assertEqual(resource.touch(1), "x:4:True")
        self.assertEqual(bridge().run(resource.nested_async()), "nested:5:True")

    def test_many_threads_at_once(self) -> None:
        resource = Resource()
        results: list[str] = []
        threads = [
            threading.Thread(target=lambda: results.append(resource.touch(1)))
            for _ in range(16)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(resource.calls, 16)
        self.assertTrue(all(result.endswith(":True") for result in results))

    def test_a_blocking_call_inside_another_running_loop_works(self) -> None:
        resource = Resource()

        async def caller() -> str:
            return resource.touch(1)  # blocks this loop, as a blocking call does

        self.assertEqual(asyncio.run(caller()), "x:1:True")

    def test_a_blocking_call_on_the_bridge_itself_is_refused(self) -> None:
        resource = Resource()

        async def on_the_bridge() -> None:
            resource.touch(1)

        with self.assertRaisesRegex(RuntimeError, "await its _async form"):
            bridge().run(on_the_bridge())

    def test_cancelling_an_async_call_cancels_the_work(self) -> None:
        stopped = threading.Event()

        @on_bridge
        async def slow() -> None:
            try:
                await asyncio.sleep(30)
            finally:
                stopped.set()

        async def caller() -> None:
            task = asyncio.ensure_future(slow())
            await asyncio.sleep(0.1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        asyncio.run(caller())
        self.assertTrue(stopped.wait(2))

    @unittest.skipUnless(threading.current_thread() is threading.main_thread(), "needs the main thread")
    def test_ctrl_c_during_a_blocking_call_cancels_the_work(self) -> None:
        stopped = threading.Event()

        async def slow() -> None:
            try:
                await asyncio.sleep(30)
            finally:
                stopped.set()

        threading.Timer(0.2, _thread.interrupt_main).start()
        started = time.monotonic()
        with self.assertRaises(KeyboardInterrupt):
            bridge().run(slow())
        self.assertLess(time.monotonic() - started, 5)
        self.assertTrue(stopped.wait(2))

    def test_a_timeout_raised_by_the_work_is_not_a_wait_slice(self) -> None:
        async def times_out() -> None:
            await asyncio.wait_for(asyncio.sleep(10), 0.05)

        started = time.monotonic()
        # asyncio's own: before Python 3.11 it isn't the builtin TimeoutError.
        with self.assertRaises(asyncio.TimeoutError):
            bridge().run(times_out())
        self.assertLess(time.monotonic() - started, 2)

    def test_on_bridge_keeps_the_signature_and_docstring(self) -> None:
        self.assertTrue(inspect.iscoroutinefunction(Resource.touch_async))
        self.assertEqual(
            str(inspect.signature(Resource.touch_async)),
            "(self, amount: 'int', *, label: 'str' = 'x') -> 'str'",
        )
        self.assertIn("first loop", Resource.touch_async.__doc__ or "")


class SingletonTest(unittest.TestCase):
    def setUp(self) -> None:
        self._saved = _sync._instance

    def tearDown(self) -> None:
        _sync._instance = self._saved

    def test_one_bridge_made_on_first_use(self) -> None:
        _sync._instance = None

        def bridge_threads() -> int:
            return sum(t.name == "thunder-sandbox-bridge" for t in threading.enumerate())

        before = bridge_threads()
        made: list[AsyncBridge] = []
        barrier = threading.Barrier(8)

        def first_use() -> None:
            barrier.wait()
            made.append(bridge())

        threads = [threading.Thread(target=first_use) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len({id(b) for b in made}), 1)
        self.assertIs(bridge(), made[0])
        self.assertEqual(bridge_threads(), before + 1)  # eight first calls, one thread
        made[0].close()

    def test_a_stopped_bridge_is_replaced(self) -> None:
        first = bridge()
        first.close()
        self.assertFalse(first.alive)

        async def ok() -> int:
            return 1

        with self.assertRaises(BridgeClosedError):
            first.run(ok())
        second = bridge()
        self.assertIsNot(second, first)
        self.assertEqual(second.run(ok()), 1)

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_a_forked_child_gets_its_own_bridge(self) -> None:
        parent = bridge()
        read, write = os.pipe()
        pid = os.fork()
        if pid == 0:  # the child
            try:
                async def where() -> str:
                    return f"{threading.current_thread().name}:{os.getpid()}"

                child = bridge()
                result = child.run(where())
                ok = child is not parent and result.endswith(f":{os.getpid()}")
                os.write(write, b"ok" if ok else result.encode())
            except BaseException as exc:  # noqa: BLE001
                os.write(write, repr(exc).encode())
            finally:
                os._exit(0)
        os.close(write)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(os.read(read, 200), b"ok")
        os.close(read)
        self.assertEqual(status, 0)
        self.assertTrue(parent.alive)

    def test_exit_cancels_pending_work_and_stops(self) -> None:
        script = textwrap.dedent(
            """
            import asyncio
            from thunder_sandbox._sync import bridge

            async def background():
                try:
                    await asyncio.sleep(60)
                finally:
                    print("cancelled at exit", flush=True)

            async def start():
                asyncio.ensure_future(background())
                await asyncio.sleep(0)

            bridge().run(start())
            print("exiting", flush=True)
            """
        )
        started = time.monotonic()
        result = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True, timeout=30,
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.split(), ["exiting", "cancelled", "at", "exit"])
        self.assertNotIn("Task was destroyed", result.stderr)
        self.assertLess(time.monotonic() - started, 10)


if __name__ == "__main__":
    unittest.main()
