"""Reading a process's captured output, and writing its stdin."""

from __future__ import annotations

import threading
import unittest
from collections.abc import AsyncIterator

from thunder_sandbox.process import StreamReader, StreamWriter


async def chunks(*parts: bytes) -> AsyncIterator[bytes]:
    for part in parts:
        yield part


class ReadTest(unittest.IsolatedAsyncioTestCase):
    async def test_read_takes_only_an_int(self) -> None:
        reader = StreamReader(chunks(b"hello"), text=False)
        for n in (None, True, 1.5, "3"):
            with self.subTest(n=n), self.assertRaisesRegex(TypeError, "takes an int"):
                await reader.read_async(n)  # type: ignore[arg-type]
        # Nothing was consumed by the refused reads.
        self.assertEqual(await reader.read_async(2), b"he")
        self.assertEqual(await reader.read_async(), b"llo")

    def test_the_blocking_form_refuses_the_same(self) -> None:
        reader = StreamReader(chunks(b"x"), text=True)
        with self.assertRaisesRegex(TypeError, "not NoneType"):
            reader.read(None)  # type: ignore[arg-type]
        self.assertEqual(reader.read(), "x")


class Dropping:
    """Chunks with a gap, as a stream that skipped removed output does."""

    def __init__(self) -> None:
        self.bytes_dropped = 0
        self._parts = iter([b"old", b"new"])

    def __aiter__(self) -> Dropping:
        return self

    async def __anext__(self) -> bytes:
        part = next(self._parts, None)
        if part is None:
            raise StopAsyncIteration
        if part == b"new":
            self.bytes_dropped += 1000
        return part


class DroppedTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_data_is_unchanged_and_the_gap_is_counted(self) -> None:
        reader = StreamReader(Dropping(), text=False)
        self.assertEqual(reader.bytes_dropped, 0)
        self.assertEqual(await reader.read_async(), b"oldnew")
        self.assertEqual(reader.bytes_dropped, 1000)

    async def test_a_stream_that_never_skips_reports_none(self) -> None:
        reader = StreamReader(chunks(b"x"), text=False)
        await reader.read_async()
        self.assertEqual(reader.bytes_dropped, 0)


class StdinHandle:
    """Records what reaches the process; ``failures`` sends fail first."""

    def __init__(self, failures: int = 0) -> None:
        self.accepted = b""
        self.closed = False
        self.sends = 0
        self.failures = failures
        self.arrived = threading.Event()

    async def write_stdin(self, data: bytes) -> None:
        self.sends += 1
        if self.failures:
            self.failures -= 1
            raise ConnectionError("send failed")
        assert not self.closed, "data after eof"
        self.accepted += data
        self.arrived.set()

    async def close_stdin(self) -> None:
        self.closed = True


class WriteTest(unittest.TestCase):
    def test_a_write_is_sent_without_drain(self) -> None:
        handle = StdinHandle()
        StreamWriter(handle, text=True).write("y\n")  # type: ignore[arg-type]
        self.assertTrue(handle.arrived.wait(5))
        self.assertEqual(handle.accepted, b"y\n")

    def test_writes_go_in_order_and_eof_after_them(self) -> None:
        handle = StdinHandle()
        writer: StreamWriter[bytes] = StreamWriter(handle, text=False)  # type: ignore[arg-type]
        for i in range(200):
            writer.write(b"%d," % i)
        writer.write_eof()
        writer.drain()
        self.assertEqual(handle.accepted, b"".join(b"%d," % i for i in range(200)))
        self.assertTrue(handle.closed)
        # Writes made while a send was under way went together.
        self.assertLess(handle.sends, 200)
        with self.assertRaisesRegex(ValueError, "stdin is closed"):
            writer.write(b"late")

    def test_a_failed_send_is_raised_once_then_sent_again(self) -> None:
        handle = StdinHandle(failures=1)
        writer: StreamWriter[str] = StreamWriter(handle, text=True)  # type: ignore[arg-type]
        writer.write("ab")
        with self.assertRaisesRegex(ConnectionError, "send failed"):
            writer.drain()
        writer.drain()
        self.assertEqual(handle.accepted, b"ab")


if __name__ == "__main__":
    unittest.main()
