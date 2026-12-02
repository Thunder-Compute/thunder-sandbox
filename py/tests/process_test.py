"""Reading a process's captured output."""

from __future__ import annotations

import unittest
from collections.abc import AsyncIterator

from thunder_sandbox.process import StreamReader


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


if __name__ == "__main__":
    unittest.main()
