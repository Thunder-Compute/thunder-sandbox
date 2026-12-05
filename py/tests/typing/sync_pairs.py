"""Type-checked by pyright and mypy (not run): the method pairs keep their types."""

from __future__ import annotations

from typing import Literal, overload

from typing_extensions import assert_type

from thunder_sandbox._sync import bridge, on_bridge


class Process:
    pass


class Thing:
    @on_bridge
    async def wait_async(self, *, timeout_sec: float | None = None) -> int:
        return 0

    def wait(self, *, timeout_sec: float | None = None) -> int:
        return bridge().run(self.wait_async(timeout_sec=timeout_sec))

    @overload
    async def exec_async(self, *args: str, text: Literal[True] = True) -> str: ...
    @overload
    async def exec_async(self, *args: str, text: Literal[False]) -> bytes: ...
    @overload
    async def exec_async(self, *args: str, text: bool) -> str | bytes: ...
    @on_bridge
    async def exec_async(self, *args: str, text: bool = True) -> str | bytes:
        return "" if text else b""

    @overload
    def exec(self, *args: str, text: Literal[True] = True) -> str: ...
    @overload
    def exec(self, *args: str, text: Literal[False]) -> bytes: ...
    @overload
    def exec(self, *args: str, text: bool) -> str | bytes: ...
    def exec(self, *args: str, text: bool = True) -> str | bytes:
        return bridge().run(self.exec_async(*args, text=text))


async def use_async(thing: Thing) -> None:
    assert_type(await thing.wait_async(timeout_sec=1.0), int)
    assert_type(await thing.exec_async("ls"), str)
    assert_type(await thing.exec_async("ls", text=False), bytes)
    await thing.wait_async(timout_sec=1)  # type: ignore[call-arg]


def use_sync(thing: Thing) -> None:
    assert_type(thing.wait(timeout_sec=1.0), int)
    assert_type(thing.exec("ls"), str)
    assert_type(thing.exec("ls", text=False), bytes)
    flag: bool = bool(len("x"))
    assert_type(thing.exec("ls", text=flag), str | bytes)
    thing.wait(timeout_sec="soon")  # type: ignore[arg-type]
