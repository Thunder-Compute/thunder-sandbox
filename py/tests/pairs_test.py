"""Every I/O method has a blocking and an _async form, alike, on the bridge."""

from __future__ import annotations

import asyncio
import inspect
import unittest
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from unittest import mock

import thunder_sandbox as thunder
from thunder_sandbox._common.types import NetworkPolicy, Resources, SandboxInfo, SandboxStatus
from thunder_sandbox._sync import BlockingIterator
from thunder_sandbox.process import StreamReader, StreamWriter, _ProcessBase

CLASSES = (
    thunder.Client, thunder.Sandbox, thunder.Filesystem, thunder.Network,
    _ProcessBase, thunder.Process, thunder.ImageCommand, StreamReader, StreamWriter,
    thunder.Tunnel, thunder.Snapshot,
)


def public_methods(cls: type) -> dict[str, object]:
    return {
        name: member
        for name, member in vars(cls).items()
        if not name.startswith("_") and (inspect.isfunction(member) or isinstance(member, staticmethod))
    }


def function(member: object) -> object:
    return member.__func__ if isinstance(member, staticmethod) else member  # type: ignore[attr-defined]


class PairParityTest(unittest.TestCase):
    def test_every_async_method_has_an_identical_blocking_twin(self) -> None:
        for cls in CLASSES:
            methods = public_methods(cls)
            for name, member in methods.items():
                if not name.endswith("_async"):
                    continue
                twin = name.removesuffix("_async")
                with self.subTest(method=f"{cls.__name__}.{name}"):
                    self.assertIn(twin, methods, "no blocking twin")
                    self.assertIs(
                        isinstance(member, staticmethod), isinstance(methods[twin], staticmethod)
                    )
                    asynchronous = inspect.signature(function(member))  # type: ignore[arg-type]
                    blocking = inspect.signature(function(methods[twin]))  # type: ignore[arg-type]
                    self.assertEqual(
                        [(p.name, p.kind, p.default) for p in asynchronous.parameters.values()],
                        [(p.name, p.kind, p.default) for p in blocking.parameters.values()],
                    )
                    self.assertFalse(inspect.iscoroutinefunction(function(methods[twin])))

    def test_no_public_coroutine_lacks_the_async_suffix(self) -> None:
        for cls in CLASSES:
            for name, member in public_methods(cls).items():
                with self.subTest(method=f"{cls.__name__}.{name}"):
                    if inspect.iscoroutinefunction(function(member)):
                        self.assertTrue(name.endswith("_async"))

    def test_every_blocking_io_method_has_an_async_twin(self) -> None:
        # Plain methods that do no I/O, and so have no _async form.
        local = {"from_cli", "default", "write", "write_eof", "from_id"}
        for cls in CLASSES:
            methods = public_methods(cls)
            for name in methods:
                if name.endswith("_async") or name in local:
                    continue
                with self.subTest(method=f"{cls.__name__}.{name}"):
                    self.assertIn(f"{name}_async", methods)


def info() -> SandboxInfo:
    return SandboxInfo(
        id="sbx-test", name="test", status=SandboxStatus.READY,
        resources=Resources(cpu=4, memory_gib=32, storage_gib=50),
        network_policy=NetworkPolicy("open"), created_at=datetime.now(timezone.utc),
        cmd=("true",), workdir="/", restart=thunder.RestartPolicy.NO,
    )


class Reached(Exception):
    """Raised where a body reaches the API: written bodies get this far."""


# What a body may raise in these tests: NotImplementedError where it is still
# to be written, Reached where it called the API or the channel.
REACHED = (NotImplementedError, Reached)


class ReachedStream:
    """A channel stream whose every step raises Reached. Like the channels'
    own, it can be stepped again after one raises (a generator could not)."""

    def __aiter__(self) -> ReachedStream:
        return self

    async def __anext__(self) -> bytes:
        raise Reached


def reached_stream() -> AsyncIterator[bytes]:
    return ReachedStream()


def reaching_handle() -> mock.Mock:
    """An ExecHandle whose every call reaches the channel and raises Reached."""
    handle = mock.Mock(exec_id="a" * 32, stdout=reached_stream, stderr=reached_stream)
    handle.last_status.return_value = None
    for name in ("poll", "wait", "terminate", "resize", "cleanup", "write_stdin", "close_stdin"):
        setattr(handle, name, mock.AsyncMock(side_effect=Reached))
    return handle


class WiringTest(unittest.TestCase):
    """Each pair reaches the same body, on the bridge, both ways. A body still
    to be written raises NotImplementedError; a written one gets as far as the
    API, which raises Reached here. No real client is ever made."""

    def setUp(self) -> None:
        # Calls without a client use the shared one; making it reaches no API.
        patch = mock.patch.object(thunder.Client, "default", side_effect=Reached)
        patch.start()
        self.addCleanup(patch.stop)

    def calls(self) -> list[tuple[str, object, object]]:
        client = mock.Mock()
        client._request = mock.AsyncMock(side_effect=Reached)
        client.get_pricing_async = mock.AsyncMock(side_effect=Reached)
        sandbox = thunder.Sandbox(client, info())
        # Its channel reaches no sandbox. Given by _get_channel, not cached in
        # _channel: terminate drops a cached channel, and later calls run after it.
        channel = mock.Mock(
            **{
                name: mock.AsyncMock(side_effect=Reached)
                for name in ("exec", "attach", "upload", "download", "metrics")
            },
            # A transfer is checked before it starts, which reaches the channel.
            check_upload=mock.Mock(side_effect=Reached),
            check_download=mock.Mock(side_effect=Reached),
            absolute=mock.AsyncMock(side_effect=lambda path: path),
        )
        sandbox._get_channel = mock.AsyncMock(return_value=channel)  # type: ignore[method-assign]
        process: thunder.Process[str] = thunder.Process(reaching_handle(), text=True)
        command: thunder.ImageCommand[str] = thunder.ImageCommand(
            reaching_handle(), text=True, entrypoint=(), cmd=("true",), workdir="/",
            restart=thunder.RestartPolicy.NO,
        )
        # drain sends only what was written: give it something to send.
        process.stdin.write("x")
        return [
            ("Sandbox.create", lambda: thunder.Sandbox.create(), lambda: thunder.Sandbox.create_async()),
            ("Sandbox.from_id", lambda: thunder.Sandbox.from_id("sbx"), lambda: thunder.Sandbox.from_id_async("sbx")),
            ("Sandbox.from_name", lambda: thunder.Sandbox.from_name("n"), lambda: thunder.Sandbox.from_name_async("n")),
            ("Sandbox.refresh", sandbox.refresh, sandbox.refresh_async),
            ("Sandbox.wait_until_ready", sandbox.wait_until_ready, sandbox.wait_until_ready_async),
            ("Sandbox.poll", sandbox.poll, sandbox.poll_async),
            ("Sandbox.wait", sandbox.wait, sandbox.wait_async),
            ("Sandbox.terminate", sandbox.terminate, sandbox.terminate_async),
            ("Sandbox.get_price_per_second", sandbox.get_price_per_second, sandbox.get_price_per_second_async),
            ("Sandbox.get_metrics", sandbox.get_metrics, sandbox.get_metrics_async),
            ("Sandbox.exec", lambda: sandbox.exec("true"), lambda: sandbox.exec_async("true")),
            ("Sandbox.get_process", lambda: sandbox.get_process("a" * 32), lambda: sandbox.get_process_async("a" * 32)),
            ("Sandbox.get_command", sandbox.get_command, sandbox.get_command_async),
            ("Filesystem.upload", lambda: sandbox.filesystem.upload("x", "/x"), lambda: sandbox.filesystem.upload_async("x", "/x")),
            ("Filesystem.download", lambda: sandbox.filesystem.download("/x", "x"), lambda: sandbox.filesystem.download_async("/x", "x")),
            ("Filesystem.start_upload", lambda: sandbox.filesystem.start_upload("x", "/x"), lambda: sandbox.filesystem.start_upload_async("x", "/x")),
            ("Filesystem.start_download", lambda: sandbox.filesystem.start_download("/x", "x"), lambda: sandbox.filesystem.start_download_async("/x", "x")),
            ("Network.update_policy", sandbox.network.update_policy, sandbox.network.update_policy_async),
            ("Process.refresh", process.refresh, process.refresh_async),
            ("Process.poll", process.poll, process.poll_async),
            ("Process.wait", process.wait, process.wait_async),
            ("Process.terminate", process.terminate, process.terminate_async),
            ("Process.resize", lambda: process.resize(24, 80), lambda: process.resize_async(24, 80)),
            ("Process.cleanup", process.cleanup, process.cleanup_async),
            ("ImageCommand.refresh", command.refresh, command.refresh_async),
            ("ImageCommand.poll", command.poll, command.poll_async),
            ("ImageCommand.wait", command.wait, command.wait_async),
            ("StreamReader.read", process.stdout.read, process.stdout.read_async),
            ("StreamReader.readline", process.stdout.readline, process.stdout.readline_async),
            ("StreamWriter.drain", process.stdin.drain, process.stdin.drain_async),
        ]

    def test_blocking_forms(self) -> None:
        for name, blocking, _ in self.calls():
            with self.subTest(method=name), self.assertRaises(REACHED):
                blocking()  # type: ignore[operator]

    def test_async_forms_hand_off_to_the_bridge(self) -> None:
        from thunder_sandbox._sync import AsyncBridge

        submitted: list[object] = []
        original = AsyncBridge._submit

        def count(self: AsyncBridge, awaitable: object) -> object:
            submitted.append(awaitable)
            return original(self, awaitable)  # type: ignore[arg-type]

        async def run_all() -> None:
            for name, _, asynchronous in self.calls():
                before = len(submitted)
                with self.subTest(method=name):
                    with self.assertRaises(REACHED):
                        await asynchronous()  # type: ignore[operator]
                    # Awaited from this loop, each call is handed over once.
                    self.assertEqual(len(submitted) - before, 1)

        with mock.patch.object(AsyncBridge, "_submit", count):
            asyncio.run(run_all())

    def test_list_iterates_both_ways(self) -> None:
        # Without a client, listing uses the shared one: Client.default, which raises
        # Reached here.
        iterator = thunder.Sandbox.list()
        self.assertIsInstance(iterator, BlockingIterator)
        with self.assertRaises(Reached):
            next(iterator)

        async def iterate() -> None:
            async for _ in thunder.Sandbox.list_async():
                pass

        with self.assertRaises(Reached):
            asyncio.run(iterate())

    def test_streams_iterate_both_ways(self) -> None:
        process: thunder.Process[str] = thunder.Process(reaching_handle(), text=True)
        with self.assertRaises(Reached):
            next(iter(process.stdout))

        async def iterate() -> None:
            async for _ in process.stderr:
                pass

        with self.assertRaises(Reached):
            asyncio.run(iterate())

    def test_client_is_a_context_manager_both_ways(self) -> None:
        for name in ("__enter__", "__exit__", "__aenter__", "__aexit__"):
            self.assertTrue(hasattr(thunder.Client, name), name)


if __name__ == "__main__":
    unittest.main()
