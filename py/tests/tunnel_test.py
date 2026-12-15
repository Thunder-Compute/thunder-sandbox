"""The gRPC tunnel against a fake sandbox whose calls break partway: every
byte arrives once and in order both ways, and a sandbox that lost the tunnel
is reported, not papered over."""

from __future__ import annotations

import asyncio
import contextlib
import unittest
from collections.abc import AsyncIterator
from typing import Any
from unittest import mock

from thunder_sandbox._common.exceptions import CapacityError, ConnectionError, UnsupportedFeatureError

try:
    import grpc

    from thunder_sandbox.channels import grpc_channel as direct
    from thunder_sandbox.channels._rpc import thunder_sandbox_pb2 as pb
except ImportError:  # grpcio and protobuf, dependencies of the package
    direct = None  # type: ignore[assignment]

needs_grpc = unittest.skipIf(direct is None, "needs grpcio and protobuf installed")


def rpc_error(code: Any, details: str) -> Exception:
    return grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), details)


def unavailable() -> Exception:
    return rpc_error(grpc.StatusCode.UNAVAILABLE, "connection reset")


def segment(**field: Any) -> Any:
    return pb.TunnelSegment(**field)


class FakeSandbox:
    """The sandbox's side of a tunnel to a port that answers with ``output``
    then closes, kept across calls. Call ``n`` breaks after sending
    ``breaks[n]`` segments, if listed."""

    def __init__(self, output: bytes, *, chunk: int = 4, breaks: dict[int, int] | None = None) -> None:
        self.output = output
        self.chunk = chunk
        self.breaks = breaks or {}
        self.received = bytearray()  # what reached the port
        self.in_eof = False
        self.out_acked = 0
        self.out_eof_acked = False
        self.calls = 0
        self.ack_floor: int | None = None  # a restart: the next first ack
        self.refuse: Exception | None = None  # what calls fail with, if set
        self.port_refused = False  # nothing listens on the port
        self.resets: list[int] = []  # the client's resets' codes
        self.current: FakeCall | None = None

    def call(self) -> FakeCall:
        self.calls += 1
        self.current = FakeCall(self, self.breaks.get(self.calls))
        return self.current

    def first_ack(self) -> Any:
        offset = len(self.received) if self.ack_floor is None else self.ack_floor
        return segment(ack=pb.TunnelAck(offset=offset, eof=self.in_eof))


class FakeCall:
    def __init__(self, sandbox: FakeSandbox, breaks_after: int | None) -> None:
        self.sandbox = sandbox
        self.breaks_after = breaks_after
        self.sent = 0
        self.broken = False
        self.replies: asyncio.Queue[Any] = asyncio.Queue()

    def fail(self) -> None:
        if not self.broken:
            self.broken = True
            self.replies.put_nowait(unavailable())

    def send(self, item: Any) -> None:
        if self.broken:
            return
        if self.breaks_after is not None and self.sent >= self.breaks_after:
            self.fail()
            return
        self.sent += 1
        self.replies.put_nowait(item)

    async def write(self, message: Any) -> None:
        if self.broken:
            raise asyncio.InvalidStateError("the call has ended")
        sandbox = self.sandbox
        if message.WhichOneof("msg") == "request":
            if sandbox.refuse is not None:
                self.broken = True
                self.replies.put_nowait(sandbox.refuse)
                return
            if sandbox.port_refused:
                self.send(segment(reset=pb.TunnelReset(code=pb.TunnelReset.PORT_REFUSED)))
                self.send(grpc.aio.EOF)
                return
            received = message.request.received
            self.send(sandbox.first_ack())
            output = sandbox.output
            for offset in range(received, len(output), sandbox.chunk):
                data = output[offset:offset + sandbox.chunk]
                self.send(segment(data=pb.TunnelData(
                    offset=offset, data=data, eof=offset + len(data) == len(output)
                )))
            return
        kind = message.segment.WhichOneof("msg")
        if kind == "data":
            data = message.segment.data
            new = data.data[len(sandbox.received) - data.offset:]
            assert data.offset <= len(sandbox.received), "a gap"
            sandbox.received += new
            sandbox.in_eof = sandbox.in_eof or data.eof
            self.send(segment(ack=pb.TunnelAck(offset=len(sandbox.received), eof=sandbox.in_eof)))
        elif kind == "ack":
            sandbox.out_acked = max(sandbox.out_acked, message.segment.ack.offset)
            sandbox.out_eof_acked = sandbox.out_eof_acked or message.segment.ack.eof
        elif kind == "reset":
            sandbox.resets.append(message.segment.reset.code)
            self.send(grpc.aio.EOF)
            return
        if sandbox.in_eof and sandbox.out_eof_acked:
            self.send(grpc.aio.EOF)

    async def read(self) -> Any:
        item = await self.replies.get()
        if isinstance(item, Exception):
            raise item
        return item

    async def done_writing(self) -> None:
        pass

    def cancel(self) -> None:
        self.broken = True


class FakeChannel:
    _sandbox_id = "sbx-1"
    early = False

    def __init__(self, sandbox: FakeSandbox) -> None:
        self._tokens = mock.AsyncMock()
        self._recover = mock.AsyncMock()
        self._sandbox = sandbox

    @contextlib.asynccontextmanager
    async def _using(self) -> AsyncIterator[tuple[Any, tuple[()]]]:
        connection = mock.Mock()
        connection.sandbox.Tunnel = lambda metadata: self._sandbox.call()
        yield connection, ()

    def _served(self) -> None:
        pass


async def read_all(tunnel: Any) -> bytes:
    received = bytearray()
    while chunk := await tunnel.read():
        received += chunk
    return bytes(received)


@needs_grpc
class TunnelTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        for name, value in (("_RETRY_INITIAL_DELAY_SEC", 0.0), ("TUNNEL_CLOSE_GRACE_SEC", 0.1)):
            patcher = mock.patch.object(direct, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    async def test_bytes_arrive_once_and_in_order_across_broken_calls(self) -> None:
        output = b"the sandbox says 0123456789"
        # The first call breaks with output in flight, before the client has
        # read any of it; the second before it delivers the rest.
        sandbox = FakeSandbox(output, breaks={1: 3, 2: 5})
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        await tunnel.open()
        await tunnel.write(b"hello ")
        await tunnel.write(b"sandbox")
        await tunnel.write_eof()
        self.assertEqual(await read_all(tunnel), output)
        await asyncio.wait_for(tunnel.wait_closed(), 5)
        self.assertEqual(bytes(sandbox.received), b"hello sandbox")
        self.assertGreaterEqual(sandbox.calls, 3)
        self.assertTrue(tunnel.closed)

    async def test_a_sandbox_that_lost_the_tunnel_fails_it(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        await tunnel.open()
        await tunnel.write(b"acknowledged")
        while sandbox.received != b"acknowledged":
            await asyncio.sleep(0)
        # The sandbox restarted: a new tunnel under the old ID knows nothing.
        sandbox.ack_floor = 0
        assert sandbox.current is not None
        sandbox.current.fail()
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(tunnel.wait_closed(), 5)
        with self.assertRaises(ConnectionError):
            await tunnel.write(b"more")

    async def test_a_sandbox_from_before_tunnels_cannot_open_one(self) -> None:
        sandbox = FakeSandbox(b"")
        calls: list[FakeCall] = []
        sandbox.call = lambda: calls.append(OldSandboxCall(sandbox)) or calls[-1]  # type: ignore[method-assign]
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        with self.assertRaises(UnsupportedFeatureError):
            await asyncio.wait_for(tunnel.open(), 5)
        # Refused at once, not retried.
        self.assertEqual(len(calls), 1)

    async def test_writes_wait_at_the_window(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        with mock.patch.object(direct, "TUNNEL_WINDOW_BYTES", 8):
            # Nothing is acknowledged while the sandbox holds its acks back.
            sandbox.call = lambda: StalledCall(sandbox)  # type: ignore[method-assign]
            await tunnel.open()
            await tunnel.write(b"12345678")
            blocked = asyncio.ensure_future(tunnel.write(b"9"))
            await asyncio.sleep(0.05)
            self.assertFalse(blocked.done())
            await tunnel.close()
            with self.assertRaises(ValueError):
                await blocked


    # ------------------------------------------------------------ opening

    async def test_a_refused_port_fails_at_once(self) -> None:
        sandbox = FakeSandbox(b"")
        sandbox.port_refused = True
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 8080)  # type: ignore[arg-type]
        with self.assertRaises(ConnectionError) as caught:
            await asyncio.wait_for(tunnel.open(), 5)
        self.assertEqual(caught.exception.code, "PORT_REFUSED")
        self.assertEqual(sandbox.calls, 1)
        self.assertTrue(tunnel.closed)

    async def test_a_sandbox_with_too_many_tunnels_fails_at_once(self) -> None:
        sandbox = FakeSandbox(b"")
        sandbox.refuse = rpc_error(grpc.StatusCode.RESOURCE_EXHAUSTED, "256 tunnels are open")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        with self.assertRaises(CapacityError):
            await asyncio.wait_for(tunnel.open(), 5)
        self.assertEqual(sandbox.calls, 1)

    # ------------------------------------------------------------ closing

    async def test_close_resets_the_attached_call(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        await tunnel.open()
        await asyncio.wait_for(tunnel.close(), 5)
        self.assertEqual(sandbox.resets, [pb.TunnelReset.CLOSED])
        self.assertEqual(sandbox.calls, 1)
        self.assertTrue(tunnel.closed)
        await tunnel.wait_closed()  # closed here: no error
        with self.assertRaises(ValueError):
            await tunnel.read()
        with self.assertRaises(ValueError):
            await tunnel.write(b"more")

    async def test_close_between_calls_attaches_to_send_the_reset(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        # Long enough that close() comes while the tunnel waits to reattach.
        with mock.patch.object(direct, "_RETRY_INITIAL_DELAY_SEC", 60.0):
            await tunnel.open()
            assert sandbox.current is not None
            sandbox.current.fail()
            while tunnel._attached:
                await asyncio.sleep(0)
            await asyncio.wait_for(tunnel.close(), 5)
        self.assertEqual(sandbox.resets, [pb.TunnelReset.CLOSED])
        self.assertEqual(sandbox.calls, 2)  # the broken one, then one for the reset
        self.assertTrue(tunnel.closed)
        await tunnel.wait_closed()

    # ------------------------------------------------------------ ending

    async def test_a_reset_from_the_sandbox_fails_the_tunnel(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        await tunnel.open()
        assert sandbox.current is not None
        sandbox.current.send(segment(reset=pb.TunnelReset(code=pb.TunnelReset.CONNECTION_FAILED)))
        sandbox.current.send(grpc.aio.EOF)
        with self.assertRaisesRegex(ConnectionError, "connection to the port failed") as caught:
            await asyncio.wait_for(tunnel.wait_closed(), 5)
        self.assertEqual(caught.exception.code, "CONNECTION_FAILED")
        with self.assertRaises(ConnectionError):
            await tunnel.write(b"more")

    async def test_a_reset_whose_call_broke_reports_its_code(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        await tunnel.open()
        assert sandbox.current is not None
        sandbox.current.send(segment(reset=pb.TunnelReset(code=pb.TunnelReset.CONNECTION_FAILED)))
        # The call breaks before it ends OK, and the tunnel is gone after.
        sandbox.refuse = rpc_error(grpc.StatusCode.NOT_FOUND, "no such tunnel")
        sandbox.current.fail()
        with self.assertRaises(ConnectionError) as caught:
            await asyncio.wait_for(tunnel.wait_closed(), 5)
        self.assertEqual(caught.exception.code, "CONNECTION_FAILED")

    async def test_a_tunnel_the_sandbox_no_longer_has_is_lost(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        await tunnel.open()
        sandbox.refuse = rpc_error(grpc.StatusCode.NOT_FOUND, "no such tunnel")
        assert sandbox.current is not None
        sandbox.current.fail()
        with self.assertRaisesRegex(ConnectionError, "no longer has the tunnel"):
            await asyncio.wait_for(tunnel.wait_closed(), 5)

    async def test_a_tunnel_taken_over_elsewhere_is_lost(self) -> None:
        sandbox = FakeSandbox(b"")
        tunnel = direct._GRPCTunnel(FakeChannel(sandbox), 22)  # type: ignore[arg-type]
        await tunnel.open()
        sandbox.refuse = rpc_error(grpc.StatusCode.ABORTED, "a newer call took the tunnel")
        assert sandbox.current is not None
        sandbox.current.fail()
        with self.assertRaisesRegex(ConnectionError, "took the tunnel over"):
            await asyncio.wait_for(tunnel.wait_closed(), 5)


class OldSandboxCall(FakeCall):
    """A sandbox from before tunnels, which reads the request without a port."""

    def __init__(self, sandbox: FakeSandbox) -> None:
        super().__init__(sandbox, None)

    async def write(self, message: Any) -> None:
        self.replies.put_nowait(rpc_error(grpc.StatusCode.INVALID_ARGUMENT, "port must be 1 to 65535, got 0"))


class StalledCall(FakeCall):
    """Attaches, then takes data without acknowledging it."""

    def __init__(self, sandbox: FakeSandbox) -> None:
        super().__init__(sandbox, None)

    async def write(self, message: Any) -> None:
        if message.WhichOneof("msg") == "request":
            self.send(self.sandbox.first_ack())


if __name__ == "__main__":
    unittest.main()
