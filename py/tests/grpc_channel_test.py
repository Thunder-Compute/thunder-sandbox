"""The gRPC channel against a fake sandbox: stdin, refusals, statuses, the
token's lifetime and the gateway connection's."""

from __future__ import annotations

import asyncio
import io
import unittest
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest import mock

from thunder_sandbox._common.exceptions import SandboxFailedError
from thunder_sandbox.channels.spec import ExecState, ExecStatus, ExitReason

try:
    import grpc

    from thunder_sandbox.channels import grpc_channel as direct
    from thunder_sandbox.channels._rpc import thunder_sandbox_pb2 as pb
except ImportError:  # grpcio and protobuf, dependencies of the package
    direct = None  # type: ignore[assignment]

EXEC_ID = "e" * 32
needs_grpc = unittest.skipIf(direct is None, "needs grpcio and protobuf installed")


def refused(message: str = "refused") -> SandboxFailedError:
    """What ``_unary`` raises for a FAILED_PRECONDITION."""
    return SandboxFailedError(message, code="FAILED_PRECONDITION")


class FakeSandbox:
    """The sandbox's side of Input and Status, through ``_unary``."""

    def __init__(self, *, accepted: int = 0, state: int = 0) -> None:
        self.accepted = accepted
        self.closed = False
        self.inputs: list[list[Any]] = []
        self.state = state or pb.ExecStatus.STATE_RUNNING
        self.refuse_input = False

    async def unary(self, what: str, call: Any) -> Any:
        connection = mock.Mock()
        connection.sandbox.Input = self.input
        connection.sandbox.Status = self.status
        connection.sandbox.Resize = self.resize
        return await call(connection, ())

    async def input(self, messages: Any, *, metadata: Any) -> Any:
        chunks = [chunk async for chunk in messages]
        self.inputs.append(chunks)
        if self.refuse_input:
            raise refused()
        for chunk in chunks:
            if chunk.offset <= self.accepted < chunk.offset + len(chunk.data):
                self.accepted = chunk.offset + len(chunk.data)
            self.closed = self.closed or chunk.eof
        return pb.InputResponse(offset=self.accepted, closed=self.closed)

    async def status(self, request: Any, *, metadata: Any) -> Any:
        return pb.ExecStatus(state=self.state)

    async def resize(self, request: Any, *, metadata: Any) -> Any:
        raise refused()


def handle(sandbox: FakeSandbox, **fields: Any) -> Any:
    assert direct is not None
    channel = mock.Mock(_sandbox_id="sbx-1", _unary=sandbox.unary)

    async def status(exec_id: str) -> ExecStatus:
        return direct._status_from_pb(exec_id, await sandbox.status(None, metadata=()))

    channel._status = status
    return direct._DirectHandle(channel, EXEC_ID, ExecStatus(EXEC_ID, ExecState.RUNNING), **fields)


@needs_grpc
class StdinTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_handle_from_exec_asks_where_stdin_is_before_writing(self) -> None:
        # An exec_id sent again finds the process an earlier handle wrote 5
        # bytes to: from 0, this handle's first 5 would read as ones it has.
        sandbox = FakeSandbox(accepted=5)
        process = handle(sandbox, stdin=True)
        await process.write_stdin(b"hello")
        self.assertEqual(sandbox.accepted, 10)
        query, write = sandbox.inputs
        self.assertEqual([(c.offset, c.data) for c in query], [(0, b"")])
        self.assertEqual([(c.offset, c.data) for c in write], [(5, b"hello")])

    async def test_an_attached_handle_learns_it_has_stdin(self) -> None:
        sandbox = FakeSandbox()
        process = handle(sandbox)
        await process.write_stdin(b"x")
        self.assertIs(process._stdin, True)
        await process.close_stdin()
        self.assertTrue(sandbox.closed)


@needs_grpc
class RefusalTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_running_attached_process_refused_stdin_has_none(self) -> None:
        sandbox = FakeSandbox()
        sandbox.refuse_input = True
        with self.assertRaises(io.UnsupportedOperation):
            await handle(sandbox).write_stdin(b"x")

    async def test_an_ended_attached_process_refused_stdin_is_ended(self) -> None:
        # Refused because it ended, not for want of stdin: raised as it came.
        sandbox = FakeSandbox(state=pb.ExecStatus.STATE_ENDED)
        sandbox.refuse_input = True
        with self.assertRaises(SandboxFailedError) as caught:
            await handle(sandbox).write_stdin(b"x")
        self.assertNotIsInstance(caught.exception, io.UnsupportedOperation)

    async def test_a_process_known_to_have_stdin_raises_the_refusal_as_it_came(self) -> None:
        sandbox = FakeSandbox()
        sandbox.refuse_input = True
        with self.assertRaises(SandboxFailedError):
            await handle(sandbox, stdin=True).write_stdin(b"x")

    async def test_a_running_attached_process_refused_resize_has_no_terminal(self) -> None:
        with self.assertRaises(io.UnsupportedOperation):
            await handle(FakeSandbox()).resize(24, 80)
        with self.assertRaises(SandboxFailedError):
            await handle(FakeSandbox(), pty=True).resize(24, 80)

    def test_errors_carry_the_status_name(self) -> None:
        assert direct is not None
        exc = mock.Mock(spec=grpc.aio.AioRpcError)
        exc.code.return_value = grpc.StatusCode.FAILED_PRECONDITION
        exc.details.return_value = "process has ended"
        error = direct._error(exc, "stdin")
        self.assertIsInstance(error, SandboxFailedError)
        self.assertEqual(error.code, "FAILED_PRECONDITION")
        exc.code.return_value = grpc.StatusCode.NOT_FOUND
        self.assertEqual(direct._error(exc, "status").code, "NOT_FOUND")


@needs_grpc
class StatusTest(unittest.TestCase):
    def test_ended_with_no_reason_is_interrupted(self) -> None:
        assert direct is not None
        status = direct._status_from_pb(EXEC_ID, pb.ExecStatus(state=pb.ExecStatus.STATE_ENDED))
        self.assertEqual((status.reason, status.returncode), (ExitReason.INTERRUPTED, None))


@needs_grpc
class TokenTest(unittest.IsolatedAsyncioTestCase):
    async def lifetime(self, expires_in: timedelta) -> float:
        """How long, by the local monotonic clock, a token is kept."""
        assert direct is not None
        client = mock.Mock()
        client._request = mock.AsyncMock(return_value={
            "token": "t", "expiresAt": (datetime.now(timezone.utc) + expires_in).isoformat(),
        })
        tokens = direct._TokenSource(client, lambda: mock.Mock(id="sbx-1", workspace_id="w"))
        with mock.patch.object(direct.time, "monotonic", return_value=1000.0):
            await tokens.get()
        return tokens._renew_at - 1000.0

    async def test_a_token_is_renewed_a_margin_before_it_expires(self) -> None:
        assert direct is not None
        kept = await self.lifetime(timedelta(minutes=15))
        self.assertAlmostEqual(kept, 900 - direct.TOKEN_REFRESH_MARGIN_SEC, delta=2)

    async def test_a_token_already_expired_by_the_local_clock_is_still_kept(self) -> None:
        # A local clock ahead of Thunder's: otherwise every call fetches one.
        assert direct is not None
        for expires_in in (timedelta(minutes=-30), timedelta(seconds=30)):
            with self.subTest(expires_in=expires_in):
                kept = await self.lifetime(expires_in)
                self.assertEqual(kept, direct._SKEWED_TOKEN_LIFETIME_SEC - direct.TOKEN_REFRESH_MARGIN_SEC)

    async def test_fetching_a_token_checks_the_ssh_certificate(self) -> None:
        # ssh_command's certificate stays valid while the sandbox is in use.
        assert direct is not None
        client = mock.Mock()
        client._request = mock.AsyncMock(return_value={
            "token": "t", "expiresAt": (datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat(),
        })
        store = client._credentials_for.return_value
        store.ensure = mock.AsyncMock()
        channel = direct.GRPCChannel(client, lambda: mock.Mock(id="sbx-1", workspace_id="w"))
        await channel._tokens.get()
        assert channel._ssh_renewal is not None
        await channel._ssh_renewal
        client._credentials_for.assert_called_once_with("w")
        store.ensure.assert_awaited_once_with(client)


def rpc_error(code: Any) -> Any:
    assert direct is not None
    return grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), details="no")


@needs_grpc
class SelectTest(unittest.IsolatedAsyncioTestCase):
    """Which answer ``_select`` gives when gateways refuse."""

    async def select(self, *answers: Any) -> Any:
        assert direct is not None
        client = mock.Mock()
        client._request = mock.AsyncMock(return_value={
            "gateways": [{"address": f"g{i}:443"} for i in range(len(answers))],
        })
        channel = direct.GRPCChannel(client, lambda: mock.Mock(id="sbx-1"))
        channel._metadata = mock.AsyncMock(return_value=())  # type: ignore[method-assign]
        channel._watch = mock.Mock()  # type: ignore[method-assign]
        connections = {}

        def open_(address: str, gateways: Any) -> Any:
            connection = mock.Mock(address=address)
            connection.channel.close = mock.AsyncMock()
            connections[address] = connection
            return connection

        async def probe(connection: Any, metadata: Any) -> Any:
            answer = answers[int(connection.address[1])]
            if isinstance(answer, BaseException):
                raise answer
            return None if answer is None else direct._Probe(connection, 0.01, 0, answer)

        channel._probe = probe  # type: ignore[method-assign]
        with mock.patch.object(direct, "_open", open_):
            return await channel._select()

    async def test_a_refusal_is_ignored_when_another_gateway_serves(self) -> None:
        chosen = await self.select(rpc_error(grpc.StatusCode.UNAUTHENTICATED), True)
        self.assertEqual(chosen.address, "g1:443")

    async def test_a_refusal_is_the_answer_when_no_gateway_serves(self) -> None:
        with self.assertRaises(grpc.aio.AioRpcError) as caught:
            await self.select(None, rpc_error(grpc.StatusCode.NOT_FOUND), False)
        self.assertIs(caught.exception.code(), grpc.StatusCode.NOT_FOUND)

    async def test_no_gateway_serving_and_none_refusing_is_retried(self) -> None:
        assert direct is not None
        with self.assertRaisesRegex(direct._GatewayUnavailable, "may still be starting"):
            await self.select(None, False)


@needs_grpc
class ProbeRefusalTest(unittest.IsolatedAsyncioTestCase):
    async def probe(self, code: Any) -> Any:
        assert direct is not None
        connection = mock.Mock()
        connection.channel.channel_ready = mock.AsyncMock()
        connection.gateway.Probe = mock.AsyncMock(side_effect=rpc_error(code))
        channel = object.__new__(direct.GRPCChannel)
        channel._info = lambda: mock.Mock(id="sbx-1")  # type: ignore[attr-defined]
        return await channel._probe(connection, ())

    async def test_refusals_every_gateway_would_give_are_raised(self) -> None:
        assert direct is not None
        for code in direct._PROBE_REFUSALS:
            with self.subTest(code=code), self.assertRaises(grpc.aio.AioRpcError):
                await self.probe(code)

    async def test_a_gateway_failing_otherwise_is_unreachable(self) -> None:
        for code in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED,
                     grpc.StatusCode.INTERNAL):
            with self.subTest(code=code):
                self.assertIsNone(await self.probe(code))


@needs_grpc
class WatchTest(unittest.IsolatedAsyncioTestCase):
    """A gateway's GOAWAY leaves the channel idle; the next call chooses again."""

    async def watched(self, *states: Any) -> tuple[Any, Any]:
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        connection = mock.Mock(dropped=False, users=0)
        connection.channel.get_state = mock.Mock(side_effect=list(states))
        connection.channel.wait_for_state_change = mock.AsyncMock()
        connection.channel.close = mock.AsyncMock()
        channel._connection = connection
        channel._watch(connection)
        await asyncio.wait_for(connection.watcher, 5)
        return channel, connection

    async def test_an_idle_channel_is_dropped(self) -> None:
        C = grpc.ChannelConnectivity
        channel, connection = await self.watched(C.READY, C.READY, C.IDLE)
        self.assertIsNone(channel._connection)
        self.assertTrue(connection.dropped)
        connection.channel.close.assert_awaited()

    async def test_a_closed_channel_is_left_alone(self) -> None:
        C = grpc.ChannelConnectivity
        channel, connection = await self.watched(C.READY, C.SHUTDOWN)
        self.assertIs(channel._connection, connection)
        self.assertFalse(connection.dropped)


if __name__ == "__main__":
    unittest.main()
