"""The gRPC channel against a fake sandbox: stdin, refusals, statuses, the
token's lifetime and the gateway connection's."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import io
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest import mock

from thunder_sandbox._common.exceptions import (
    AuthenticationError,
    ConflictError,
    ConnectionError,
    InvalidRequestError,
    NotFoundError,
    RateLimitError,
    SandboxFailedError,
    ServiceUnavailableError,
)
from thunder_sandbox._common.types import SandboxStatus, TransferPhase, TransferProgress
from thunder_sandbox.channels.spec import (
    ExecRequest,
    ExecState,
    ExecStatus,
    ExitReason,
    TransferMeter,
    UploadRequest,
)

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
class ExecSizeTest(unittest.IsolatedAsyncioTestCase):
    """An exec too large for one message is refused before it is sent: the
    sandbox's refusal reads like a busy gateway, which would be retried."""

    def channel(self) -> Any:
        sent: list[Any] = []

        async def unary(what: str, call: Any) -> Any:
            connection = mock.Mock()

            async def exec_(message: Any, *, metadata: Any) -> Any:
                sent.append(message)
                return pb.ExecStatus(state=pb.ExecStatus.STATE_RUNNING)

            connection.sandbox.Exec = exec_
            return await call(connection, ())

        channel = mock.Mock(_sandbox_id="sbx-1", _unary=unary)
        channel.sent = sent
        return channel

    async def test_an_oversized_command_is_refused_without_a_call(self) -> None:
        assert direct is not None
        channel = self.channel()
        request = ExecRequest(
            exec_id=EXEC_ID, args=("true",), env={"BIG": "x" * direct.MAX_REQUEST_BYTES}
        )
        with self.assertRaises(InvalidRequestError) as caught:
            await direct.GRPCChannel._exec(channel, request)
        self.assertIn("stdin or a file", str(caught.exception))
        self.assertEqual(channel.sent, [])

    async def test_a_command_under_the_limit_is_sent(self) -> None:
        assert direct is not None
        channel = self.channel()
        request = ExecRequest(exec_id=EXEC_ID, args=("echo", "x" * (3 << 20)))
        await direct.GRPCChannel._exec(channel, request)
        self.assertEqual(len(channel.sent), 1)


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


    def source(self, *answers: Any) -> Any:
        assert direct is not None
        client = mock.Mock()
        client._request = mock.AsyncMock(side_effect=list(answers))
        return direct._TokenSource(client, lambda: mock.Mock(id="sbx-1", workspace_id="w"))

    def issued(self, minutes: int = 15) -> dict[str, str]:
        expires = datetime.now(timezone.utc) + timedelta(minutes=minutes)
        return {"token": f"t{minutes}", "expiresAt": expires.isoformat()}

    async def test_a_renewal_that_cant_be_made_keeps_a_valid_token(self) -> None:
        assert direct is not None
        tokens = self.source(self.issued(), ConnectionError("down"), self.issued(14))
        with mock.patch.object(direct.time, "monotonic", return_value=1000.0):
            self.assertEqual(await tokens.get(), "t15")
        due = tokens._renew_at + 1
        with mock.patch.object(direct.time, "monotonic", return_value=due):
            self.assertEqual(await tokens.get(), "t15")
            # The next call tries again.
            self.assertEqual(await tokens.get(), "t14")

    async def test_an_expired_token_is_not_kept(self) -> None:
        assert direct is not None
        tokens = self.source(self.issued(), ConnectionError("down"))
        with mock.patch.object(direct.time, "monotonic", return_value=1000.0):
            await tokens.get()
        with mock.patch.object(direct.time, "monotonic", return_value=tokens._expires_at):
            with self.assertRaises(direct._GatewayUnavailable):
                await tokens.get()

    async def test_a_renewal_asked_for_is_not_skipped(self) -> None:
        # After a refusal the cached token is no good.
        assert direct is not None
        tokens = self.source(self.issued(), ConnectionError("down"))
        await tokens.get()
        with self.assertRaises(direct._GatewayUnavailable):
            await tokens.get(renew=True)

    async def test_a_token_fetched_ahead_is_used(self) -> None:
        tokens = self.source(self.issued())
        await tokens.prefetch()
        self.assertEqual(await tokens.get(), "t15")
        self.assertEqual(tokens._client._request.await_count, 1)

    async def test_a_token_refused_ahead_is_fetched_again_once_ready(self) -> None:
        # An API that issues tokens only for a ready sandbox: the refusal
        # asks nothing more of the API, and the first call fetches it.
        not_ready = ConflictError("not ready", code="sandbox_not_ready", status=409)
        tokens = self.source(not_ready, self.issued())
        await tokens.prefetch()
        self.assertEqual(await tokens.get(), "t15")
        paths = [call.args[1] for call in tokens._client._request.await_args_list]
        self.assertEqual(paths, ["/sandbox-gateway/token", "/sandbox-gateway/token"])


    async def test_a_token_refused_for_an_early_call_leaves_the_why_to_its_wait(self) -> None:
        # Not asked whether the sandbox stopped: the call waits for it to
        # start instead, which says why it didn't.
        assert direct is not None
        not_ready = ConflictError("not ready", code="sandbox_not_ready", status=409)
        tokens = self.source(not_ready)
        with self.assertRaises(direct._GatewayUnavailable):
            await tokens.get(early=True)
        self.assertEqual(tokens._client._request.await_count, 1)

    async def test_any_refusal_of_an_early_call_waits_for_the_start(self) -> None:
        # An API without the gateway's endpoints, or another refusal: the
        # call meets it again once the sandbox has started, if it remains.
        assert direct is not None
        for error in (
            NotFoundError("no such endpoint", status=404),
            AuthenticationError("bad token", status=401),
        ):
            with self.subTest(error=type(error).__name__):
                with self.assertRaises(direct._GatewayUnavailable):
                    await self.source(error).get(early=True)


@needs_grpc
class ApiRequestTest(unittest.IsolatedAsyncioTestCase):
    """How a call's requests to the API (token, gateways) fail."""

    async def request(self, *answers: Any) -> Any:
        assert direct is not None
        client = mock.Mock()
        client._request = mock.AsyncMock(side_effect=list(answers))
        return await direct._api_request(client, lambda: mock.Mock(id="sbx-1"), "POST", "/x")

    async def test_what_may_pass_is_retried(self) -> None:
        assert direct is not None
        for error in (
            ConnectionError("reset"),
            ServiceUnavailableError("busy", code="service_unavailable", status=503),
            RateLimitError("slow down", status=429),
        ):
            with self.subTest(error=type(error).__name__):
                with self.assertRaises(direct._GatewayUnavailable) as caught:
                    await self.request(error)
                self.assertIs(caught.exception.__cause__, error)

    async def test_a_sandbox_not_ready_is_retried_while_it_runs(self) -> None:
        assert direct is not None
        not_ready = ConflictError("not ready", code="sandbox_not_ready", status=409)
        for status in ({"status": "ready"}, {"status": "created"}, ConnectionError("down")):
            with self.subTest(status=status):
                with self.assertRaises(direct._GatewayUnavailable):
                    await self.request(not_ready, status)

    async def test_a_stopped_sandbox_fails_at_once(self) -> None:
        not_ready = ConflictError("stopped", code="sandbox_not_ready", status=409)
        for status in ("finished", "failed"):
            with self.subTest(status=status):
                with self.assertRaisesRegex(SandboxFailedError, "no longer running"):
                    await self.request(not_ready, {"status": status})

    async def test_other_refusals_are_raised_as_they_came(self) -> None:
        for error in (
            ConflictError("other", code="something_else", status=409),
            AuthenticationError("bad token", status=401),
        ):
            with self.subTest(error=type(error).__name__):
                with self.assertRaises(type(error)) as caught:
                    await self.request(error)
                self.assertIs(caught.exception, error)


@needs_grpc
class RetryTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_call_waits_out_an_api_outage(self) -> None:
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        connection = mock.Mock(users=0, dropped=False)
        channel._select = mock.AsyncMock(  # type: ignore[method-assign]
            side_effect=[direct._GatewayUnavailable("down"), direct._GatewayUnavailable("down"), connection]
        )
        channel._metadata = mock.AsyncMock(return_value=())  # type: ignore[method-assign]
        with mock.patch.object(direct.asyncio, "sleep", mock.AsyncMock()):
            answer = await channel._unary("a call", mock.AsyncMock(return_value="done"))
        self.assertEqual(answer, "done")
        self.assertEqual(channel._select.await_count, 3)

    async def test_a_token_that_cant_be_renewed_yet_is_retried(self) -> None:
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        channel._tokens.get = mock.AsyncMock(  # type: ignore[method-assign]
            side_effect=direct._GatewayUnavailable("down")
        )
        channel._recover = mock.AsyncMock()  # type: ignore[method-assign]
        retry = direct._Retry(channel, "a call")
        with mock.patch.object(direct.asyncio, "sleep", mock.AsyncMock()):
            await retry.failed(rpc_error(grpc.StatusCode.UNAUTHENTICATED))
        channel._recover.assert_awaited_once()

    async def test_a_refusal_after_a_failed_renewal_renews_again(self) -> None:
        # The renewal that failed doesn't count: the next refusal renews,
        # and the call carries on once a token is had.
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        channel._tokens.get = mock.AsyncMock(  # type: ignore[method-assign]
            side_effect=[direct._GatewayUnavailable("down"), "t2"]
        )
        channel._recover = mock.AsyncMock()  # type: ignore[method-assign]
        retry = direct._Retry(channel, "a call")
        refused = rpc_error(grpc.StatusCode.UNAUTHENTICATED)
        with mock.patch.object(direct.asyncio, "sleep", mock.AsyncMock()):
            await retry.failed(refused)  # renewal fails: retried as an outage
            await retry.failed(refused)  # renews again, and succeeds
        self.assertEqual(channel._tokens.get.await_count, 2)
        # Renewed once since the last progress: a refusal of the new token is raised.
        with self.assertRaises(AuthenticationError):
            await retry.failed(refused)


    async def test_a_stream_cut_twice_by_gateway_restarts_is_retried(self) -> None:
        # A quiet stream is cut by one gateway restart, reopened through
        # another, and cut again a minute later: the reopened call reached the
        # sandbox and a gateway still serves it, so this is no outage.
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        channel._recover = mock.AsyncMock(return_value=True)  # type: ignore[method-assign]
        cut = rpc_error(grpc.StatusCode.UNAVAILABLE)
        with mock.patch.object(direct.asyncio, "sleep", mock.AsyncMock()), \
                mock.patch.object(direct.time, "monotonic", return_value=1000.0) as clock:
            retry = direct._Retry(channel, "stdout")
            await retry.failed(cut)
            clock.return_value = 1001.0
            retry.connected()
            clock.return_value = 1066.0
            await retry.failed(cut)

    async def test_a_stream_that_never_connected_ends_after_the_grace(self) -> None:
        # Waiting for a connection is no proof the sandbox can be reached.
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        channel._recover = mock.AsyncMock(return_value=True)  # type: ignore[method-assign]
        cut = rpc_error(grpc.StatusCode.UNAVAILABLE)
        with mock.patch.object(direct.asyncio, "sleep", mock.AsyncMock()), \
                mock.patch.object(direct.time, "monotonic", return_value=1000.0) as clock:
            retry = direct._Retry(channel, "stdout")
            await retry.failed(cut)
            clock.return_value = 1066.0
            with self.assertRaisesRegex(ConnectionError, "unreachable for 30 seconds"):
                await retry.failed(cut)

    async def test_failures_while_no_gateway_serves_end_after_the_grace(self) -> None:
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        channel._recover = mock.AsyncMock(return_value=False)  # type: ignore[method-assign]
        cut = rpc_error(grpc.StatusCode.UNAVAILABLE)
        with mock.patch.object(direct.asyncio, "sleep", mock.AsyncMock()), \
                mock.patch.object(direct.time, "monotonic", return_value=1000.0) as clock:
            retry = direct._Retry(channel, "stdout")
            await retry.failed(cut)
            clock.return_value = 1001.0
            retry.connected()
            clock.return_value = 1066.0
            with self.assertRaisesRegex(ConnectionError, "unreachable for 30 seconds"):
                await retry.failed(cut)


def rpc_error(code: Any) -> Any:
    assert direct is not None
    return grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), details="no")


@needs_grpc
class SelectTest(unittest.IsolatedAsyncioTestCase):
    """Which answer ``_select`` gives when gateways refuse."""

    def channel(self, *answers: Any) -> Any:
        """A channel whose gateways answer Probe with ``answers``, in turn:
        each a list, one per gateway (True or False: serving or not; None:
        unreachable; an exception: raised)."""
        assert direct is not None
        rounds = [list(answer) for answer in answers]
        client = mock.Mock()
        client._request = mock.AsyncMock(return_value={
            "gateways": [{"address": f"g{i}:443"} for i in range(len(rounds[0]))],
        })
        channel = direct.GRPCChannel(client, lambda: mock.Mock(id="sbx-1"))
        channel._metadata = mock.AsyncMock(return_value=())  # type: ignore[method-assign]
        channel._watch = mock.Mock()  # type: ignore[method-assign]
        channel.probed = []

        def open_(address: str, gateways: Any) -> Any:
            connection = mock.Mock(address=address)
            connection.channel.close = mock.AsyncMock()
            connection.channel.get_state.return_value = grpc.ChannelConnectivity.READY
            return connection

        async def probe(connection: Any, metadata: Any) -> Any:
            channel.probed.append(connection.address)
            round_ = rounds[0] if len(rounds) == 1 else rounds[len(channel.probed) > len(rounds[0])]
            answer = round_[int(connection.address[1])]
            if isinstance(answer, BaseException):
                raise answer
            return None if answer is None else direct._Probe(connection, 0.01, 0, answer)

        channel._probe = probe  # type: ignore[method-assign]
        channel.open_ = open_
        return channel

    async def select(self, *answers: Any) -> Any:
        assert direct is not None
        channel = self.channel(answers)
        with mock.patch.object(direct, "_open", channel.open_):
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

    async def test_the_first_call_uses_the_gateways_prepared_while_starting(self) -> None:
        assert direct is not None
        channel = self.channel([False, True])
        channel._tokens.prefetch = mock.AsyncMock()  # type: ignore[method-assign]
        with mock.patch.object(direct, "_open", channel.open_):
            channel.prepare()
            chosen = await channel._select()
        self.assertEqual(chosen.address, "g1:443")
        # Listed once, while starting, and not again.
        self.assertEqual(channel._client._request.await_count, 1)
        self.assertIsNone(channel._prepared)

    async def test_gateways_prepared_long_ago_are_listed_again(self) -> None:
        assert direct is not None
        channel = self.channel([True])
        channel._tokens.prefetch = mock.AsyncMock()  # type: ignore[method-assign]
        with mock.patch.object(direct, "_open", channel.open_):
            channel.prepare()
            await asyncio.wait(channel._preparing)
            stale = channel._prepared.connections[0]
            channel._prepared = dataclasses.replace(
                channel._prepared,
                listed_at=channel._prepared.listed_at - direct.PREPARED_LIST_MAX_AGE_SEC - 1,
            )
            # The client's shared list is as old.
            shared = direct._gateway_list(channel._client)
            listed_at, gateways = shared._listed
            shared._listed = (listed_at - direct.PREPARED_LIST_MAX_AGE_SEC - 1, gateways)
            chosen = await channel._select()
        self.assertIsNot(chosen, stale)
        stale.channel.close.assert_awaited()
        self.assertEqual(channel._client._request.await_count, 2)

    async def test_the_sandboxes_of_one_client_share_one_gateway_list(self) -> None:
        # Listed once for every sandbox of the client, however many need it
        # at once; a sandbox that finds no gateway in it lists it again.
        assert direct is not None
        first = self.channel([True])
        listing = asyncio.Event()
        answer = first._client._request.return_value

        async def slow(*_: Any, **__: Any) -> Any:
            await listing.wait()
            return answer

        first._client._request.side_effect = slow
        others = [direct.GRPCChannel(first._client, lambda: mock.Mock(id=f"sbx-{i}")) for i in range(3)]
        waiting = [asyncio.ensure_future(channel._list_gateways()) for channel in [first, *others]]
        await asyncio.sleep(0)
        listing.set()
        lists = await asyncio.gather(*waiting)
        self.assertEqual(first._client._request.await_count, 1)
        self.assertEqual(len({id(gateways) for _, gateways in lists}), 1)
        await others[0]._list_gateways()
        self.assertEqual(first._client._request.await_count, 1)
        direct._gateway_list(first._client).forget(lists[0][1])
        await others[0]._list_gateways()
        self.assertEqual(first._client._request.await_count, 2)
        # Another client lists its own.
        other_client = mock.Mock()
        other_client._request = mock.AsyncMock(return_value=answer)
        await direct.GRPCChannel(other_client, lambda: mock.Mock(id="sbx-9"))._list_gateways()
        other_client._request.assert_awaited_once()

    async def test_closing_while_preparing_leaves_nothing_open(self) -> None:
        assert direct is not None
        channel = self.channel([True, True])
        channel._tokens.prefetch = mock.AsyncMock()  # type: ignore[method-assign]
        with mock.patch.object(direct, "_open", channel.open_):
            channel.prepare()
            await asyncio.wait(channel._preparing)
            opened = channel._prepared.connections
            await channel.close()
        for connection in opened:
            connection.channel.close.assert_awaited()
        self.assertIsNone(channel._prepared)

    async def test_a_sandbox_just_ready_is_probed_again_at_once(self) -> None:
        # Gateways may not know yet that a sandbox just reported ready is:
        # probed again within milliseconds, not after the call's backoff.
        assert direct is not None
        channel = self.channel([False, None], [True, None])
        channel._ready_at = direct.time.monotonic()
        sleep = mock.AsyncMock()
        with mock.patch.object(direct, "_open", channel.open_), \
                mock.patch.object(direct.asyncio, "sleep", sleep):
            chosen = await channel._select()
        self.assertEqual(chosen.address, "g0:443")
        # The unreachable gateway is no nearer to answering: not probed again.
        self.assertEqual(channel.probed, ["g0:443", "g1:443", "g0:443"])
        (delay,), _ = sleep.await_args
        self.assertLessEqual(delay, direct._QUICK_PROBE_MAX_SEC)

    async def test_a_sandbox_ready_a_while_ago_backs_off_as_before(self) -> None:
        assert direct is not None
        channel = self.channel([False])
        channel._ready_at = direct.time.monotonic() - direct.JUST_READY_SEC
        with mock.patch.object(direct, "_open", channel.open_):
            with self.assertRaisesRegex(direct._GatewayUnavailable, "may still be starting"):
                await channel._select()
        self.assertEqual(channel.probed, ["g0:443"])

    def timed(self, *scripts: Any) -> Any:
        """A channel whose gateway i answers its Probes with ``scripts[i]``,
        in turn, the last repeated: each ``(seconds, total_sec, serving)``,
        the answer after that many seconds, or None, never answering."""
        assert direct is not None
        channel = self.channel([True] * len(scripts))
        answered = [0] * len(scripts)
        channel.cancelled = []
        open_ = channel.open_

        def opened(address: str, gateways: Any) -> Any:
            connection = open_(address, gateways)
            connection.users, connection.dropped = 0, False
            return connection

        channel.open_ = opened

        async def probe(connection: Any, metadata: Any) -> Any:
            index = int(connection.address[1])
            script = scripts[index]
            step = script[min(answered[index], len(script) - 1)]
            answered[index] += 1
            channel.probed.append(connection.address)
            try:
                if step is None:
                    await asyncio.Event().wait()
                seconds, total_sec, serving = step
                await asyncio.sleep(seconds)
            except asyncio.CancelledError:
                channel.cancelled.append(connection.address)
                raise
            return direct._Probe(connection, total_sec, 0, serving)

        channel._probe = probe  # type: ignore[method-assign]
        return channel

    async def timed_select(self, channel: Any) -> Any:
        assert direct is not None
        with mock.patch.object(direct, "_open", channel.open_):
            return await asyncio.wait_for(channel._select(), 5)

    async def test_the_slowest_gateway_is_not_waited_for(self) -> None:
        # A gateway's first probe of a new sandbox is slow while it connects
        # to it: the others choose without it, and its probe is cancelled.
        channel = self.timed([(0.0, 0.01, True)], [None])
        chosen = await self.timed_select(channel)
        self.assertEqual(chosen.address, "g0:443")
        self.assertEqual(channel.cancelled, ["g1:443"])
        chosen.channel.close.assert_not_awaited()

    async def test_just_ready_a_nearer_gateway_is_waited_for_until_it_serves(self) -> None:
        # The nearer gateway doesn't serve the sandbox yet; the farther one
        # does. Probed again within milliseconds, the nearer one is chosen
        # once it serves, never before.
        assert direct is not None
        channel = self.timed(
            [(0.0, 0.01, False), (0.0, 0.01, False), (0.0, 0.01, True)],
            [(0.0, 0.05, True)],
        )
        channel._ready_at = direct.time.monotonic()
        chosen = await self.timed_select(channel)
        self.assertEqual(chosen.address, "g0:443")
        self.assertEqual(channel.probed.count("g0:443"), 3)

    async def test_just_ready_a_nearer_gateway_that_never_serves_is_not_chosen(self) -> None:
        assert direct is not None
        channel = self.timed([(0.0, 0.01, False)], [(0.0, 0.05, True)])
        channel._ready_at = direct.time.monotonic()
        started = direct.time.monotonic()
        chosen = await self.timed_select(channel)
        self.assertEqual(chosen.address, "g1:443")
        self.assertGreaterEqual(direct.time.monotonic() - started, direct.PREFER_NEAR_SEC)

    async def test_ready_asks_for_the_token_and_a_gateway_at_once(self) -> None:
        # The first call finds both, chosen while the caller did other things.
        assert direct is not None
        channel = self.timed([(0.0, 0.01, True)])
        del channel._metadata  # the real one: the token from the API
        expires = (datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat()
        channel._client._request = mock.AsyncMock(side_effect=lambda method, path, body=None: (
            {"token": "t", "expiresAt": expires} if path == "/sandbox-gateway/token"
            else {"gateways": [{"address": "g0:443"}]}
        ))
        with mock.patch.object(direct, "_open", channel.open_):
            channel.sandbox_ready()
            await asyncio.wait_for(asyncio.wait(channel._readying), 5)
        self.assertEqual(channel._connection.address, "g0:443")
        self.assertEqual(channel._connection.users, 0)
        self.assertEqual(await channel._metadata(), (("authorization", "Bearer t"),))
        paths = [call.args[1] for call in channel._client._request.await_args_list]
        self.assertEqual(sorted(paths), ["/sandbox-gateway/gateways", "/sandbox-gateway/token"])
        await channel.close()
        self.assertTrue(channel._reconsidering.cancelled())

    async def early_select(self, *handshakes: Any) -> Any:
        """``_select`` while the sandbox starts, gateway i's handshakes taking
        ``handshakes[i]`` seconds (None: never connecting)."""
        assert direct is not None
        channel = self.channel([True] * len(handshakes))
        channel._until_started = mock.AsyncMock()

        async def handshake(connection_channel: Any, started: float) -> Any:
            seconds = handshakes[int(connection_channel.address[1])]
            if seconds is None:
                await asyncio.sleep(3600)
            await asyncio.sleep(seconds)
            return seconds

        open_ = channel.open_

        def opened(address: str, gateways: Any) -> Any:
            connection = open_(address, gateways)
            connection.channel.address = address
            return connection

        with mock.patch.object(direct, "_open", opened), \
                mock.patch.object(direct, "_handshake_sec", handshake):
            chosen = await asyncio.wait_for(channel._select(), 5)
        return channel, chosen

    async def test_early_the_nearest_by_its_handshakes_is_chosen_without_probing(self) -> None:
        # No gateway can probe a sandbox that hasn't reached it yet; the
        # slowest to connect isn't waited for.
        channel, chosen = await self.early_select(0.05, 0.01, None)
        self.assertEqual(chosen.address, "g1:443")
        self.assertEqual(channel.probed, [])
        chosen.channel.close.assert_not_awaited()
        channel._watch.assert_called_once_with(chosen)

    async def test_a_handshake_counts_from_when_it_started_connecting(self) -> None:
        # One connected before it was asked about isn't any nearer for it.
        assert direct is not None
        channel = mock.Mock()
        channel.channel_ready = mock.AsyncMock()
        seconds = await direct._handshake_sec(channel, direct.time.monotonic() - 1.0)
        self.assertGreaterEqual(seconds, 1.0)

    async def test_a_handshake_that_timed_out_is_waited_for_again(self) -> None:
        # The first call can come long after the connections were opened.
        assert direct is not None
        connection = mock.Mock(opened_at=123.0)
        timed_out = asyncio.ensure_future(asyncio.sleep(0, result=None))
        await timed_out
        connection.handshake = timed_out
        asked: list[float] = []

        async def handshake(channel: Any, started: float) -> float:
            asked.append(started)
            return 0.02

        with mock.patch.object(direct, "_handshake_sec", handshake):
            self.assertIs(await direct._nearest_by_handshake([connection]), connection)
        self.assertEqual(asked, [123.0])

    async def test_a_gateway_connected_long_ago_is_chosen_at_once(self) -> None:
        # Its band ended long ago: a gateway still connecting isn't waited for.
        assert direct is not None
        now = direct.time.monotonic()
        connected, connecting = mock.Mock(opened_at=now - 10.0), mock.Mock(opened_at=now - 10.0)
        connected.handshake = asyncio.ensure_future(asyncio.sleep(0, result=0.05))
        connecting.handshake = asyncio.ensure_future(asyncio.sleep(3600))
        try:
            chosen = await asyncio.wait_for(direct._nearest_by_handshake([connected, connecting]), 1)
        finally:
            connecting.handshake.cancel()
        self.assertIs(chosen, connected)

    async def test_early_no_gateway_connecting_is_unavailable(self) -> None:
        # The call then waits for the sandbox to start, as before.
        assert direct is not None

        async def never(channel: Any, started: float) -> None:
            return None

        channel = self.channel([True, True])
        channel._until_started = mock.AsyncMock()
        with mock.patch.object(direct, "_open", channel.open_), \
                mock.patch.object(direct, "_handshake_sec", never):
            with self.assertRaises(direct._GatewayUnavailable):
                await channel._select()
        self.assertEqual(channel.probed, [])

    async def reconsidered(self, current_sec: float, other_sec: float) -> tuple[Any, Any]:
        """The gateway in use, answering in ``current_sec``, with a call on
        it, after the later comparison with one answering in ``other_sec``."""
        assert direct is not None
        channel = self.timed([(0.0, current_sec, True)], [(0.0, other_sec, True)])
        current = channel.open_("g0:443", None)
        current.users = 1
        channel._connection = current
        channel._gateways = direct._Gateways(("g0:443", "g1:443"), None, None)
        with mock.patch.object(direct, "_open", channel.open_), \
                mock.patch.object(direct, "RECONSIDER_AFTER_SEC", 0.0):
            await asyncio.wait_for(channel._reconsider(current), 5)
        return channel, current

    async def test_a_clearly_nearer_gateway_takes_the_next_calls(self) -> None:
        channel, current = await self.reconsidered(0.05, 0.01)
        self.assertEqual(channel._connection.address, "g1:443")
        channel._watch.assert_called_once_with(channel._connection)
        # The call still on the old gateway finishes there.
        self.assertTrue(current.dropped)
        current.channel.close.assert_not_awaited()
        self.assertIn(current, channel._retired)

    async def test_a_nearer_gateway_far_busier_than_the_one_in_use_is_not_taken(self) -> None:
        assert direct is not None
        busy = direct.LOAD_FLOOR_BYTES + 1
        channel = self.timed([(0.0, 0.05, True)], [(0.0, 0.01, True)])
        probe = channel._probe

        async def loaded(connection: Any, metadata: Any) -> Any:
            answer = await probe(connection, metadata)
            load = busy if connection.address == "g1:443" else 0
            return direct._Probe(answer.connection, answer.total_sec, load, answer.serving)

        channel._probe = loaded
        current = channel.open_("g0:443", None)
        current.users = 1
        channel._connection = current
        channel._gateways = direct._Gateways(("g0:443", "g1:443"), None, None)
        with mock.patch.object(direct, "_open", channel.open_), \
                mock.patch.object(direct, "RECONSIDER_AFTER_SEC", 0.0):
            await asyncio.wait_for(channel._reconsider(current), 5)
        self.assertIs(channel._connection, current)
        self.assertFalse(current.dropped)

    async def test_a_gateway_about_as_near_keeps_the_calls(self) -> None:
        channel, current = await self.reconsidered(0.05, 0.045)
        self.assertIs(channel._connection, current)
        self.assertFalse(current.dropped)
        self.assertEqual(len(channel.cancelled), 0)

    async def listing(self, error: Exception) -> Any:
        assert direct is not None
        client = mock.Mock()
        client._request = mock.AsyncMock(side_effect=error)
        channel = direct.GRPCChannel(client, lambda: mock.Mock(id="sbx-1"))
        return await channel._select()

    async def test_no_gateway_ready_at_the_api_is_retried(self) -> None:
        assert direct is not None
        error = ServiceUnavailableError("none", code="sandbox_gateway_unavailable", status=503)
        with self.assertRaises(direct._GatewayUnavailable) as caught:
            await self.listing(error)
        self.assertIs(caught.exception.__cause__, error)

    async def test_another_outage_at_the_api_is_retried_too(self) -> None:
        assert direct is not None
        error = ServiceUnavailableError("busy", code="service_unavailable", status=503)
        with self.assertRaises(direct._GatewayUnavailable) as caught:
            await self.listing(error)
        self.assertIs(caught.exception.__cause__, error)


@needs_grpc
class EarlyTest(unittest.IsolatedAsyncioTestCase):
    """Calls sent while the sandbox starts (``send_early``)."""

    def channel(self, *outcomes: Any) -> Any:
        """An early channel whose calls end in ``outcomes``, in turn (an
        exception is raised)."""
        assert direct is not None
        channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))
        channel._tokens.prefetch = mock.AsyncMock()  # type: ignore[method-assign]
        channel._prepare_gateways = mock.AsyncMock()  # type: ignore[method-assign]
        channel.until_started = mock.AsyncMock()
        channel.on_served = mock.Mock()
        channel.send_early(channel.until_started, channel.on_served)
        connection = mock.Mock(users=0, dropped=False, watcher=None)
        connection.channel.close = mock.AsyncMock()
        channel._select = mock.AsyncMock(return_value=connection)  # type: ignore[method-assign]
        channel._metadata = mock.AsyncMock(return_value=())  # type: ignore[method-assign]
        channel._reconsider = mock.AsyncMock()  # type: ignore[method-assign]
        channel.call = mock.AsyncMock(side_effect=list(outcomes))
        self.addAsyncCleanup(channel.close)
        return channel

    async def test_a_served_call_ends_early_sending(self) -> None:
        channel = self.channel("done")
        self.assertTrue(channel.early)
        self.assertEqual(await channel._unary("a call", channel.call), "done")
        self.assertFalse(channel.early)
        channel.on_served.assert_called_once_with()
        channel.until_started.assert_not_awaited()
        # The later comparison of the gateways starts now that it is served.
        self.assertIsNotNone(channel._reconsidering)

    async def test_a_call_not_served_waits_for_the_start_then_is_sent_again(self) -> None:
        # The gateway gave up holding it, a server that doesn't hold calls
        # for a starting sandbox, or the sandbox refused it: each waits for
        # the start through the API, then is sent again, once.
        for code in (
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.FAILED_PRECONDITION,
            grpc.StatusCode.NOT_FOUND,
        ):
            with self.subTest(code=code):
                channel = self.channel(rpc_error(code), "done")
                self.assertEqual(await channel._unary("a call", channel.call), "done")
                channel.until_started.assert_awaited_once()
                self.assertEqual(channel.call.await_count, 2)
                self.assertFalse(channel.early)
                channel.on_served.assert_not_called()

    async def test_a_sandbox_that_did_not_start_fails_the_call_with_why(self) -> None:
        channel = self.channel(rpc_error(grpc.StatusCode.FAILED_PRECONDITION))
        failure = SandboxFailedError("sandbox sbx-1 is not ready (status: failed): no capacity")
        channel.until_started.side_effect = failure
        with self.assertRaises(SandboxFailedError) as caught:
            await channel._unary("a call", channel.call)
        self.assertIs(caught.exception, failure)

    async def test_a_refused_token_is_renewed_without_waiting(self) -> None:
        channel = self.channel(rpc_error(grpc.StatusCode.UNAUTHENTICATED), "done")
        channel._tokens.get = mock.AsyncMock(return_value="t2")  # type: ignore[method-assign]
        self.assertEqual(await channel._unary("a call", channel.call), "done")
        channel._tokens.get.assert_awaited_once_with(renew=True, early=True)
        channel.until_started.assert_not_awaited()

    async def test_a_transfer_with_a_timeout_waits_for_the_start_first(self) -> None:
        # Its timeout bounds the transfer, not the start.
        assert direct is not None
        for timeout_sec, waited in ((None, False), (30.0, True)):
            with self.subTest(timeout_sec=timeout_sec):
                channel = self.channel()
                await channel._started_for(timeout_sec)
                self.assertEqual(channel.until_started.await_count, int(waited))
                self.assertEqual(channel.early, not waited)

    async def test_once_ready_a_call_is_retried_as_before(self) -> None:
        channel = self.channel(rpc_error(grpc.StatusCode.FAILED_PRECONDITION))
        channel.sandbox_ready()
        with self.assertRaises(SandboxFailedError):
            await channel._unary("a call", channel.call)
        channel.until_started.assert_not_awaited()


@needs_grpc
class CloseTest(unittest.IsolatedAsyncioTestCase):
    """A call still out when the channel is closed, as when the sandbox is
    stopped while a call waits on it."""

    async def channel(self) -> Any:
        """A channel whose call is a real RPC to a server that never answers it."""
        assert direct is not None
        server = grpc.aio.server()

        async def never(request: bytes, context: Any) -> bytes:
            await asyncio.Event().wait()
            return b""

        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(
            "test.Test", {"Never": grpc.unary_unary_rpc_method_handler(never)},
        ),))
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        self.addAsyncCleanup(server.stop, None)
        channel = direct.GRPCChannel(
            mock.Mock(), lambda: mock.Mock(id="sbx-1", status=SandboxStatus.FINISHED)
        )
        connection = mock.Mock(users=0, dropped=False, watcher=None)
        connection.channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
        channel._select = mock.AsyncMock(return_value=connection)  # type: ignore[method-assign]
        channel._metadata = mock.AsyncMock(return_value=())  # type: ignore[method-assign]
        channel._reconsider = mock.AsyncMock()  # type: ignore[method-assign]
        channel.call = lambda c, md: c.channel.unary_unary("/test.Test/Never")(b"", metadata=md)
        self.addAsyncCleanup(channel.close)
        return channel

    async def test_a_call_out_when_the_channel_closes_fails_as_stopped(self) -> None:
        # Closing the connection cancels the RPC: the caller gets why, not
        # a CancelledError that makes its own task look cancelled.
        channel = await self.channel()
        call = asyncio.ensure_future(channel._unary("a call", channel.call))
        await asyncio.sleep(0.2)
        await channel.close()
        with self.assertRaisesRegex(SandboxFailedError, "sbx-1 was stopped"):
            await call
        # One made after it fails the same way, without connecting again.
        with self.assertRaisesRegex(SandboxFailedError, "sbx-1 was stopped"):
            await channel._unary("a call", channel.call)
        channel._select.assert_awaited_once()
        # So does a retry's recovery waiting while it closed.
        with self.assertRaisesRegex(SandboxFailedError, "sbx-1 was stopped"):
            await channel._recover()
        channel._select.assert_awaited_once()

    async def test_a_call_its_caller_cancels_is_cancelled(self) -> None:
        channel = await self.channel()
        call = asyncio.ensure_future(channel._unary("a call", channel.call))
        await asyncio.sleep(0.2)
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call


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


class FakeDownload:
    """A Download call: its chunks, and ``cancel``."""

    def __init__(self, chunks: list[Any]) -> None:
        self._chunks = chunks

    def __aiter__(self) -> Any:
        return self._iterate()

    async def _iterate(self) -> Any:
        for chunk in self._chunks:
            yield chunk

    def cancel(self) -> None:
        pass


def transfer_channel(connection: Any) -> Any:
    """A gRPC channel whose every call goes to ``connection``."""
    assert direct is not None
    channel = direct.GRPCChannel(mock.Mock(), lambda: mock.Mock(id="sbx-1"))

    @contextlib.asynccontextmanager
    async def using() -> Any:
        yield connection, ()

    channel._using = using  # type: ignore[method-assign]
    channel._recover = mock.AsyncMock(return_value=True)  # type: ignore[method-assign]
    return channel


@needs_grpc
class TransferSizeTest(unittest.IsolatedAsyncioTestCase):
    """An upload states its stream's length; a download's reported length is
    checked against what arrives."""

    async def test_an_upload_states_the_length_of_the_stream_it_sends(self) -> None:
        assert direct is not None
        received: list[Any] = []

        async def upload(messages: Any, *, metadata: Any) -> Any:
            received.extend([message async for message in messages])
            return pb.UploadResponse(done=True, path=b"/dst/src")

        connection = mock.Mock()
        connection.sandbox.Upload = upload
        with tempfile.TemporaryDirectory() as root:
            source = Path(root, "src")
            source.mkdir()
            (source / "file").write_bytes(b"x" * 5000)
            await transfer_channel(connection).upload(UploadRequest(source, "/dst"))
        opening, *chunks = received
        self.assertTrue(opening.request.HasField("size"))
        self.assertEqual(opening.request.size, sum(len(m.chunk.data) for m in chunks))
        self.assertTrue(chunks[-1].chunk.eof)

    async def receive(self, *chunks: tuple[int, bytes, bool, int | None]) -> bytes:
        def chunk(offset: int, data: bytes, eof: bool, size: int | None) -> Any:
            message = pb.TransferChunk(offset=offset, data=data, eof=eof)
            if size is not None:
                message.size = size
            return message

        connection = mock.Mock()
        connection.sandbox.Download = mock.Mock(
            return_value=FakeDownload([chunk(*c) for c in chunks])
        )
        spool = io.BytesIO()
        await transfer_channel(connection)._receive("/src", False, spool, "download")
        return spool.getvalue()

    async def test_a_length_reported_late_is_met(self) -> None:
        data = await self.receive((0, b"abc", False, None), (3, b"de", False, 5), (5, b"", True, 5))
        self.assertEqual(data, b"abcde")

    async def test_a_sandbox_reporting_no_length_is_trusted_as_before(self) -> None:
        data = await self.receive((0, b"abc", False, None), (3, b"", True, None))
        self.assertEqual(data, b"abc")

    async def test_a_stream_ending_short_of_its_length_fails(self) -> None:
        with self.assertRaisesRegex(SandboxFailedError, "at byte 3 of the 5"):
            await self.receive((0, b"abc", False, 5), (3, b"", True, 5))

    async def test_a_stream_running_past_its_length_fails(self) -> None:
        with self.assertRaisesRegex(SandboxFailedError, "more than the 2 bytes"):
            await self.receive((0, b"abc", True, 2))

    async def test_a_length_that_changes_fails(self) -> None:
        with self.assertRaisesRegex(SandboxFailedError, "as 5, then 6"):
            await self.receive((0, b"abc", False, 5), (3, b"de", True, 6))



@needs_grpc
class TransferProgressTest(unittest.IsolatedAsyncioTestCase):
    """What the gRPC channel reports to a transfer's meter."""

    async def test_an_upload_counts_what_it_sends_against_its_total(self) -> None:
        assert direct is not None
        seen: list[Any] = []
        meter = TransferMeter()

        async def upload(messages: Any, *, metadata: Any) -> Any:
            async for _ in messages:
                seen.append(meter.progress)
            seen.append(meter.progress)
            return pb.UploadResponse(done=True, path=b"/dst/src")

        connection = mock.Mock()
        connection.sandbox.Upload = upload
        with tempfile.TemporaryDirectory() as root:
            source = Path(root, "src")
            source.mkdir()
            (source / "file").write_bytes(os.urandom(3 * 1024 * 1024))
            await transfer_channel(connection).upload(UploadRequest(source, "/dst", meter=meter))
        total = seen[0].bytes_total
        self.assertIsNotNone(total)
        self.assertEqual(seen[0], TransferProgress(TransferPhase.TRANSFERRING, 0, total))
        done = [progress.bytes_done for progress in seen]
        self.assertEqual(done, sorted(done))
        self.assertGreater(len(set(done)), 2)  # counted chunk by chunk
        self.assertEqual(seen[-1], TransferProgress(TransferPhase.FINISHING, total, total))

    async def test_a_download_learns_its_total_partway(self) -> None:
        def chunk(offset: int, data: bytes, eof: bool, size: int | None) -> Any:
            message = pb.TransferChunk(offset=offset, data=data, eof=eof)
            if size is not None:
                message.size = size
            return message

        meter = TransferMeter()
        seen: list[Any] = []

        class Recording(FakeDownload):
            async def _iterate(self) -> Any:
                for item in self._chunks:
                    seen.append(meter.progress)
                    yield item
                seen.append(meter.progress)

        connection = mock.Mock()
        connection.sandbox.Download = mock.Mock(return_value=Recording([
            chunk(0, b"abc", False, None), chunk(3, b"de", False, 5), chunk(5, b"", True, 5),
        ]))
        await transfer_channel(connection)._receive("/src", False, io.BytesIO(), "download", meter)
        # Before each chunk is handled: no total until the sandbox sends one.
        self.assertEqual(seen, [
            TransferProgress(TransferPhase.PREPARING),
            TransferProgress(TransferPhase.TRANSFERRING, 3, None),
            TransferProgress(TransferPhase.TRANSFERRING, 5, 5),
        ])
        self.assertEqual(meter.progress, TransferProgress(TransferPhase.TRANSFERRING, 5, 5))

    async def test_an_upload_sending_again_is_not_finishing(self) -> None:
        # The last chunk went out but the call failed: what is sent again is
        # TRANSFERRING, and the count holds at the total.
        assert direct is not None
        meter = TransferMeter()
        phases: list[Any] = []
        calls = 0

        async def upload(messages: Any, *, metadata: Any) -> Any:
            nonlocal calls
            calls += 1
            async for _ in messages:
                pass
            phases.append(meter.progress)
            if calls == 1:
                raise rpc_error(grpc.StatusCode.UNAVAILABLE)
            if calls == 2:  # asked where to resume
                return pb.UploadResponse(done=False, offset=1024)
            return pb.UploadResponse(done=True, path=b"/dst/src")

        connection = mock.Mock()
        connection.sandbox.Upload = upload
        with tempfile.TemporaryDirectory() as root:
            source = Path(root, "src")
            source.mkdir()
            (source / "file").write_bytes(b"x" * 5000)
            async def backoff(delay: float) -> None:
                # During the retry's wait, it is no longer FINISHING.
                waiting.append(meter.progress.phase)

            waiting: list[Any] = []
            with mock.patch.object(direct.asyncio, "sleep", side_effect=backoff):
                await transfer_channel(connection).upload(UploadRequest(source, "/dst", meter=meter))
        self.assertEqual(waiting, [TransferPhase.TRANSFERRING])
        total = phases[0].bytes_total
        self.assertEqual(phases, [
            TransferProgress(TransferPhase.FINISHING, total, total),
            TransferProgress(TransferPhase.TRANSFERRING, total, total),
            TransferProgress(TransferPhase.FINISHING, total, total),
        ])

    async def test_a_restarted_download_counts_from_nothing(self) -> None:
        assert direct is not None

        def chunk(offset: int, data: bytes, eof: bool, size: int) -> Any:
            return pb.TransferChunk(offset=offset, data=data, eof=eof, size=size)

        class Aborting(FakeDownload):
            async def _iterate(self) -> Any:
                for item in self._chunks:
                    yield item
                raise rpc_error(grpc.StatusCode.ABORTED)

        meter = TransferMeter()
        connection = mock.Mock()
        connection.sandbox.Download = mock.Mock(side_effect=[
            Aborting([chunk(0, b"abcdef", False, 8)]),
            FakeDownload([chunk(0, b"abc", False, 3), chunk(3, b"", True, 3)]),
        ])
        spool = io.BytesIO()
        channel = transfer_channel(connection)
        channel._recover = mock.AsyncMock()  # type: ignore[method-assign]
        with mock.patch.object(direct.asyncio, "sleep", mock.AsyncMock()):
            await channel._receive("/src", False, spool, "download", meter)
        self.assertEqual(spool.getvalue(), b"abc")
        self.assertEqual(meter.progress, TransferProgress(TransferPhase.TRANSFERRING, 3, 3))


if __name__ == "__main__":
    unittest.main()
