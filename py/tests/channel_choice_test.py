"""Which channel a sandbox's processes and files go through."""

from __future__ import annotations

import asyncio
import contextlib
import time
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from unittest import mock

from thunder_sandbox import Sandbox
from thunder_sandbox.sandbox import CHANNEL_STARTUP_TIMEOUT_SECONDS
from thunder_sandbox._common.exceptions import ConnectionError, SandboxFailedError, SandboxTimeoutError
from thunder_sandbox._common.types import (
    InternetAccess,
    NetworkPolicy,
    Resources,
    SandboxInfo,
    SandboxStatus,
)
from thunder_sandbox.channels.ssh_channel import SSHChannel
from thunder_sandbox.channels.ssh_docker_channel import SSHDockerChannel
from thunder_sandbox.channels.ssh_host_channel import SSHHostChannel

try:
    from thunder_sandbox.channels.grpc_channel import GRPCChannel
except ImportError:  # grpcio and protobuf, dependencies of the package
    GRPCChannel = None  # type: ignore[assignment,misc]

needs_grpc = unittest.skipIf(GRPCChannel is None, "needs grpcio and protobuf installed")

READY_VM = SandboxInfo(
    id="sbx-1",
    name="one",
    status=SandboxStatus.READY,
    resources=Resources(cpu=4, memory_gib=32, storage_gib=50),
    network_policy=NetworkPolicy(InternetAccess.OPEN),
    created_at=datetime(2026, 12, 2, tzinfo=timezone.utc),
    image_id="img-1",
    _gateway_enabled=True,
)

# What each shape reports once ready, and the channel it gets.
SHAPES: tuple[tuple[str, dict[str, object], object], ...] = (
    ("vm-root", {}, "grpc"),
    ("timing-sensitive", {"timing_sensitive": True}, "grpc"),
    ("timing-sensitive from before 1.0", {"timing_sensitive": True, "_gateway_enabled": False}, SSHChannel),
    ("container", {"_gateway_enabled": False}, SSHDockerChannel),
    ("image-less", {"_gateway_enabled": False, "image_id": None}, SSHHostChannel),
)


class ChannelChoiceTest(unittest.IsolatedAsyncioTestCase):
    def sandbox(self, **info: object) -> Sandbox:
        return Sandbox(mock.Mock(), replace(READY_VM, **info))  # type: ignore[arg-type]

    def kinds(self) -> list[tuple[str, dict[str, object], type]]:
        shapes = []
        for name, info, kind in SHAPES:
            if kind == "grpc":
                if GRPCChannel is None:
                    continue
                kind = GRPCChannel
            shapes.append((name, info, kind))
        return shapes  # type: ignore[return-value]

    async def test_a_ready_sandbox_gets_its_shapes_channel(self) -> None:
        for name, info, kind in self.kinds():
            with self.subTest(shape=name):
                self.assertIs(type(await self.sandbox(**info)._get_channel()), kind)

    async def test_every_shape_waits_for_ready_and_keeps_its_choice(self) -> None:
        # Before it is ready the API reports no gateway, so the choice waits
        # for startup to end, then is kept: after the sandbox stops, and for
        # the replacement of a closed channel.
        for name, info, kind in self.kinds():
            with self.subTest(shape=name):
                sandbox = self.sandbox(**info, status=SandboxStatus.CREATED)
                sandbox._info = replace(sandbox._info, _gateway_enabled=False)

                async def startup(deadline: float | None) -> bool:
                    sandbox._info = replace(READY_VM, **info)
                    return True

                with mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup) as waited:
                    channel = await sandbox._get_channel()
                waited.assert_awaited_once()
                (deadline,) = waited.await_args.args
                self.assertIsNotNone(deadline)
                self.assertIs(type(channel), kind)
                sandbox._info = replace(
                    sandbox._info, status=SandboxStatus.FINISHED, _gateway_enabled=False
                )
                self.assertIs(await sandbox._get_channel(), channel)
                await sandbox._close_connection()
                replacement = await sandbox._get_channel()
                self.assertIsNot(replacement, channel)
                self.assertIs(type(replacement), kind)

    @needs_grpc
    async def test_the_wait_prepares_the_grpc_channel_and_keeps_it_only_if_used(self) -> None:
        # Kept for a sandbox that uses gRPC once ready; closed for one that
        # doesn't, and when the wait ends without the sandbox ready.
        outcomes = [(name, info, kind is GRPCChannel) for name, info, kind in self.kinds()]
        outcomes.append(("still starting", {"status": SandboxStatus.CREATED}, False))
        for name, info, kept in outcomes:
            with self.subTest(outcome=name):
                sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)

                async def startup(deadline: float | None) -> bool:
                    sandbox._info = replace(READY_VM, **info)
                    return sandbox.status is not SandboxStatus.CREATED

                with mock.patch.object(GRPCChannel, "prepare") as prepare, \
                        mock.patch.object(GRPCChannel, "close") as close, \
                        mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
                    with contextlib.suppress(SandboxTimeoutError):
                        await sandbox.wait_until_ready_async(timeout_sec=60)
                prepare.assert_called_once()
                self.assertEqual(type(sandbox._channel) is GRPCChannel, kept)
                self.assertEqual(close.await_count, 0 if kept else 1)
                if kept:
                    self.assertIsNotNone(sandbox._channel._ready_at)

    @needs_grpc
    async def test_a_channel_kept_by_the_wait_is_not_used_once_the_sandbox_stopped(self) -> None:
        # Stopped between the wait and the first call: the call fails as on
        # any stopped sandbox, and the kept channel is closed.
        sandbox = self.sandbox(status=SandboxStatus.CREATED)

        async def startup(deadline: float | None) -> bool:
            sandbox._info = READY_VM
            return True

        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(GRPCChannel, "sandbox_ready"), \
                mock.patch.object(GRPCChannel, "close") as close, \
                mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
            await sandbox.wait_until_ready_async(timeout_sec=60)
            self.assertIs(type(sandbox._channel), GRPCChannel)
            sandbox._info = replace(READY_VM, status=SandboxStatus.FINISHED)
            with self.assertRaises(SandboxFailedError):
                await sandbox._get_channel()
        close.assert_awaited_once()
        self.assertIsNone(sandbox._channel)

    @needs_grpc
    async def test_a_call_on_a_sandbox_created_here_is_sent_while_it_starts(self) -> None:
        # The gateway holds it until the sandbox can serve it: no wait first.
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True
        with mock.patch.object(GRPCChannel, "prepare") as prepare, \
                mock.patch.object(sandbox, "_wait_for_startup") as waited:
            channel = await sandbox._get_channel()
            self.assertIs(await sandbox._get_channel(), channel)
        waited.assert_not_called()
        prepare.assert_called_once()
        self.assertIs(type(channel), GRPCChannel)
        self.assertTrue(channel.early)

    @needs_grpc
    async def test_an_early_call_not_served_waits_for_the_start(self) -> None:
        # Raising why the sandbox didn't start, and choosing again next time;
        # or, once it is ready, sending the call again.
        for status, failure in (
            (SandboxStatus.FAILED, "no capacity"),
            (SandboxStatus.READY, None),
        ):
            with self.subTest(status=status):
                sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
                sandbox._created_here = True

                async def startup(deadline: float | None) -> bool:
                    sandbox._info = replace(READY_VM, status=status, failure=failure)
                    return True

                with mock.patch.object(GRPCChannel, "prepare"), \
                        mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup) as waited:
                    channel = await sandbox._get_channel()
                    if failure:
                        with self.assertRaisesRegex(SandboxFailedError, failure):
                            await channel._until_started()
                        self.assertIsNone(sandbox._channel_kind)
                    else:
                        await channel._until_started()
                        self.assertIs(sandbox._channel_kind, GRPCChannel)
                waited.assert_awaited_once()

    @needs_grpc
    async def test_an_early_call_on_a_sandbox_reached_over_ssh_leaves_the_next_call_to_it(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True

        async def startup(deadline: float | None) -> bool:
            sandbox._info = replace(READY_VM, _gateway_enabled=False)
            return True

        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(GRPCChannel, "close"), \
                mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
            channel = await sandbox._get_channel()
            with self.assertRaises(ConnectionError):
                await channel._until_started()
            self.assertIs(type(await sandbox._get_channel()), SSHDockerChannel)

    @needs_grpc
    async def test_terminate_fails_calls_waiting_for_the_start(self) -> None:
        # Their read of the sandbox is stopped too, so it can't land after
        # the stop's and report the sandbox live.
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True

        async def startup(deadline: float | None) -> bool:
            await asyncio.Event().wait()
            return True

        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup), \
                mock.patch("thunder_sandbox.sandbox._stop_sandbox", mock.AsyncMock()), \
                mock.patch.object(sandbox, "refresh_async", mock.AsyncMock()):
            channel = await sandbox._get_channel()
            waiting = asyncio.ensure_future(channel._until_started())
            await asyncio.sleep(0)
            await Sandbox.terminate_async.__wrapped__(sandbox)  # on this test's loop
            with self.assertRaisesRegex(SandboxFailedError, "stopped while it started"):
                await waiting

    @needs_grpc
    async def test_a_stop_that_fails_leaves_calls_waiting_for_the_start(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True
        started = asyncio.Event()

        async def startup(deadline: float | None) -> bool:
            await started.wait()
            sandbox._info = READY_VM
            return True

        refused = ConnectionError("down")
        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(GRPCChannel, "close") as close, \
                mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup), \
                mock.patch("thunder_sandbox.sandbox._stop_sandbox", mock.AsyncMock(side_effect=refused)):
            channel = await sandbox._get_channel()
            waiting = asyncio.ensure_future(channel._until_started())
            await asyncio.sleep(0)
            with self.assertRaises(ConnectionError):
                await Sandbox.terminate_async.__wrapped__(sandbox)  # on this test's loop
            # Its channel is kept for it.
            self.assertIs(sandbox._channel, channel)
            close.assert_not_called()
            started.set()
            await waiting

    @needs_grpc
    async def test_terminating_a_sandbox_already_stopped_fails_calls_waiting_for_the_start(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True

        async def startup(deadline: float | None) -> bool:
            await asyncio.Event().wait()
            return True

        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(GRPCChannel, "close"), \
                mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
            channel = await sandbox._get_channel()
            waiting = asyncio.ensure_future(channel._until_started())
            await asyncio.sleep(0)
            sandbox._info = replace(READY_VM, status=SandboxStatus.FINISHED)
            await Sandbox.terminate_async.__wrapped__(sandbox)  # on this test's loop
            with self.assertRaisesRegex(SandboxFailedError, "stopped while it started"):
                await waiting

    @needs_grpc
    async def test_waiting_until_ready_for_a_sandbox_reached_over_ssh_hands_it_over(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True

        async def startup(deadline: float | None) -> bool:
            sandbox._info = replace(READY_VM, _gateway_enabled=False)
            return True

        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(GRPCChannel, "close"), \
                mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
            channel = await sandbox._get_channel()
            # On this test's loop, as the early channel and its tasks are.
            await Sandbox.wait_until_ready_async.__wrapped__(sandbox, timeout_sec=60)
            self.assertTrue(channel.early)
            # Even once a later call has taken SSH, which it keeps.
            ssh = await sandbox._get_channel()
            self.assertIs(type(ssh), SSHDockerChannel)
            with self.assertRaises(ConnectionError):
                await channel._until_started()
            self.assertIs(sandbox._channel_kind, SSHDockerChannel)
            self.assertIs(await sandbox._get_channel(), ssh)

    @needs_grpc
    async def test_an_early_call_times_out_with_the_start(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True
        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(sandbox, "_wait_for_startup", return_value=False):
            channel = await sandbox._get_channel()
            with self.assertRaises(SandboxTimeoutError):
                await channel._until_started()
        self.assertIsNone(sandbox._channel_kind)

    @needs_grpc
    async def test_a_served_early_call_reads_the_sandbox_once_ready(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._created_here = True

        async def startup(deadline: float | None) -> bool:
            sandbox._info = READY_VM
            return True

        with mock.patch.object(GRPCChannel, "prepare"), \
                mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
            channel = await sandbox._get_channel()
            channel._served()
            await sandbox._catching_up
        self.assertIs(sandbox.status, SandboxStatus.READY)
        self.assertFalse(channel.early)

    async def test_a_sandbox_still_starting_times_out(self) -> None:
        # A queued sandbox has no scheduling timeout, so the wait has its own.
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False, queued=True)
        with mock.patch.object(sandbox, "_wait_for_startup", return_value=False):
            with self.assertRaises(SandboxTimeoutError):
                await sandbox._get_channel()
        self.assertIsNone(sandbox._channel)
        self.assertIsNone(sandbox._channel_kind)

    async def test_a_restored_sandbox_waits_for_its_restore_too(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)
        sandbox._restore_budget_sec = 900.0
        before = time.monotonic()
        with mock.patch.object(sandbox, "_wait_for_startup", return_value=False) as waited:
            with self.assertRaises(SandboxTimeoutError):
                await sandbox._get_channel()
        (deadline,) = waited.await_args.args
        self.assertGreaterEqual(deadline, before + CHANNEL_STARTUP_TIMEOUT_SECONDS + 900.0)

    async def test_a_sandbox_that_never_became_ready_fails(self) -> None:
        # Startup ended failed or finished: raise its failure, choose nothing.
        for status, failure in (
            (SandboxStatus.FAILED, "image pull failed"),
            (SandboxStatus.FINISHED, None),
        ):
            with self.subTest(status=status):
                sandbox = self.sandbox(status=SandboxStatus.CREATED, _gateway_enabled=False)

                async def startup(deadline: float | None) -> bool:
                    sandbox._info = replace(
                        sandbox._info, status=status, failure=failure, _gateway_enabled=False
                    )
                    return True

                with mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
                    with self.assertRaises(SandboxFailedError) as raised:
                        await sandbox._get_channel()
                self.assertIn(status.value, str(raised.exception))
                if failure:
                    self.assertIn(failure, str(raised.exception))
                self.assertIsNone(sandbox._channel)
                self.assertIsNone(sandbox._channel_kind)

    async def test_a_new_handle_on_a_sandbox_that_is_not_ready_fails(self) -> None:
        # Stopped, or a status this SDK doesn't know: no wait, no channel.
        for status in (SandboxStatus.FINISHED, SandboxStatus.FAILED, SandboxStatus.UNKNOWN):
            with self.subTest(status=status):
                sandbox = self.sandbox(status=status, _gateway_enabled=False)
                with mock.patch.object(sandbox, "_wait_for_startup") as waited:
                    with self.assertRaises(SandboxFailedError) as raised:
                        await sandbox._get_channel()
                waited.assert_not_called()
                self.assertIn(status.value, str(raised.exception))
                self.assertIsNone(sandbox._channel_kind)


class RelativePathTest(unittest.IsolatedAsyncioTestCase):
    async def test_exec_resolves_a_relative_workdir_through_the_channel(self) -> None:
        # The channel decides where a relative path starts, for every kind of
        # sandbox: exec never checks which channel it has.
        for channel_type, expected in ((SSHChannel, "/work"), (SSHHostChannel, "/home/ubuntu/work")):
            with self.subTest(channel=channel_type.name):
                sandbox = Sandbox(mock.Mock(), replace(READY_VM, _gateway_enabled=False))
                channel = channel_type(mock.Mock(), lambda: sandbox.info)
                if channel_type is SSHHostChannel:
                    channel._home = "/home/ubuntu"
                sent: list[str | None] = []

                async def start(request: object) -> None:
                    sent.append(request.workdir)  # type: ignore[attr-defined]
                    raise RuntimeError("stop")

                with mock.patch.object(sandbox, "_get_channel", return_value=channel), \
                        mock.patch.object(channel, "exec", side_effect=start):
                    with self.assertRaises(RuntimeError):
                        await sandbox.exec_async("pwd", workdir="work")
                self.assertEqual(sent, [expected])


if __name__ == "__main__":
    unittest.main()
