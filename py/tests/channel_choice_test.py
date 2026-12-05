"""Which channel a sandbox's processes and files go through."""

from __future__ import annotations

import time
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from unittest import mock

from thunder_sandbox import Sandbox
from thunder_sandbox._common.exceptions import SandboxFailedError, SandboxTimeoutError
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
from thunder_sandbox.sandbox import CHANNEL_STARTUP_TIMEOUT_SECONDS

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
    vm=True,
    gateway_enabled=True,
)


class ChannelChoiceTest(unittest.IsolatedAsyncioTestCase):
    def sandbox(self, **info: object) -> Sandbox:
        return Sandbox(mock.Mock(), replace(READY_VM, **info))  # type: ignore[arg-type]

    @needs_grpc
    async def test_a_vm_root_sandbox_uses_only_grpc(self) -> None:
        # Ready or not, with or without the gateway reported: never SSH.
        for info in (
            {},
            {"gateway_enabled": False},
            {"status": SandboxStatus.CREATED, "gateway_enabled": False},
        ):
            with self.subTest(info=info):
                self.assertIsInstance(await self.sandbox(**info)._get_channel(), GRPCChannel)

    @needs_grpc
    async def test_a_gateway_enabled_timing_sensitive_sandbox_uses_grpc(self) -> None:
        sandbox = self.sandbox(timing_sensitive=True, gateway_enabled=True)
        self.assertIsInstance(await sandbox._get_channel(), GRPCChannel)

    @needs_grpc
    async def test_a_timing_sensitive_choice_waits_for_ready(self) -> None:
        # Before it is ready the API reports no gateway, so the choice waits
        # for startup to end; once ready with the gateway, gRPC is chosen.
        sandbox = self.sandbox(status=SandboxStatus.CREATED, timing_sensitive=True, gateway_enabled=False)

        async def startup(deadline: float | None) -> bool:
            self.assertIsNotNone(deadline)
            assert deadline is not None
            self.assertAlmostEqual(
                deadline - time.monotonic(), CHANNEL_STARTUP_TIMEOUT_SECONDS, delta=1.0
            )
            sandbox._info = replace(READY_VM, timing_sensitive=True, gateway_enabled=True)
            return True

        with mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup) as waited:
            channel = await sandbox._get_channel()
        waited.assert_awaited_once()
        self.assertIsInstance(channel, GRPCChannel)
        sandbox._info = replace(READY_VM, status=SandboxStatus.FINISHED, timing_sensitive=True, gateway_enabled=False)
        self.assertIs(await sandbox._get_channel(), channel)

    async def test_a_queued_timing_sensitive_startup_wait_is_bounded(self) -> None:
        # queue=True has no scheduling timeout, and the lifetime starts only
        # once the sandbox is ready, so a call must not wait until CREATED ends.
        sandbox = self.sandbox(
            status=SandboxStatus.CREATED, timing_sensitive=True, gateway_enabled=False, queued=True,
        )

        async def startup(deadline: float | None) -> bool:
            self.assertIsNotNone(deadline)
            assert deadline is not None
            self.assertAlmostEqual(
                deadline - time.monotonic(), CHANNEL_STARTUP_TIMEOUT_SECONDS, delta=1.0
            )
            return False

        with mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup) as waited:
            with self.assertRaisesRegex(SandboxTimeoutError, "did not become ready within 300 seconds"):
                await sandbox._get_channel()
            with self.assertRaises(SandboxTimeoutError):
                await sandbox._get_channel()
        self.assertEqual(waited.await_count, 2)
        self.assertIsNone(sandbox._channel)

    async def test_a_failed_timing_sensitive_startup_does_not_open_ssh(self) -> None:
        for status, failure in (
            (SandboxStatus.FAILED, "image pull failed"),
            (SandboxStatus.FINISHED, None),
        ):
            with self.subTest(status=status):
                sandbox = self.sandbox(
                    status=SandboxStatus.CREATED, timing_sensitive=True, gateway_enabled=False,
                )

                async def startup(
                    deadline: float | None,
                    status: SandboxStatus = status,
                    failure: str | None = failure,
                ) -> bool:
                    sandbox._info = replace(sandbox._info, status=status, failure=failure)
                    return True

                with mock.patch.object(sandbox, "_wait_for_startup", side_effect=startup):
                    with self.assertRaises(SandboxFailedError) as caught:
                        await sandbox._get_channel()
                message = str(caught.exception)
                self.assertIn(f"status: {status.value}", message)
                if failure:
                    self.assertIn(failure, message)
                self.assertIsNone(sandbox._channel)
                # The failure stays the answer: a later call must not cache SSH.
                with self.assertRaises(SandboxFailedError):
                    await sandbox._get_channel()
                self.assertIsNone(sandbox._channel)

    async def test_a_timing_sensitive_sandbox_that_already_failed_does_not_open_ssh(self) -> None:
        sandbox = self.sandbox(
            status=SandboxStatus.FAILED, timing_sensitive=True, gateway_enabled=False, failure="gone",
        )
        with mock.patch.object(sandbox, "_wait_for_startup", new=mock.AsyncMock()) as waited:
            with self.assertRaisesRegex(SandboxFailedError, "gone"):
                await sandbox._get_channel()
        waited.assert_not_awaited()
        self.assertIsNone(sandbox._channel)

    async def test_other_sandboxes_use_ssh(self) -> None:
        for info, kind in (
            ({"gateway_enabled": False, "timing_sensitive": True}, SSHChannel),
            ({"gateway_enabled": False, "vm": False, "timing_sensitive": True}, SSHChannel),
            ({"gateway_enabled": False, "vm": False}, SSHDockerChannel),
            ({"gateway_enabled": False, "vm": False, "image_id": None}, SSHHostChannel),
        ):
            with self.subTest(info=info):
                self.assertIs(type(await self.sandbox(**info)._get_channel()), kind)

    @needs_grpc
    async def test_the_choice_is_kept(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, gateway_enabled=False)
        channel = await sandbox._get_channel()
        sandbox._info = READY_VM
        self.assertIs(await sandbox._get_channel(), channel)
        sandbox._info = replace(READY_VM, status=SandboxStatus.FINISHED, gateway_enabled=False)
        self.assertIs(await sandbox._get_channel(), channel)

    async def test_a_closed_channel_is_replaced(self) -> None:
        # terminate closes the channel; the next call must not reach a closed
        # connection manager.
        sandbox = self.sandbox(gateway_enabled=False, timing_sensitive=True)
        channel = await sandbox._get_channel()
        await sandbox._close_connection()
        replacement = await sandbox._get_channel()
        self.assertIsNot(replacement, channel)
        self.assertIs(type(replacement), SSHChannel)

if __name__ == "__main__":
    unittest.main()
