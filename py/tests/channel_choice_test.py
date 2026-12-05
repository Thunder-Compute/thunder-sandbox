"""Which channel a sandbox's processes and files go through."""

from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import datetime, timezone
from unittest import mock

from thunder_sandbox import Sandbox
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
        # gateway_enabled is reported only once the sandbox is ready, so a
        # call made before then waits and uses that snapshot. It does not
        # hand the call an SSH channel, and the gRPC channel is kept after
        # the sandbox stops.
        sandbox = self.sandbox(status=SandboxStatus.CREATED, timing_sensitive=True, gateway_enabled=False)

        async def become_ready(deadline: float | None) -> bool:
            self.assertIsNone(deadline)
            self.assertIsNone(sandbox._channel)
            sandbox._info = replace(READY_VM, timing_sensitive=True, gateway_enabled=True)
            return True

        wait = mock.AsyncMock(side_effect=become_ready)
        with mock.patch.object(sandbox, "_wait_for_startup", wait):
            channel = await sandbox._get_channel()
        wait.assert_awaited_once()
        self.assertIsInstance(channel, GRPCChannel)
        sandbox._info = replace(READY_VM, status=SandboxStatus.FINISHED, timing_sensitive=True, gateway_enabled=False)
        self.assertIs(await sandbox._get_channel(), channel)

    async def test_a_timing_sensitive_sandbox_without_a_gateway_uses_ssh_once_ready(self) -> None:
        sandbox = self.sandbox(status=SandboxStatus.CREATED, timing_sensitive=True, gateway_enabled=False)

        async def become_ready(deadline: float | None) -> bool:
            sandbox._info = replace(READY_VM, timing_sensitive=True, gateway_enabled=False)
            return True

        wait = mock.AsyncMock(side_effect=become_ready)
        with mock.patch.object(sandbox, "_wait_for_startup", wait):
            channel = await sandbox._get_channel()
        wait.assert_awaited_once()
        self.assertIs(type(channel), SSHChannel)
        self.assertIs(await sandbox._get_channel(), channel)

    async def test_other_sandboxes_use_ssh(self) -> None:
        for info, kind in (
            ({"gateway_enabled": False, "timing_sensitive": True}, SSHChannel),
            ({"status": SandboxStatus.FINISHED, "gateway_enabled": False, "timing_sensitive": True}, SSHChannel),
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

    @needs_grpc
    async def test_a_closed_grpc_channel_stays_grpc_after_stop(self) -> None:
        # terminate refreshes a stopped snapshot (gateway_enabled is false
        # once the sandbox is not ready) and closes the channel. The next
        # call opens a new channel of the kind chosen while it was ready.
        sandbox = self.sandbox(timing_sensitive=True, gateway_enabled=True)
        channel = await sandbox._get_channel()
        self.assertIsInstance(channel, GRPCChannel)
        sandbox._info = replace(
            READY_VM, status=SandboxStatus.FINISHED, timing_sensitive=True, gateway_enabled=False
        )
        await sandbox._close_connection()
        replacement = await sandbox._get_channel()
        self.assertIsNot(replacement, channel)
        self.assertIsInstance(replacement, GRPCChannel)

if __name__ == "__main__":
    unittest.main()
