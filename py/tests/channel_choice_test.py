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
    async def test_a_ready_vm_with_the_gateway_uses_grpc(self) -> None:
        self.assertIsInstance(await self.sandbox()._get_channel(), GRPCChannel)

    async def test_other_sandboxes_use_ssh(self) -> None:
        for info, kind in (
            ({"gateway_enabled": False}, SSHChannel),
            ({"gateway_enabled": False, "vm": False, "timing_sensitive": True}, SSHChannel),
            ({"gateway_enabled": False, "vm": False}, SSHDockerChannel),
            ({"gateway_enabled": False, "vm": False, "image_id": None}, SSHHostChannel),
        ):
            with self.subTest(info=info):
                self.assertIs(type(await self.sandbox(**info)._get_channel()), kind)

    @needs_grpc
    async def test_a_choice_made_before_ready_is_replaced_once_ready(self) -> None:
        # The API reports gateway_enabled only while the sandbox is ready.
        sandbox = self.sandbox(status=SandboxStatus.CREATED, gateway_enabled=False)
        early = await sandbox._get_channel()
        self.assertIsInstance(early, SSHChannel)
        with mock.patch.object(SSHChannel, "close", mock.AsyncMock()) as close:
            sandbox._info = READY_VM
            ready = await sandbox._get_channel()
        self.assertIsInstance(ready, GRPCChannel)
        close.assert_awaited_once()
        self.assertIs(await sandbox._get_channel(), ready)

    @needs_grpc
    async def test_a_choice_made_while_ready_is_kept(self) -> None:
        sandbox = self.sandbox()
        channel = await sandbox._get_channel()
        # Stopped: the API no longer reports the gateway.
        sandbox._info = replace(READY_VM, status=SandboxStatus.FINISHED, gateway_enabled=False)
        self.assertIs(await sandbox._get_channel(), channel)


if __name__ == "__main__":
    unittest.main()
