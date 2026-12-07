"""``sandbox.network.ssh_credential`` and the ``thunder_sandbox.tunnel`` proxy:
files OpenSSH can use, written even where the cache is not, and a relay
between stdin, stdout and a tunnel."""

from __future__ import annotations

import io
import os
import shutil
import stat
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest import mock

import asyncssh

import thunder_sandbox as thunder
from thunder_sandbox import _credentials, tunnel
from thunder_sandbox._common.config import ThunderPaths
from thunder_sandbox._common.types import (
    MAIN_WORKSPACE_ID,
    NetworkPolicy,
    InternetAccess,
    Resources,
    SandboxInfo,
    SandboxStatus,
    _SSHEndpoint,
)
from thunder_sandbox._credentials import CredentialStore
from thunder_sandbox.channels.grpc_channel import GRPCChannel
from thunder_sandbox.channels.ssh_channel import SSHChannel
from thunder_sandbox.channels.ssh_docker_channel import SSHDockerChannel
from thunder_sandbox.channels.ssh_host_channel import SSHHostChannel

from .credentials_test import FakeClient


class WriteFilesTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.paths = ThunderPaths(self.root)

    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    async def test_the_files_are_a_private_usable_pair(self) -> None:
        store = CredentialStore(self.paths)
        key, certificate, expires_at = await store.write_files(FakeClient())  # type: ignore[arg-type]
        self.assertEqual((key, certificate), (_credentials.key_path(self.paths),
                                              _credentials.certificate_path(self.paths, MAIN_WORKSPACE_ID)))
        for path in (key, certificate):
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        asyncssh.load_keypairs([(asyncssh.import_private_key(key.read_bytes()),
                                 asyncssh.import_certificate(certificate.read_bytes()))])
        self.assertGreater(expires_at, datetime.now(timezone.utc).timestamp() + 11 * 3600)

    async def test_they_are_written_though_the_cache_was_not(self) -> None:
        # A credential first held only in memory (the cache couldn't be
        # written then) is written now.
        store = CredentialStore(self.paths)
        client = FakeClient()
        with mock.patch.object(_credentials, "_write_private", side_effect=PermissionError):
            await store.ensure(client)  # type: ignore[arg-type]
        self.assertFalse(_credentials.key_path(self.paths).exists())
        key, certificate, _ = await store.write_files(client)  # type: ignore[arg-type]
        self.assertTrue(key.is_file() and certificate.is_file())
        self.assertEqual(len(client.requests), 1)

    async def test_a_usable_pair_already_written_is_kept(self) -> None:
        client = FakeClient()
        key, certificate, _ = await CredentialStore(self.paths).write_files(client)  # type: ignore[arg-type]
        written = certificate.read_bytes()
        await CredentialStore(self.paths).write_files(client)  # type: ignore[arg-type]
        self.assertEqual(certificate.read_bytes(), written)
        self.assertEqual(len(client.requests), 1)

    async def test_another_workspace_has_its_own_certificate(self) -> None:
        store = CredentialStore(self.paths, workspace_id="ws-1")
        key, certificate, _ = await store.write_files(FakeClient())  # type: ignore[arg-type]
        self.assertEqual(key, _credentials.key_path(self.paths))
        self.assertNotEqual(certificate, _credentials.certificate_path(self.paths, MAIN_WORKSPACE_ID))
        self.assertTrue(certificate.is_file())

    async def test_files_that_cant_be_written_raise(self) -> None:
        with mock.patch.object(_credentials, "_write_private", side_effect=PermissionError):
            with self.assertRaises(PermissionError):
                await CredentialStore(self.paths).write_files(FakeClient())  # type: ignore[arg-type]


CREATED = datetime(2026, 12, 4, tzinfo=timezone.utc)


def info(**fields: Any) -> SandboxInfo:
    return SandboxInfo(
        id="sbx-1",
        name="one",
        status=SandboxStatus.READY,
        resources=Resources(4, 32, 50),
        network_policy=NetworkPolicy(InternetAccess.OPEN),
        created_at=CREATED,
        **fields,
    )


class SSHCredentialTest(unittest.IsolatedAsyncioTestCase):
    def sandbox(self, channel_type: Any, **fields: Any) -> tuple[thunder.Sandbox, Any]:
        client = mock.Mock()
        store = client._credentials_for.return_value
        store.write_files = mock.AsyncMock(return_value=(Path("/k"), Path("/c"), 1_800_000_000.0))
        sandbox = thunder.Sandbox(client, info(**fields))
        channel = channel_type(client, lambda: sandbox.info)
        sandbox._get_channel = mock.AsyncMock(return_value=channel)  # type: ignore[method-assign]
        return sandbox, client

    async def test_a_vm_root_sandbox_gets_the_files_and_its_login(self) -> None:
        sandbox, client = self.sandbox(
            GRPCChannel, workspace_id="ws-1", _ssh=_SSHEndpoint("h", 22, "admin")
        )
        credential = await sandbox.network.ssh_credential_async()
        self.assertEqual(credential, thunder.SSHCredential(
            Path("/k"), Path("/c"), "admin", datetime.fromtimestamp(1_800_000_000, timezone.utc)
        ))
        client._credentials_for.assert_called_once_with("ws-1")

    async def test_without_an_endpoint_the_login_is_root(self) -> None:
        sandbox, _ = self.sandbox(GRPCChannel)
        self.assertEqual((await sandbox.network.ssh_credential_async()).user, "root")

    async def test_other_sandboxes_cant_be_reached_so(self) -> None:
        for channel_type in (SSHChannel, SSHDockerChannel, SSHHostChannel):
            with self.subTest(channel=channel_type.name):
                sandbox, client = self.sandbox(channel_type)
                with self.assertRaises(thunder.UnsupportedFeatureError):
                    await sandbox.network.ssh_credential_async()
                client._credentials_for.assert_not_called()

    def test_info_keeps_the_endpoint_out_of_sight(self) -> None:
        described = info(_ssh=_SSHEndpoint("h", 22, "root"))
        self.assertNotIn("_ssh", repr(described))
        self.assertEqual(described, info())


class FakeTunnel:
    """Answers ``reply`` in two reads, then closes; records what it was sent."""

    def __init__(self, reply: bytes) -> None:
        self.replies = [reply[:3], reply[3:], b""]
        self.sent = bytearray()
        self.eof = False
        self.closed = False

    def read(self, n: int = -1) -> bytes:
        return self.replies.pop(0)

    def write(self, data: bytes) -> None:
        self.sent += data

    def write_eof(self) -> None:
        self.eof = True

    def close(self) -> None:
        self.closed = True


class Stdio:
    """Real file descriptors for stdin and stdout, as ssh gives a proxy."""

    def __init__(self, stdin: bytes) -> None:
        stdin_read, stdin_write = os.pipe()
        os.write(stdin_write, stdin)
        os.close(stdin_write)
        self.stdout_read, stdout_write = os.pipe()
        self.stdin = io.FileIO(stdin_read, "rb")
        self.stdout = io.FileIO(stdout_write, "wb")

    def output(self) -> bytes:
        self.stdout.close()
        with io.FileIO(self.stdout_read, "rb") as reader:
            return reader.read()


class TunnelCommandTest(unittest.TestCase):
    def run_with(self, opened: Any, stdin: bytes = b"") -> tuple[int, bytes, Any]:
        stdio = Stdio(stdin)
        sandbox = mock.Mock()
        sandbox.network.connect.side_effect = opened
        stderr = io.StringIO()
        with mock.patch.object(tunnel.Sandbox, "from_id", return_value=sandbox) as from_id, \
                mock.patch.object(tunnel.sys, "stdin", stdio.stdin), \
                mock.patch.object(tunnel.sys, "stdout", stdio.stdout), \
                mock.patch.object(tunnel.sys, "stderr", stderr):
            code = tunnel.main(["sbx-1", "22"])
        from_id.assert_called_once_with("sbx-1")
        sandbox.network.connect.assert_called_once_with(22)
        stdio.stdin.close()
        return code, stdio.output(), stderr.getvalue()

    def test_bytes_flow_both_ways_until_the_sandbox_closes(self) -> None:
        fake = FakeTunnel(b"SSH-2.0-sandbox\r\n")
        code, output, _ = self.run_with(lambda port: fake, stdin=b"SSH-2.0-client\r\n")
        self.assertEqual((code, output), (0, b"SSH-2.0-sandbox\r\n"))
        self.assertTrue(fake.closed)
        # The stdin thread may still be finishing; what it sent is a prefix.
        self.assertTrue(b"SSH-2.0-client\r\n".startswith(bytes(fake.sent)))

    def test_a_tunnel_that_cant_open_exits_1_saying_why(self) -> None:
        def refuse(port: int) -> Any:
            raise thunder.UnsupportedFeatureError("can't open tunnels")

        code, output, stderr = self.run_with(refuse)
        self.assertEqual((code, output), (1, b""))
        self.assertIn("can't open tunnels", stderr)


if __name__ == "__main__":
    unittest.main()
