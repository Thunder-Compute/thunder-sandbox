"""The SSH credential cache, and the API's times it depends on."""

from __future__ import annotations

import os
import shutil
import stat
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest import mock

import asyncssh

from thunder_sandbox import _credentials
from thunder_sandbox._common.config import ThunderPaths
from thunder_sandbox._common.exceptions import AuthenticationError
from thunder_sandbox._common.timestamps import parse_time
from thunder_sandbox._common.types import MAIN_WORKSPACE_ID
from thunder_sandbox._credentials import CredentialStore

MAIN = MAIN_WORKSPACE_ID


class ParseTimeTest(unittest.TestCase):
    def test_go_times_at_any_precision(self) -> None:
        # Go writes up to nine digits, trailing zeros trimmed; Python 3.10's
        # fromisoformat takes only three or six, and no Z.
        expected = datetime(2026, 12, 2, 12, 0, 0, 123456, tzinfo=timezone.utc)
        for text in (
            "2026-12-02T12:00:00.123456789Z",
            "2026-12-02T12:00:00.1234567Z",
            "2026-12-02T12:00:00.123456Z",
            "2026-12-02T12:00:00.123456+00:00",
        ):
            with self.subTest(text=text):
                self.assertEqual(parse_time(text), expected)
        self.assertEqual(parse_time("2026-12-02T12:00:00.12Z").microsecond, 120000)
        self.assertEqual(parse_time("2026-12-02T12:00:00Z").microsecond, 0)

    def test_offsets_are_kept_and_none_is_utc(self) -> None:
        self.assertEqual(parse_time("2026-12-02T17:30:00.5+05:30"),
                         datetime(2026, 12, 2, 12, 0, 0, 500000, tzinfo=timezone.utc))
        self.assertEqual(parse_time("2026-12-02T12:00:00").tzinfo, timezone.utc)

    def test_anything_else_is_a_value_error(self) -> None:
        for text in ("", "soon", "2026-13-02T12:00:00Z", "2026-12-02T12:00:00.Z"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                parse_time(text)


AUTHORITY = asyncssh.generate_private_key("ssh-ed25519")


def certificate_for(key: asyncssh.SSHKey) -> str:
    certificate = AUTHORITY.generate_user_certificate(key, "test", principals=["p"])
    return certificate.export_certificate().decode().strip()


class FakeClient:
    """Signs whatever key it is sent, as Thunder does."""

    def __init__(self, *, expires_in: timedelta = timedelta(hours=12),
                 failures: list[Exception] | None = None) -> None:
        self.expires_in = expires_in
        self.failures = list(failures or [])
        self.requests: list[dict[str, Any]] = []

    async def _request(self, method: str, path: str, body: dict[str, Any]) -> dict[str, Any]:
        assert (method, path) == ("POST", "/sandboxes/ssh-certificate")
        self.requests.append(body)
        if self.failures:
            raise self.failures.pop(0)
        key = asyncssh.import_public_key(body["ssh_public_key"])
        expires = datetime.now(timezone.utc) + self.expires_in
        # As Go writes it: nanoseconds and Z.
        return {
            "ssh_certificate": certificate_for(key),
            "expires_at": expires.strftime("%Y-%m-%dT%H:%M:%S.%f") + "789Z",
        }


class CredentialStoreTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.paths = ThunderPaths(self.root)

    def store(self) -> CredentialStore:
        return CredentialStore(self.paths)

    async def test_a_cached_credential_is_reused_across_processes(self) -> None:
        client = FakeClient()
        first = await self.store().ensure(client)  # type: ignore[arg-type]
        self.assertGreater(first.expires_at, time.time() + 11 * 3600)
        again = await self.store().ensure(client)  # type: ignore[arg-type]
        self.assertEqual(len(client.requests), 1)
        self.assertEqual(again.key.export_public_key(), first.key.export_public_key())

    async def test_a_certificate_over_another_key_is_reissued_for_the_cached_key(self) -> None:
        # One process's key beside another's certificate: AsyncSSH refuses the
        # pair before connecting, so no sandbox ever refuses it.
        client = FakeClient()
        await self.store().ensure(client)  # type: ignore[arg-type]
        other = asyncssh.generate_private_key("ssh-ed25519")
        _credentials.certificate_path(self.paths, MAIN).write_text(certificate_for(other) + "\n")
        credential = await self.store().ensure(client)  # type: ignore[arg-type]
        self.assertEqual(len(client.requests), 2)
        asyncssh.load_keypairs([(credential.key, credential.certificate)])
        cached = _credentials.key_path(self.paths).read_bytes()
        self.assertEqual(asyncssh.import_private_key(cached).export_public_key(),
                         credential.key.export_public_key())
        # And the cache now holds the matching pair.
        await self.store().ensure(client)  # type: ignore[arg-type]
        self.assertEqual(len(client.requests), 2)

    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    async def test_cache_files_are_private_and_complete(self) -> None:
        _credentials.key_directory(self.paths).mkdir(mode=0o755)
        _credentials.key_directory(self.paths).chmod(0o755)
        await self.store().ensure(FakeClient())  # type: ignore[arg-type]
        self.assertEqual(stat.S_IMODE(_credentials.key_directory(self.paths).stat().st_mode), 0o700)
        for path in (_credentials.key_path(self.paths), _credentials.certificate_path(self.paths, MAIN), _credentials.certificate_meta_path(self.paths, MAIN)):
            with self.subTest(path=path.name):
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(sorted(p.name for p in _credentials.key_directory(self.paths).iterdir()),
                         ["id_ed25519", "id_ed25519-cert.json", "id_ed25519-cert.pub"])

    async def test_an_unwritable_home_still_connects(self) -> None:
        with mock.patch.object(_credentials, "_write_private", side_effect=PermissionError):
            credential = await self.store().ensure(FakeClient())  # type: ignore[arg-type]
        self.assertTrue(credential.is_usable())

    async def test_a_viewer_is_told_developer_access_is_required(self) -> None:
        client = FakeClient(failures=[AuthenticationError("Permission denied", code="forbidden", status=403)])
        with self.assertRaisesRegex(AuthenticationError, "developer access to workspace 'main'"):
            await self.store().ensure(client)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
