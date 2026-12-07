"""What the SDK sends to build or import an image, and what it accepts back."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import thunder_sandbox as thunder
from thunder_sandbox._common.config import ClientConfig, ThunderPaths
from thunder_sandbox._version import __version__

READY = {
    "id": "img-1",
    "state": "READY",
    "managed_reference": "registry.example/img@sha256:" + "a" * 64,
    "managed_digest": "sha256:" + "a" * 64,
}


class ImageBuildTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.home = tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        environment = mock.patch.dict(os.environ, {"TNR_WORKSPACE": ""})
        environment.start()
        self.addCleanup(environment.stop)
        paths = ThunderPaths(Path(self.home.name))
        self.client = thunder.Client(
            ClientConfig(api_url="https://api.invalid", api_token="token", paths=paths)
        )
        self.requests: list[tuple[str, str, Any]] = []

    def answer(self, mode: str | None) -> None:
        response = dict(READY, **({"mode": mode} if mode else {}))

        async def request(method: str, path: str, body: object = None, **_: object) -> Any:
            self.requests.append((method, path, body))
            return response

        patch = mock.patch.object(self.client, "_request", side_effect=request)
        patch.start()
        self.addCleanup(patch.stop)

    async def test_registry_build_sends_the_sdk_version_and_no_mode(self) -> None:
        self.answer("vm")
        resolved = await self.client._resolve_image(thunder.Image.from_registry("python:3.12"))
        self.assertTrue(resolved.vm)
        method, path, body = self.requests[0]
        self.assertEqual((method, path), ("POST", "/sandbox-images/from-registry"))
        self.assertEqual(body["sdkVersion"], __version__)
        self.assertNotIn("mode", body)
        self.assertNotIn("vm", body)
        self.assertNotIn("timing_sensitive", body)

    async def test_snapshot_reads_its_id_as_an_image(self) -> None:
        self.answer("vm")
        resolved = await self.client._resolve_image(thunder.Image.from_snapshot("snap-abc"))
        self.assertTrue(resolved.vm)
        self.assertEqual(self.requests, [("GET", "/sandbox-images/snap-abc", None)])

    async def test_snapshot_id_is_encoded_into_the_path(self) -> None:
        self.answer("vm")
        await self.client._resolve_image(thunder.Image.from_snapshot("snap-a?b#c"))
        self.assertEqual(self.requests, [("GET", "/sandbox-images/snap-a%3Fb%23c", None)])

    async def test_snapshot_is_not_checked_against_timing_sensitive(self) -> None:
        # Whether a snapshot restores as the sandbox asks is the API's call:
        # either form of snapshot image resolves for either kind of sandbox.
        for mode, timing_sensitive in (("vm", True), (None, False), (None, True), ("vm", False)):
            with self.subTest(mode=mode, timing_sensitive=timing_sensitive):
                self.requests.clear()
                self.answer(mode)
                await self.client._resolve_image(
                    thunder.Image.from_snapshot("snap-abc"), timing_sensitive=timing_sensitive
                )
                self.assertEqual(self.requests, [("GET", "/sandbox-images/snap-abc", None)])

    async def test_timing_sensitive_build_asks_for_the_container_image(self) -> None:
        self.answer(None)
        resolved = await self.client._resolve_image(
            thunder.Image.from_registry("python:3.12"), timing_sensitive=True
        )
        self.assertFalse(resolved.vm)
        body = self.requests[0][2]
        self.assertIs(body["timing_sensitive"], True)
        self.assertNotIn("mode", body)

    async def test_dockerfile_build_sends_the_sdk_version_and_no_mode(self) -> None:
        self.answer("vm")
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "Dockerfile").write_text("FROM scratch\n")
            await self.client._resolve_image(thunder.Image.from_dockerfile(directory))
        method, path, body = self.requests[0]
        self.assertEqual((method, path), ("POST", "/sandbox-images/from-dockerfile"))
        self.assertEqual(body["sdkVersion"], __version__)
        self.assertNotIn("mode", body)

    async def test_gated_vm_is_not_a_build_feature(self) -> None:
        self.answer("vm")
        await self.client._resolve_image(
            thunder.Image.from_registry("python:3.12"),
            _gated_features={"vm": {}, "nydusV3": True},
        )
        body = self.requests[0][2]
        self.assertEqual(body["gatedFeatures"], {"nydusV3": True})

    async def test_a_container_image_for_a_vm_sandbox_is_refused(self) -> None:
        # What an API does with an SDK version it takes for one before 1.0.0.
        self.answer(None)
        with self.assertRaisesRegex(thunder.ConnectionError, "older than 1.0.0"):
            await self.client._resolve_image(thunder.Image.from_registry("python:3.12"))

    async def test_a_vm_image_for_a_timing_sensitive_sandbox_is_refused(self) -> None:
        self.answer("vm")
        with self.assertRaisesRegex(thunder.ConnectionError, "timing-sensitive"):
            await self.client._resolve_image(
                thunder.Image.from_registry("python:3.12"), timing_sensitive=True
            )


if __name__ == "__main__":
    unittest.main()
