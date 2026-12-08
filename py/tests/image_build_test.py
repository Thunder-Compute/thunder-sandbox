"""How the SDK names an image by its source for a sandbox start's ``build``,
and resolves a snapshot to the image a start restores."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import thunder_sandbox as thunder
from thunder_sandbox._common.config import ClientConfig, ThunderPaths


class SandboxBuildTest(unittest.IsolatedAsyncioTestCase):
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

    async def test_a_registry_image_is_named_by_its_reference(self) -> None:
        build, context = await self.client._sandbox_build(
            thunder.Image.from_registry("python:3.12")
        )
        self.assertIsNone(context)
        self.assertEqual(build, {"registry": {"reference": "python:3.12"}})

    async def test_a_dockerfile_image_is_named_by_its_context_hashes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "Dockerfile").write_text("FROM scratch\n")
            build, context = await self.client._sandbox_build(
                thunder.Image.from_dockerfile(directory)
            )
        assert context is not None
        try:
            dockerfile = build["dockerfile"]
            assert isinstance(dockerfile, dict)
            self.assertEqual(
                set(dockerfile),
                {"recipe_hash", "context_hash", "dockerfile_hash", "build_options_hash", "archive_bytes"},
            )
            self.assertEqual(dockerfile["archive_bytes"], context.archive_bytes)
            self.assertEqual(dockerfile["context_hash"], context.context_hash)
            self.assertTrue(context.archive_path.exists())
        finally:
            context.close()
        self.assertFalse(context.archive_path.exists())

    def answer(self, response: dict[str, Any]) -> list[tuple[str, str]]:
        requests: list[tuple[str, str]] = []

        async def request(method: str, path: str, **_: object) -> Any:
            requests.append((method, path))
            return response

        patch = mock.patch.object(self.client, "_request", side_effect=request)
        patch.start()
        self.addCleanup(patch.stop)
        return requests

    async def test_a_snapshot_reads_its_id_as_an_image(self) -> None:
        requests = self.answer({"id": "snap-abc", "state": "READY"})
        self.assertEqual(await self.client._resolve_snapshot("snap-abc", "main"), "snap-abc")
        self.assertEqual(requests, [("GET", "/sandbox-images/snap-abc")])

    async def test_a_snapshot_id_is_encoded_into_the_path(self) -> None:
        requests = self.answer({"id": "snap-a?b#c", "state": "READY"})
        await self.client._resolve_snapshot("snap-a?b#c", "main")
        self.assertEqual(requests, [("GET", "/sandbox-images/snap-a%3Fb%23c")])


if __name__ == "__main__":
    unittest.main()
