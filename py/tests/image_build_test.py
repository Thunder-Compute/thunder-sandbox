"""How the SDK names an image by its source for a sandbox start's ``build``."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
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


if __name__ == "__main__":
    unittest.main()
