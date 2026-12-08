"""The public API and the channel spec share names, defaults and units."""

from __future__ import annotations

import dataclasses
import inspect
import unittest

import thunder_sandbox as thunder
from thunder_sandbox.channels import field_default, optional_fields
from thunder_sandbox.channels.spec import DownloadRequest, ExecRequest, UploadRequest

# Public-only arguments, which no channel sees.
PUBLIC_ONLY = {
    "exec": {"self", "args", "text"},
    "upload": {"self", "local_path", "remote_path"},
    "download": {"self", "remote_path", "local_path"},
}


class SpecParityTest(unittest.TestCase):
    def check(self, method: object, request_type: type, public_only: set[str]) -> None:
        parameters = inspect.signature(method).parameters  # type: ignore[arg-type]
        public = {name: p for name, p in parameters.items() if name not in public_only}
        fields = {path.rsplit(".", 1)[-1]: path for path in optional_fields(request_type)}
        self.assertEqual(set(public), set(fields), "public arguments and spec fields differ")
        for name, parameter in public.items():
            with self.subTest(argument=name):
                self.assertIs(parameter.kind, inspect.Parameter.KEYWORD_ONLY)
                default = field_default(request_type, fields[name])
                if default == {} and parameter.default is None:
                    continue  # no mutable default in a signature: None means empty
                self.assertEqual(parameter.default, default)

    def test_exec(self) -> None:
        self.check(thunder.Sandbox.exec, ExecRequest, PUBLIC_ONLY["exec"])

    def test_upload(self) -> None:
        self.check(thunder.Filesystem.upload, UploadRequest, PUBLIC_ONLY["upload"])
        self.check(thunder.Filesystem.start_upload, UploadRequest, PUBLIC_ONLY["upload"])

    def test_download(self) -> None:
        self.check(thunder.Filesystem.download, DownloadRequest, PUBLIC_ONLY["download"])
        self.check(thunder.Filesystem.start_download, DownloadRequest, PUBLIC_ONLY["download"])

    def test_create(self) -> None:
        parameters = inspect.signature(thunder.Sandbox.create).parameters
        self.assertTrue(all(p.kind is inspect.Parameter.KEYWORD_ONLY for p in parameters.values()))
        self.assertEqual(
            {name: p.default for name, p in parameters.items()},
            {
                "image": None, "entrypoint": None, "cmd": None, "workdir": None,
                "restart": thunder.RestartPolicy.NO, "name": None, "env": None, "timeout_sec": 300, "cpu": 4,
                "memory_gib": 32, "storage_gib": 50, "gpu_type": thunder.GPUType.NONE,
                "gpu_count": 0, "timing_sensitive": False, "queue": False, "region": None,
                "block_network": False, "outbound_cidr_allowlist": None,
                "outbound_domain_allowlist": None, "workspace": None, "client": None,
                "_gated_features": None,
            },
        )

    def test_every_time_value_is_in_seconds(self) -> None:
        for request_type in (ExecRequest, UploadRequest, DownloadRequest):
            for path in optional_fields(request_type):
                name = path.rsplit(".", 1)[-1]
                if "timeout" in name or "grace" in name:
                    self.assertTrue(name.endswith("_sec"), path)
        for field in dataclasses.fields(ExecRequest):
            self.assertFalse(field.name.endswith("_ms"), field.name)


class ImageTest(unittest.TestCase):
    """``Image`` is a recipe: only its constructors are public."""

    def test_only_the_recipe_is_public(self) -> None:
        self.assertFalse(hasattr(thunder, "ResolvedImage"))
        self.assertFalse(hasattr(thunder.Client, "resolve_image"))
        self.assertFalse(hasattr(thunder.Client, "resolve_image_async"))
        public = {name for name in vars(thunder.Image) if not name.startswith("_")}
        self.assertEqual(public, {"from_registry", "from_dockerfile", "from_snapshot"})

    def test_equality_is_the_recipe(self) -> None:
        url = "ghcr.io/org/app"
        plain = thunder.Image.from_registry(url)
        signed = thunder.Image.from_registry(url, "user", "secret", display_name="App")
        self.assertEqual(plain, signed)
        self.assertEqual(hash(plain), hash(signed))
        self.assertNotEqual(plain, thunder.Image.from_registry(url + ":v2"))

    def test_dockerfile_equality_ignores_credentials(self) -> None:
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "Dockerfile").write_text("FROM scratch\n")
            plain = thunder.Image.from_dockerfile(directory)
            signed = thunder.Image.from_dockerfile(
                directory,
                "Env",
                registry_host="ghcr.io",
                registry_username="user",
                registry_password="secret",
            )
            self.assertEqual(plain, signed)
            self.assertEqual(hash(plain), hash(signed))
            self.assertNotEqual(plain, thunder.Image.from_registry(directory))

    def test_repr_hides_credentials(self) -> None:
        image = thunder.Image.from_registry("ghcr.io/org/app", "user", "secret")
        self.assertNotIn("secret", repr(image))
        self.assertNotIn("user", repr(image))


if __name__ == "__main__":
    unittest.main()
