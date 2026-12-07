"""Live tests against a real Thunder API.

Run with ``TNR_LIVE=1`` plus ``TNR_API_TOKEN`` (and ``TNR_API_URL`` for a
non-default API). Every test that needs a sandbox runs once per mode this SDK
can create:

- ``vm``: the image booted as the whole VM, as root (the gRPC channel).
- ``ts``: ``timing_sensitive``, the image as a gVisor container (also the
  gRPC channel).

Sandboxes from before SDK 1.0 (a container in a VM, or the VM itself without
an image) can only be made by an older SDK, so ``legacy_test.py`` attaches to
ones made elsewhere, named by ``TNR_LIVE_LEGACY_CONTAINER_ID`` and
``TNR_LIVE_LEGACY_IMAGELESS_ID``.

Sandboxes are named ``sdk-live-*``, CPU-only unless a test needs a GPU, and
short-lived, so a crashed run leaves nothing running for long.
``TNR_LIVE_MODES=vm`` (or ``ts``) runs one mode only.

A request a channel's support table refuses must raise
``UnsupportedFeatureError`` before reaching the sandbox: tests that use such
a field check that refusal on channels that don't support it, and the
behaviour on channels that do.
"""

from __future__ import annotations

import os
import tempfile
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

import thunder_sandbox as thunder
from thunder_sandbox.channels.channel import SUPPORTED
from thunder_sandbox.channels.grpc_channel import GRPCChannel

LIVE = os.environ.get("TNR_LIVE") == "1"
# TNR_LIVE_MODES=vm (or ts) runs one mode only.
MODES = tuple(os.environ.get("TNR_LIVE_MODES", "vm,ts").split(","))
# Debian-based, so it boots as a VM too.
BASE_IMAGE = "python:3.12-slim"
NAME_PREFIX = "sdk-live-"
DEFAULT_TTL = 1800


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if LIVE:
        return
    skip = pytest.mark.skip(reason="live test: set TNR_LIVE=1 and TNR_API_TOKEN")
    for item in items:
        if "tests/live/" in str(item.fspath).replace(os.sep, "/"):
            item.add_marker(skip)


# TNR_LIVE_REQUIRE_GRPC=1: every channel made for a ready sandbox this SDK
# created (a recorded image command: SDK 1.0 or later) must be the gRPC
# channel, and grpc_channels counts them, so a run proves it used gRPC.
REQUIRE_GRPC = os.environ.get("TNR_LIVE_REQUIRE_GRPC") == "1"
grpc_channels = 0


@pytest.fixture(scope="session", autouse=True)
def _require_grpc() -> Iterator[None]:
    if not REQUIRE_GRPC:
        yield
        return
    original = thunder.Sandbox._get_channel

    async def strict(self: thunder.Sandbox):  # type: ignore[no-untyped-def]
        global grpc_channels
        before = self._channel
        channel = await original(self)
        info = self._info
        expects_grpc = info.restart is not None
        if expects_grpc and info.status is thunder.SandboxStatus.READY:
            assert isinstance(channel, GRPCChannel), (
                f"{info.id}: a ready gRPC sandbox got {type(channel).__name__} "
                f"(_gateway_enabled={info._gateway_enabled})"
            )
            if channel is not before:
                grpc_channels += 1
        return channel

    thunder.Sandbox._get_channel = strict  # type: ignore[method-assign]
    try:
        yield
    finally:
        thunder.Sandbox._get_channel = original  # type: ignore[method-assign]
        print(f"\ngRPC channels made: {grpc_channels}")


def unique_name(label: str) -> str:
    return f"{NAME_PREFIX}{label}-{uuid.uuid4().hex[:8]}"


@pytest.fixture(scope="session")
def client() -> Iterator[thunder.Client]:
    with thunder.Client() as c:
        yield c


SandboxFactory = Callable[..., thunder.Sandbox]


@pytest.fixture
def make_sandbox(client: thunder.Client) -> Iterator[SandboxFactory]:
    """Create sandboxes that are terminated when the test ends."""
    created: list[thunder.Sandbox] = []

    def make(mode: str = "vm", *, wait: bool = True, label: str = "t", **kwargs: object) -> thunder.Sandbox:
        kwargs.setdefault("image", thunder.Image.from_registry(BASE_IMAGE))
        kwargs.setdefault("timeout_sec", DEFAULT_TTL)
        kwargs.setdefault("name", unique_name(f"{mode}-{label}"))
        sandbox = thunder.Sandbox.create(
            timing_sensitive=(mode == "ts"), client=client, **kwargs  # type: ignore[arg-type]
        )
        created.append(sandbox)
        if wait:
            sandbox.wait_until_ready()
        return sandbox

    yield make
    for sandbox in created:
        try:
            sandbox.terminate()
        except Exception as exc:  # noqa: BLE001 - best effort cleanup
            print(f"cleanup of {sandbox.id} failed: {exc!r}")


_shared: dict[str, thunder.Sandbox] = {}


@pytest.fixture(scope="session")
def shared_sandboxes(client: thunder.Client) -> Iterator[dict[str, thunder.Sandbox]]:
    yield _shared
    for sandbox in _shared.values():
        try:
            sandbox.terminate()
        except Exception as exc:  # noqa: BLE001
            print(f"cleanup of {sandbox.id} failed: {exc!r}")


@pytest.fixture(params=MODES)
def mode(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
def sandbox(mode: str, client: thunder.Client, shared_sandboxes: dict[str, thunder.Sandbox]) -> thunder.Sandbox:
    """One ready sandbox per mode, shared by every test in the session. Tests
    using it must not break it (no network changes, no terminate)."""
    existing = shared_sandboxes.get(mode)
    if existing is None:
        existing = thunder.Sandbox.create(
            image=thunder.Image.from_registry(BASE_IMAGE),
            timing_sensitive=(mode == "ts"),
            timeout_sec=DEFAULT_TTL * 2,
            name=unique_name(f"{mode}-shared"),
            client=client,
        )
        shared_sandboxes[mode] = existing
        existing.wait_until_ready()
    return existing


def sh(sandbox: thunder.Sandbox, script: str, **kwargs: object) -> tuple[int, str, str]:
    """Run ``script`` with sh; return (exit code, stdout, stderr)."""
    process = sandbox.exec("sh", "-c", script, **kwargs)  # type: ignore[call-overload]
    out = process.stdout.read()
    err = process.stderr.read()
    return process.wait(), out, err


def channel(sandbox: thunder.Sandbox):  # type: ignore[no-untyped-def]
    """The sandbox's execution channel, made by a first call if need be."""
    sandbox.exec("true").wait()
    assert sandbox._channel is not None
    return sandbox._channel


def supports(sandbox: thunder.Sandbox, field: str, table: str = "exec") -> bool:
    """Whether the sandbox's channel honours any value of ``field`` in its
    ``exec``, ``upload`` or ``download`` support table."""
    return getattr(type(channel(sandbox)), f"{table}_support")[field] is SUPPORTED


def write_text(sandbox: thunder.Sandbox, path: str, text: str) -> None:
    """Put ``text`` at ``path`` through an upload, as the channel's default owner."""
    with tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "file"
        local.write_text(text)
        sandbox.filesystem.upload(local, path).wait()


def read_text(sandbox: thunder.Sandbox, path: str) -> str:
    """Read ``path`` through a download."""
    with tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "file"
        sandbox.filesystem.download(path, local).wait()
        return local.read_text()


def exists(sandbox: thunder.Sandbox, path: str) -> bool:
    return sh(sandbox, f"test -e '{path}' || test -L '{path}'")[0] == 0


def stat(sandbox: thunder.Sandbox, path: str) -> tuple[str, int, int, int, int]:
    """(type, size, mode, uid, gid) of ``path``, from the sandbox's stat."""
    code, out, err = sh(sandbox, f"stat -c '%F|%s|%a|%u|%g' '{path}'")
    assert code == 0, err
    kind, size, mode, uid, gid = out.strip().split("|")
    return kind, int(size), int(mode, 8), int(uid), int(gid)
