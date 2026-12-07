"""Sandboxes from before SDK 1.0, attached to by this SDK.

Only an older SDK can create them (the API makes every start from SDK 1.0 or
newer VM-root or timing_sensitive), so these tests take ready ones made
elsewhere:

- ``TNR_LIVE_LEGACY_CONTAINER_ID``: one with an image, run as a container in
  its VM (the SSH-Docker channel).
- ``TNR_LIVE_LEGACY_IMAGELESS_ID``: one without an image, the VM itself (the
  SSH-Host channel).

A test whose variable is unset is skipped. Tests leave the sandboxes running.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

import thunder_sandbox as thunder
from thunder_sandbox.channels.ssh_docker_channel import SSHDockerChannel
from thunder_sandbox.channels.ssh_host_channel import SSHHostChannel

from .conftest import channel, read_text, sh, write_text

SHAPES = {
    "container": ("TNR_LIVE_LEGACY_CONTAINER_ID", SSHDockerChannel),
    "imageless": ("TNR_LIVE_LEGACY_IMAGELESS_ID", SSHHostChannel),
}


@pytest.fixture(params=sorted(SHAPES))
def legacy(request: pytest.FixtureRequest, client: thunder.Client) -> tuple[str, thunder.Sandbox]:
    variable, _ = SHAPES[request.param]
    sandbox_id = os.environ.get(variable)
    if not sandbox_id:
        pytest.skip(f"set {variable} to a ready sandbox made by an SDK before 1.0")
    return request.param, thunder.Sandbox.from_id(sandbox_id, client=client)


def test_attaches_with_its_channel(legacy: tuple[str, thunder.Sandbox]) -> None:
    shape, sandbox = legacy
    info = sandbox.info
    assert info.status is thunder.SandboxStatus.READY
    assert not info.timing_sensitive and not info._gateway_enabled
    assert (info.image_id is not None) == (shape == "container")
    assert type(channel(sandbox)) is SHAPES[shape][1]


def test_exec(legacy: tuple[str, thunder.Sandbox]) -> None:
    _, sandbox = legacy
    code, out, err = sh(sandbox, "echo out; echo err >&2; exit 3")
    assert (code, out, err) == (3, "out\n", "err\n")
    code, out, _ = sh(sandbox, 'printf "%s" "$FOO"', env={"FOO": "bar baz"})
    assert (code, out) == (0, "bar baz")
    code, out, _ = sh(sandbox, "pwd", workdir="/tmp")
    assert (code, out) == (0, "/tmp\n")
    process = sandbox.exec("sleep", "60")
    process.terminate()
    assert process.exit_reason is thunder.ExitReason.TERMINATED


def test_identity(legacy: tuple[str, thunder.Sandbox]) -> None:
    shape, sandbox = legacy
    code, out, _ = sh(sandbox, "id -un")
    print(f"{shape}: default user {out.strip()!r}")
    if shape == "imageless":
        # Commands run as the SSH user; user and group are unsupported.
        with pytest.raises(thunder.UnsupportedFeatureError):
            sandbox.exec("id", user="root")
        return
    code, out, _ = sh(sandbox, "id -u; id -g", user=1234, group=2345)
    assert (code, out) == (0, "1234\n2345\n")


def test_imageless_relative_workdir_is_from_home(legacy: tuple[str, thunder.Sandbox]) -> None:
    shape, sandbox = legacy
    if shape != "imageless":
        pytest.skip("image-less sandboxes only")
    home = sh(sandbox, "echo $HOME")[1].strip()
    sh(sandbox, "mkdir -p sdk-live-rel")
    code, out, _ = sh(sandbox, "pwd", workdir="sdk-live-rel")
    assert (code, out) == (0, f"{home}/sdk-live-rel\n")


def test_refused_fields(legacy: tuple[str, thunder.Sandbox]) -> None:
    _, sandbox = legacy
    for kwargs in ({"stdin": True}, {"timeout_sec": 5}, {"umask": 0o077}, {"grace_period_sec": 1}):
        with pytest.raises(thunder.UnsupportedFeatureError):
            sandbox.exec("true", **kwargs)  # type: ignore[call-overload]


def test_transfers(legacy: tuple[str, thunder.Sandbox], tmp_path: Path) -> None:
    shape, sandbox = legacy
    base = f"/tmp/sdk-live-{uuid.uuid4().hex[:8]}"
    write_text(sandbox, base + "/a/f.txt", "legacy")
    assert read_text(sandbox, base + "/a/f.txt") == "legacy"
    tree = tmp_path / "tree"
    (tree / "d").mkdir(parents=True)
    (tree / "d" / "x").write_text("x")
    sandbox.filesystem.upload(tree, base + "/tree").wait()
    sandbox.filesystem.download(base + "/tree", tmp_path / "back").wait()
    assert (tmp_path / "back" / "d" / "x").read_text() == "x"
    with pytest.raises(thunder.UnsupportedFeatureError):
        sandbox.filesystem.upload(tree, base + "/owned", user="nobody").wait()
    _, out, _ = sh(sandbox, f"stat -c '%U' {base}/a/f.txt")
    print(f"{shape}: uploads owned by {out.strip()}")


def test_network_policy_reads(legacy: tuple[str, thunder.Sandbox]) -> None:
    _, sandbox = legacy
    assert isinstance(sandbox.network.policy, thunder.NetworkPolicy)
