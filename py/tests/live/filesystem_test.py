"""sandbox.filesystem (upload and download), in both modes.

Checks the transfer rules in ``thunder_sandbox.channels.spec``; what landed is
read with the sandbox's own ``stat`` and ``ls``.
"""

from __future__ import annotations

import hashlib
import os
import uuid
from pathlib import Path

import pytest

import thunder_sandbox as thunder

from .conftest import channel, exists, read_text, sh, stat, supports, write_text


def _dir() -> str:
    return f"/tmp/fs-{uuid.uuid4().hex[:8]}"


def _names(sandbox: thunder.Sandbox, path: str) -> list[str]:
    code, out, err = sh(sandbox, f"ls -A '{path}'")
    assert code == 0, err
    return sorted(out.split())


def test_upload_download_file(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    local = tmp_path / "data.bin"
    payload = os.urandom(3 * 1024 * 1024 + 17)
    local.write_bytes(payload)
    os.chmod(local, 0o750)
    remote = _dir() + "/nested/data.bin"  # missing parents are created
    sandbox.filesystem.upload(local, remote).wait()
    kind, size, mode, uid, gid = stat(sandbox, remote)
    # The full mode is kept; root owns it by default.
    assert (kind, size, mode, uid, gid) == ("regular file", len(payload), 0o750, 0, 0)
    assert stat(sandbox, remote.rsplit("/", 1)[0])[2] == 0o755
    back = tmp_path / "back.bin"
    sandbox.filesystem.download(remote, back).wait()
    assert back.read_bytes() == payload


def test_upload_into_existing_directory(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    (tmp_path / "f.txt").write_text("x")
    remote = _dir()
    sh(sandbox, f"mkdir -p {remote}")
    sandbox.filesystem.upload(tmp_path / "f.txt", remote).wait()  # goes inside, under its own name
    assert read_text(sandbox, remote + "/f.txt") == "x"


def test_upload_directory_tree(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    tree = tmp_path / "tree"
    (tree / "a" / "b").mkdir(parents=True)
    (tree / "a" / "b" / "c.txt").write_text("deep")
    (tree / "top.txt").write_text("top")
    (tree / ".hidden").write_text("h")
    (tree / "empty").mkdir()
    (tree / "link").symlink_to("top.txt")
    remote = _dir()
    sandbox.filesystem.upload(tree, remote).wait()  # remote doesn't exist: becomes it
    assert _names(sandbox, remote) == [".hidden", "a", "empty", "link", "top.txt"]
    assert stat(sandbox, remote + "/link")[0] == "symbolic link"  # links are copied as links
    assert read_text(sandbox, remote + "/a/b/c.txt") == "deep"

    # Into an existing directory, contents_only merges: added or replaced,
    # the rest kept.
    sh(sandbox, f"echo keep > {remote}/kept.txt")
    (tree / "top.txt").write_text("top2")
    sandbox.filesystem.upload(tree, remote, contents_only=True).wait()
    assert _names(sandbox, remote) == [".hidden", "a", "empty", "kept.txt", "link", "top.txt"]
    assert read_text(sandbox, remote + "/top.txt") == "top2"
    # A local path ending in /. means the same.
    other = _dir()
    sandbox.filesystem.upload(f"{tree}/.", other).wait()
    assert _names(sandbox, other) == [".hidden", "a", "empty", "link", "top.txt"]

    out = tmp_path / "out"
    sandbox.filesystem.download(remote, out).wait()
    assert (out / "a" / "b" / "c.txt").read_text() == "deep"
    assert (out / "empty").is_dir()
    assert not (out / "link").is_symlink() and (out / "link").read_text() == "top2"  # followed

    contents = tmp_path / "contents"
    contents.mkdir()
    sandbox.filesystem.download(remote + "/.", contents).wait()
    assert sorted(p.name for p in contents.iterdir()) == [".hidden", "a", "empty", "kept.txt", "link", "top.txt"]


def test_upload_owner(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    (tmp_path / "f").write_text("x")
    remote = _dir() + "/made/by/upload/f"
    if not supports(sandbox, "user", "upload"):
        with pytest.raises(thunder.UnsupportedFeatureError):
            sandbox.filesystem.upload(tmp_path / "f", remote, user="nobody").wait()
        assert not exists(sandbox, remote)
        return
    sandbox.filesystem.upload(tmp_path / "f", remote, user="nobody").wait()
    _, _, _, uid, gid = stat(sandbox, remote)
    assert uid == 65534
    print(f"user=nobody alone: gid {gid}")
    # Missing parents belong to whoever writes there.
    assert stat(sandbox, remote.rsplit("/", 1)[0])[3] == 65534
    sandbox.filesystem.upload(tmp_path / "f", remote + "2", user=1234, group=2345).wait()
    assert stat(sandbox, remote + "2")[3:] == (1234, 2345)


def test_upload_unknown_owner(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    if not supports(sandbox, "user", "upload"):
        pytest.skip("upload owners are unsupported on this channel")
    (tmp_path / "f").write_text("x")
    remote = _dir() + "/f"
    with pytest.raises(thunder.ThunderError) as error:
        sandbox.filesystem.upload(tmp_path / "f", remote, user="no-such-user-xyz").wait()
    print(type(error.value).__name__, error.value)
    assert not exists(sandbox, remote)  # nothing published, no parent made
    assert not exists(sandbox, remote.rsplit("/", 1)[0])


def test_directory_and_file_conflict(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    """A directory never replaces a non-directory, and nothing changes."""
    base = _dir()
    write_text(sandbox, base + "/thing", "a file")
    tree = tmp_path / "thing"
    tree.mkdir()
    (tree / "x").write_text("x")
    with pytest.raises(thunder.ThunderError) as error:
        sandbox.filesystem.upload(tree, base + "/thing").wait()
    print(type(error.value).__name__, error.value)
    assert read_text(sandbox, base + "/thing") == "a file"


def test_relative_remote_starts_at_root(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    (tmp_path / "f").write_text("rel")
    name = f"tmp/fs-rel-{uuid.uuid4().hex[:8]}"
    sandbox.filesystem.upload(tmp_path / "f", name).wait()
    assert read_text(sandbox, "/" + name) == "rel"
    sandbox.filesystem.download(name, tmp_path / "g").wait()
    assert (tmp_path / "g").read_text() == "rel"


def test_download_missing(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    with pytest.raises(thunder.ThunderError) as error:
        sandbox.filesystem.download("/no/such/path", tmp_path / "x").wait()
    print(type(error.value).__name__, error.value)
    # gRPC reports the missing path as such; the SSH channels only see tar fail.
    expected = thunder.NotFoundError if channel(sandbox).name == "grpc" else thunder.SandboxFailedError
    assert isinstance(error.value, expected), error.value
    assert not (tmp_path / "x").exists()


def test_upload_missing_local(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    with pytest.raises((thunder.ThunderError, OSError)):
        sandbox.filesystem.upload(tmp_path / "missing", "/tmp/x").wait()


def test_large_file(sandbox: thunder.Sandbox, tmp_path: Path) -> None:
    local = tmp_path / "big"
    local.write_bytes(os.urandom(64 << 20))
    remote = _dir() + "/big"
    sandbox.filesystem.upload(local, remote, timeout_sec=600).wait()
    _, out, _ = sh(sandbox, f"sha256sum {remote}")
    assert out.split()[0] == hashlib.sha256(local.read_bytes()).hexdigest()
    back = tmp_path / "big.back"
    sandbox.filesystem.download(remote, back, timeout_sec=600).wait()
    assert back.read_bytes() == local.read_bytes()
