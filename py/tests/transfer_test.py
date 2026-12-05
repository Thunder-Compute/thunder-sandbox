"""Transfers: the archive, the local publish step, and real end-to-end runs."""

from __future__ import annotations

import io
import os
import platform
import shutil
import socket
import stat
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from thunder_sandbox._common.exceptions import InvalidRequestError, SandboxFailedError
from thunder_sandbox.channels._ssh import SSHConnectionManager
from thunder_sandbox.channels._transfer import (
    extract_download_archive,
    nearest_existing_directory,
    publish_local,
    write_upload_archive,
)
from thunder_sandbox.channels.spec import DownloadRequest, TransferOptions, UploadRequest
from thunder_sandbox.channels.ssh_channel import SSHChannel
from thunder_sandbox.channels.ssh_docker_channel import SSHDockerChannel
from thunder_sandbox.channels.ssh_host_channel import SSHHostChannel
from tests.ssh_channel_test import LocalConnection, info

MTIME = 1_600_000_000


def mode(path: Path) -> int:
    return stat.S_IMODE(path.lstat().st_mode)


def tree(root: Path) -> Path:
    """A source with every kind of entry a transfer meets."""
    (root / "sub" / "empty").mkdir(parents=True)
    (root / "run.sh").write_text("#!/bin/sh\n")
    os.chmod(root / "run.sh", 0o4755)
    (root / "data").write_text("data")
    os.chmod(root / "data", 0o640)
    os.link(root / "data", root / "sub" / "hard")
    (root / "link").symlink_to("data")
    os.mkfifo(root / "fifo")
    os.chmod(root / "sub", 0o750)
    for path in (root / "data", root / "run.sh", root / "sub"):
        os.utime(path, (MTIME, MTIME), follow_symlinks=False)
    return root


class UploadArchiveTest(unittest.TestCase):
    def members(self, source: Path) -> dict[str, tarfile.TarInfo]:
        buffer = io.BytesIO()
        write_upload_archive(source, buffer)  # type: ignore[arg-type]
        buffer.seek(0)
        with tarfile.open(fileobj=buffer, mode="r|") as archive:
            return {member.name: member for member in archive}

    @unittest.skipUnless(os.name == "posix", "needs os.mkfifo, which only POSIX has")
    def test_keeps_modes_times_links_and_owns_everything_by_root(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            members = self.members(tree(Path(directory) / "src"))
        self.assertEqual(members["payload/run.sh"].mode, 0o4755)
        self.assertEqual(members["payload/data"].mode, 0o640)
        self.assertEqual(members["payload/sub"].mode, 0o750)
        self.assertEqual(int(members["payload/data"].mtime), MTIME)
        self.assertTrue(members["payload/link"].issym())
        self.assertEqual(members["payload/link"].linkname, "data")
        self.assertTrue(members["payload/sub/hard"].islnk())
        self.assertIn("payload/sub/empty", members)
        self.assertNotIn("payload/fifo", members)  # devices, FIFOs and sockets are left out
        for member in members.values():
            self.assertEqual((member.uid, member.gid, member.uname, member.gname), (0, 0, "", ""))

    @unittest.skipUnless(os.name == "posix", "needs os.mkfifo, which only POSIX has")
    def test_the_source_itself_is_followed_if_it_is_a_symlink(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = tree(Path(directory) / "src")
            (Path(directory) / "latest").symlink_to(source)
            members = self.members(Path(directory) / "latest")
        self.assertTrue(members["payload"].isdir())
        self.assertIn("payload/data", members)


class DownloadModesTest(unittest.TestCase):
    """Local modes are set explicitly, the same on every Python."""

    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    def test_modes(self) -> None:
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w") as archive:
            for name, kind, bits in (
                ("root", tarfile.DIRTYPE, 0o750),
                ("root/suid", tarfile.REGTYPE, 0o4755),
                ("root/shared", tarfile.REGTYPE, 0o666),
                ("root/locked", tarfile.REGTYPE, 0o000),
                ("root/private", tarfile.DIRTYPE, 0o500),
            ):
                info_ = tarfile.TarInfo(name)
                info_.type, info_.mode, info_.mtime = kind, bits, MTIME
                archive.addfile(info_, io.BytesIO(b"") if kind == tarfile.REGTYPE else None)
        buffer.seek(0)
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory)
            root = extract_download_archive(buffer, destination, single_root=True)  # type: ignore[arg-type]
            self.assertEqual(root, "root")
            base = destination / "root"
            self.assertEqual(mode(base), 0o750)
            self.assertEqual(mode(base / "suid"), 0o755)  # setuid dropped
            self.assertEqual(mode(base / "shared"), 0o666)  # kept, group and other write too
            self.assertEqual(mode(base / "locked"), 0o600)  # plus read and write for the user
            self.assertEqual(mode(base / "private"), 0o700)  # plus rwx on directories
            self.assertEqual(int((base / "shared").stat().st_mtime), MTIME)

    def test_a_symlink_in_a_download_is_refused(self) -> None:
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w") as archive:
            link = tarfile.TarInfo("root")
            link.type, link.linkname = tarfile.SYMTYPE, "/etc/passwd"
            archive.addfile(link)
        buffer.seek(0)
        with tempfile.TemporaryDirectory() as directory, self.assertRaisesRegex(
            SandboxFailedError, "symlink"
        ):
            extract_download_archive(buffer, Path(directory), single_root=True)  # type: ignore[arg-type]


class PublishLocalTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)

    def payload(self) -> Path:
        payload = self.root / "stage" / "payload"
        (payload / "sub").mkdir(parents=True)
        (payload / "new").write_text("new")
        (payload / "sub" / "file").write_text("fresh")
        os.chmod(payload / "sub", 0o750)
        os.utime(payload / "sub", (MTIME, MTIME))
        os.chmod(payload, 0o700)
        return payload

    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    def test_a_new_target_and_its_parents(self) -> None:
        target = self.root / "a" / "b" / "c"
        publish_local(self.payload(), target, contents_only=False)
        self.assertEqual((target / "sub" / "file").read_text(), "fresh")
        self.assertEqual(mode(target), 0o700)

    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    def test_merge_keeps_extra_entries_and_copies_directory_attributes(self) -> None:
        target = self.root / "target"
        (target / "sub").mkdir(parents=True)
        (target / "keep").write_text("keep")
        (target / "sub" / "file").write_text("stale")
        old_inode = (target / "sub" / "file").stat().st_ino
        publish_local(self.payload(), target, contents_only=False)
        self.assertEqual((target / "keep").read_text(), "keep")
        self.assertEqual((target / "sub" / "file").read_text(), "fresh")
        self.assertNotEqual((target / "sub" / "file").stat().st_ino, old_inode)  # renamed in
        self.assertEqual(mode(target / "sub"), 0o750)
        self.assertEqual(int((target / "sub").stat().st_mtime), MTIME)
        self.assertEqual(mode(target), 0o700)

    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    def test_contents_only_leaves_the_target_directory_alone(self) -> None:
        target = self.root / "shared"
        target.mkdir()
        os.chmod(target, 0o1777)
        publish_local(self.payload(), target, contents_only=True)
        self.assertEqual(mode(target), 0o1777)
        self.assertEqual((target / "new").read_text(), "new")

    def test_contents_only_creates_a_missing_target_like_a_parent(self) -> None:
        target = self.root / "made" / "here"
        publish_local(self.payload(), target, contents_only=True)
        self.assertEqual(mode(target), 0o777 & ~self.umask())
        self.assertEqual((target / "sub" / "file").read_text(), "fresh")

    def umask(self) -> int:
        current = os.umask(0)
        os.umask(current)
        return current

    def test_conflicts_fail_before_anything_changes(self) -> None:
        target = self.root / "target"
        target.mkdir()
        (target / "new").mkdir()  # the payload has a file here
        (target / "sub").write_text("not a directory")
        with self.assertRaisesRegex(SandboxFailedError, "cannot replace"):
            publish_local(self.payload(), target, contents_only=False)
        self.assertTrue((target / "new").is_dir())
        self.assertEqual((target / "sub").read_text(), "not a directory")
        self.assertTrue((self.root / "stage" / "payload" / "new").exists())  # untouched

    def test_a_file_over_a_file_and_over_a_symlink(self) -> None:
        payload = self.root / "stage" / "payload"
        payload.parent.mkdir()
        payload.write_text("new")
        elsewhere = self.root / "elsewhere"
        elsewhere.write_text("must not change")
        target = self.root / "target"
        target.symlink_to(elsewhere)
        publish_local(payload, target, contents_only=False)
        self.assertFalse(target.is_symlink())  # the link is replaced, not followed
        self.assertEqual(target.read_text(), "new")
        self.assertEqual(elsewhere.read_text(), "must not change")

    def test_a_contents_only_destination_is_followed_when_it_links_to_a_directory(self) -> None:
        real = self.root / "real"
        real.mkdir()
        target = self.root / "target"
        target.symlink_to(real)
        publish_local(self.payload(), target, contents_only=True)
        self.assertTrue(target.is_symlink())
        self.assertEqual((real / "new").read_text(), "new")

    def test_a_directory_replaces_a_symlink_in_the_way_without_following_it(self) -> None:
        # A download of `foo` into D lands at D/foo, which isn't the
        # destination itself: a symlink there is replaced, never written
        # through, wherever it points.
        outside = self.root / "outside"
        outside.mkdir()
        for name, points_to in (("to-dir", outside), ("to-file", self.root / "file"), ("dangling", self.root / "gone")):
            with self.subTest(name):
                (self.root / "file").write_text("must not change")
                target = self.root / name
                target.symlink_to(points_to)
                publish_local(self.payload(), target, contents_only=False)
                self.assertFalse(target.is_symlink())
                self.assertEqual((target / "sub" / "file").read_text(), "fresh")
                self.assertEqual(list(outside.iterdir()), [])
                self.assertEqual((self.root / "file").read_text(), "must not change")
                shutil.rmtree(self.root / "stage")

    def test_a_merge_replaces_a_nested_symlink_without_following_it(self) -> None:
        outside = self.root / "outside"
        outside.mkdir()
        target = self.root / "target"
        target.mkdir()
        (target / "sub").symlink_to(outside)  # the payload has a directory here
        (target / "new").symlink_to(outside / "missing")  # and a file here
        publish_local(self.payload(), target, contents_only=False)
        self.assertFalse((target / "sub").is_symlink())
        self.assertEqual((target / "sub" / "file").read_text(), "fresh")
        self.assertFalse((target / "new").is_symlink())
        self.assertEqual((target / "new").read_text(), "new")
        self.assertEqual(list(outside.iterdir()), [])

    def test_nearest_existing_directory(self) -> None:
        directory = self.root / "dir"
        directory.mkdir()
        (directory / "file").write_text("x")
        self.assertEqual(nearest_existing_directory(directory), directory)
        self.assertEqual(nearest_existing_directory(directory / "file"), directory)
        self.assertEqual(nearest_existing_directory(directory / "a" / "b"), directory)
        with self.assertRaisesRegex(SandboxFailedError, "not a directory"):
            nearest_existing_directory(directory / "file" / "below")


class UploadValidationTest(unittest.IsolatedAsyncioTestCase):
    """What's wrong with the source is refused before the sandbox is touched."""

    @unittest.skipUnless(os.name == "posix", "needs os.mkfifo, which only POSIX has")
    async def test_refusals(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            (base / "file").write_text("x")
            os.mkfifo(base / "fifo")
            (base / "sub").mkdir()
            listener = socket.socket(socket.AF_UNIX)
            socket_path = base / "s"
            try:
                listener.bind(os.fspath(socket_path))
            except OSError:
                socket_path = base / "fifo"
            cases = [
                (UploadRequest(base / "missing", "/dest"), "does not exist"),
                (UploadRequest(base / "fifo", "/dest"), "a file or a directory"),
                (UploadRequest(socket_path, "/dest"), "a file or a directory"),
                (UploadRequest(base / "file", "/dest", TransferOptions(contents_only=True)), "directory source"),
                (UploadRequest(Path("/"), "/dest"), "must name a file"),
                (UploadRequest(base / "sub" / "..", "/dest"), "must name a file"),
            ]
            for kind in (SSHChannel, SSHDockerChannel, SSHHostChannel):
                ssh = kind(mock.Mock(), info)
                ssh._session = mock.AsyncMock()  # type: ignore[method-assign]
                for request, message in cases:
                    with self.subTest(kind=kind.__name__, request=request):
                        with self.assertRaisesRegex(InvalidRequestError, message):
                            await ssh.upload(request)
                ssh._session.assert_not_awaited()  # type: ignore[attr-defined]
            listener.close()

    async def test_download_refusals(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "file"
            file.write_text("x")
            ssh = SSHChannel(mock.Mock(), info)
            ssh._session = mock.AsyncMock()  # type: ignore[method-assign]
            with self.assertRaisesRegex(InvalidRequestError, "not a directory"):
                await ssh.download(DownloadRequest("/src", file, TransferOptions(contents_only=True)))
            with self.assertRaisesRegex(InvalidRequestError, "must name"):
                await ssh.download(DownloadRequest("/", Path(directory) / "x"))
            ssh._session.assert_not_awaited()  # type: ignore[attr-defined]


GNU_TOOLS = platform.system() == "Linux" and bool(shutil.which("tar"))


# What a container sandbox's guest runs, played locally: sudo runs its
# command, and `docker exec ... CONTAINER CMD...` runs CMD here, so every
# script runs with the real BusyBox at /busybox.
_SUDO_SHIM = """#!/bin/sh
[ "$1" = --non-interactive ] && shift
exec "$@"
"""
_DOCKER_SHIM = """#!/bin/sh
[ "$1" = exec ] || { echo "docker shim: only exec" >&2; exit 99; }
shift
while :; do
    case $1 in
    --interactive|-i) shift ;;
    --user) shift 2 ;;
    *) break ;;
    esac
done
shift
exec "$@"
"""


@unittest.skipUnless(GNU_TOOLS, "needs Linux with GNU tar and stat")
class RealTransferTest(unittest.IsolatedAsyncioTestCase):
    """The real prepare, unpack and publish scripts, and the real download,
    run through SSHChannel in a local shell. Run as root, as on a VM sandbox."""

    kind: type = SSHChannel

    async def asyncSetUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.local = self.root / "local"
        self.remote = self.root / "remote"
        self.local.mkdir()
        self.remote.mkdir()
        self.channel = self.kind(mock.Mock(), lambda: info(expires_at=None))
        self.channel._manager = SSHConnectionManager(mock.AsyncMock(return_value=LocalConnection()))

    def staging_left(self, directory: Path) -> list[str]:
        return [p.name for p in directory.rglob(".thunder-transfer-*")]

    async def test_upload_a_tree_into_missing_parents(self) -> None:
        source = tree(self.local / "src")
        target = self.remote / "a" / "b" / "dst"
        result = await self.channel.upload(UploadRequest(source, os.fspath(target)))
        self.assertEqual(result.path, os.fspath(target))
        self.assertEqual(mode(target / "run.sh"), 0o4755)  # setuid kept, as docker cp keeps it
        self.assertEqual(mode(target / "data"), 0o640)
        self.assertEqual(mode(target / "sub"), 0o750)
        self.assertEqual(int((target / "data").stat().st_mtime), MTIME)
        self.assertEqual(int((target / "sub").stat().st_mtime), MTIME)
        self.assertEqual(os.readlink(target / "link"), "data")  # a link stays a link
        self.assertEqual((target / "sub" / "hard").stat().st_ino, (target / "data").stat().st_ino)
        self.assertTrue((target / "sub" / "empty").is_dir())
        self.assertFalse((target / "fifo").exists())
        self.assertEqual(mode(self.remote / "a"), 0o755)  # created parents
        if os.geteuid() == 0:
            self.assertEqual((target / "data").stat().st_uid, 0)
        self.assertEqual(self.staging_left(self.remote), [])

    async def test_upload_into_an_existing_directory_goes_inside_it(self) -> None:
        (self.local / "file").write_text("x")
        await self.channel.upload(UploadRequest(self.local / "file", os.fspath(self.remote)))
        self.assertEqual((self.remote / "file").read_text(), "x")

    async def test_upload_merges_and_replaces_by_rename(self) -> None:
        source = tree(self.local / "src")
        target = self.remote / "src"
        (target / "sub").mkdir(parents=True)
        (target / "keep").write_text("keep")
        (target / "data").write_text("old")
        old = (target / "data").stat().st_ino
        await self.channel.upload(UploadRequest(source, os.fspath(self.remote)))
        self.assertEqual((target / "keep").read_text(), "keep")
        self.assertEqual((target / "data").read_text(), "data")
        self.assertNotEqual((target / "data").stat().st_ino, old)
        self.assertEqual(mode(target / "sub"), 0o750)  # a shared directory takes the source's mode
        self.assertEqual(self.staging_left(self.remote), [])

    async def test_contents_only_upload_leaves_the_directory_alone(self) -> None:
        source = tree(self.local / "src")
        shared = self.remote / "tmp"
        shared.mkdir()
        os.chmod(shared, 0o1777)
        await self.channel.upload(
            UploadRequest(source, os.fspath(shared), TransferOptions(contents_only=True))
        )
        self.assertEqual(mode(shared), 0o1777)
        self.assertEqual((shared / "data").read_text(), "data")
        missing = self.remote / "new" / "dir"
        await self.channel.upload(
            UploadRequest(source, os.fspath(missing), TransferOptions(contents_only=True))
        )
        self.assertEqual(mode(missing), 0o755)
        self.assertEqual((missing / "sub" / "hard").read_text(), "data")

    async def test_an_upload_conflict_changes_nothing(self) -> None:
        source = tree(self.local / "src")
        target = self.remote / "src"
        target.mkdir()
        (target / "data").mkdir()  # the source has a file here
        (target / "keep").write_text("keep")
        with self.assertRaisesRegex(SandboxFailedError, "cannot replace directory"):
            await self.channel.upload(UploadRequest(source, os.fspath(self.remote)))
        self.assertEqual(sorted(p.name for p in target.iterdir()), ["data", "keep"])
        self.assertEqual(self.staging_left(self.remote), [])

    async def test_a_failed_upload_creates_no_parents(self) -> None:
        source = tree(self.local / "src")
        target = self.remote / "x" / "y"
        with mock.patch(
            "thunder_sandbox.channels._remote._write_upload_archive",
            side_effect=OSError("disk read error"),
        ), self.assertRaisesRegex(SandboxFailedError, "disk read error"):
            await self.channel.upload(UploadRequest(source, os.fspath(target)))
        self.assertFalse((self.remote / "x").exists())
        self.assertEqual(self.staging_left(self.remote), [])

    async def test_download_a_tree_into_missing_local_parents(self) -> None:
        source = tree(self.remote / "src")
        os.unlink(source / "fifo")
        target = self.local / "a" / "b" / "copy"
        await self.channel.download(DownloadRequest(os.fspath(source), target))
        self.assertEqual(mode(target / "run.sh"), 0o755)  # setuid dropped locally
        self.assertEqual(mode(target / "data"), 0o640)
        self.assertEqual(mode(target / "sub"), 0o750)
        self.assertEqual((target / "link").read_text(), "data")  # followed: a file, not a link
        self.assertFalse((target / "link").is_symlink())
        self.assertEqual(int((target / "data").stat().st_mtime), MTIME)
        self.assertEqual(self.staging_left(self.local), [])

    async def test_download_contents_merge(self) -> None:
        source = tree(self.remote / "src")
        os.unlink(source / "fifo")
        target = self.local / "out"
        target.mkdir()
        os.chmod(target, 0o700)
        (target / "keep").write_text("keep")
        await self.channel.download(
            DownloadRequest(os.fspath(source), target, TransferOptions(contents_only=True))
        )
        self.assertEqual(mode(target), 0o700)
        self.assertEqual((target / "keep").read_text(), "keep")
        self.assertEqual((target / "sub" / "hard").read_text(), "data")
        self.assertEqual(self.staging_left(self.local), [])



@unittest.skipUnless(
    GNU_TOOLS and Path("/busybox").exists() and os.geteuid() == 0,
    "needs Linux, root and BusyBox at /busybox",
)
class RealContainerTransferTest(RealTransferTest):
    """The same, through SSHDockerChannel: BusyBox tar, which keeps neither
    sub-second times nor directory times, and the publish step that sets them."""

    kind = SSHDockerChannel

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        shims = self.root / "shims"
        shims.mkdir()
        for name, script in (("sudo", _SUDO_SHIM), ("docker", _DOCKER_SHIM)):
            (shims / name).write_text(script)
            os.chmod(shims / name, 0o755)
        patch = mock.patch.dict(os.environ, {"PATH": f"{shims}:{os.environ['PATH']}"})
        patch.start()
        self.addCleanup(patch.stop)



if __name__ == "__main__":
    unittest.main()
