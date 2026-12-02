"""Local publication primitives for reconnectable file transfers."""

from __future__ import annotations

import io
import os
import posixpath
import queue
import shutil
import tarfile
import threading
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from .._common.exceptions import InvalidRequestError, SandboxFailedError


@dataclass(frozen=True)
class ParsedTransferPath:
    path: str
    contents_only: bool
    name: str


def parse_transfer_path(path: str, *, separator: str) -> ParsedTransferPath:
    """Parse the SCP-style trailing ``/.`` convention once."""

    contents_only = path.endswith(separator + ".")
    stripped = path[:-2] if contents_only else path
    if contents_only and (not stripped or stripped.endswith(":")):
        # The root's contents: the separator is the whole path, not a suffix.
        stripped += separator
    name = (
        "contents"
        if contents_only
        else stripped.rstrip(separator).rsplit(separator, 1)[-1]
    )
    return ParsedTransferPath(stripped, contents_only, name)


def remove_local_transfer_path(path: Path) -> None:
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    elif path.exists() or path.is_symlink():
        path.unlink()


STAGE_PREFIX = ".thunder-transfer-"


def nearest_existing_directory(target: Path) -> Path:
    """Where a transfer to ``target`` stages: ``target`` itself if it is a
    directory, else its closest existing ancestor. Publishing is then a
    rename on the same filesystem, even when ``target`` is a mount point."""

    for candidate in (target, *target.parents):
        if candidate.exists() or candidate.is_symlink():
            if candidate.is_dir():
                return candidate
            if candidate == target:
                return target.parent
            raise SandboxFailedError(f"{candidate} is not a directory")
    raise SandboxFailedError(f"no existing directory above {target}")


def _is_real_dir(path: Path) -> bool:
    return path.is_dir() and not path.is_symlink()


def _check_publish(source: Path, target: Path, *, follow: bool = False) -> None:
    """Refuse, before anything changes, a directory replacing a non-directory
    or the reverse. ``follow``: ``target`` is the destination itself, which is
    followed if it is a symlink to a directory. Any other symlink in the way is
    replaced by whatever arrives, never followed, so it is no conflict."""

    if target.is_symlink() and not (follow and target.is_dir()):
        return
    if not target.exists():
        return
    if _is_real_dir(source):
        if not target.is_dir():
            raise SandboxFailedError(f"cannot replace non-directory {target} with a directory")
        for entry in source.iterdir():
            _check_publish(entry, target / entry.name)
    elif target.is_dir():
        raise SandboxFailedError(f"cannot replace directory {target} with a non-directory")


def _replace(source: Path, target: Path) -> None:
    """Put ``source`` where ``target`` is, replacing a file or a symlink
    there, never following one."""
    if target.is_symlink() and _is_real_dir(source):
        # rename(2) can't put a directory over a symlink: the link goes first.
        target.unlink()
    os.replace(source, target)


def _merge(source: Path, target: Path, *, attributes: bool) -> None:
    # Taken first: moving entries out changes the source directory's own time.
    info = source.stat()
    for entry in source.iterdir():
        destination = target / entry.name
        if _is_real_dir(entry) and _is_real_dir(destination):
            _merge(entry, destination, attributes=True)
        else:
            _replace(entry, destination)
    if attributes:
        os.chmod(target, info.st_mode & 0o7777)
        os.utime(target, ns=(info.st_atime_ns, info.st_mtime_ns))


def publish_local(payload: Path, target: Path, *, contents_only: bool) -> None:
    """Publish a complete, unpacked download at ``target``; see the transfer
    rules in ``spec``. ``payload`` is on the same filesystem.

    With ``contents_only`` the target directory takes nothing from the source
    directory: a new one is created like a parent, an existing one keeps its
    mode and modification time.
    """

    if not payload.exists() and not payload.is_symlink():
        raise SandboxFailedError("download completed without producing its staged path")
    # Only a contents-only target is the destination itself; any other is
    # inside it, or stands in for it, and a symlink there is replaced.
    _check_publish(payload, target, follow=contents_only)
    if contents_only:
        target.mkdir(parents=True, exist_ok=True)
        _merge(payload, target, attributes=False)
    elif not target.exists() and not target.is_symlink():
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(payload, target)
    elif _is_real_dir(payload) and _is_real_dir(target):
        _merge(payload, target, attributes=True)
    else:
        _replace(payload, target)


DIRECTORY_TIMES = "directory-times"


def check_upload_source(source: Path, *, contents_only: bool) -> None:
    """Refuse, before anything is sent, a source no channel can upload."""
    if not source.exists():
        raise InvalidRequestError(f"upload source does not exist: {source}")
    if not (source.is_file() or source.is_dir()):
        raise InvalidRequestError(f"upload source must be a file or a directory: {source}")
    if contents_only and not source.is_dir():
        raise InvalidRequestError("a contents-only upload needs a directory source")
    if not contents_only and source.name in ("", ".."):
        raise InvalidRequestError(
            "upload source must name a file or directory; "
            "upload a directory's contents with 'directory/.'"
        )


def local_download_target(source: str, destination: Path, *, contents_only: bool) -> Path:
    """Where a download of the sandbox path ``source`` lands locally: the
    destination itself, or the source's name inside it if it is an existing
    directory; with ``contents_only``, the destination directory."""
    if contents_only:
        if (destination.exists() or destination.is_symlink()) and not destination.is_dir():
            raise InvalidRequestError(f"{destination} is not a directory")
        return destination
    source_name = source.rstrip("/").rsplit("/", 1)[-1]
    if source_name in ("", ".", ".."):
        raise InvalidRequestError("download source must name a file or directory")
    return destination / source_name if destination.is_dir() else destination


def write_upload_archive(
    source: Path, fileobj: io.RawIOBase, *, directory_times: bool = True
) -> None:
    """Write ``source`` to ``fileobj`` as one tar stream whose root is
    ``payload``. ``source`` itself is followed if it is a symlink; inside it,
    symlinks stay links. Everything belongs to 0:0, so whoever unpacks it as
    root writes root-owned files; modes are kept whole. Devices, FIFOs and
    sockets are left out.

    With ``directory_times``, a last member, ``directory-times``, lists each
    directory under ``payload`` and its modification time in whole seconds,
    as ``path NUL seconds NUL``, for unpackers that don't restore directory
    times (BusyBox tar). The gRPC channel sends ``payload`` alone, and
    the sandbox keeps directory times itself.
    """

    directories: list[tuple[str, int]] = []

    def keep(info: tarfile.TarInfo) -> tarfile.TarInfo | None:
        if not (info.isfile() or info.isdir() or info.issym() or info.islnk()):
            return None
        info.uid = info.gid = 0
        info.uname = info.gname = ""
        if info.isdir():
            relative = posixpath.relpath(info.name, "payload")
            directories.append((relative, int(info.mtime)))
        return info

    root = os.path.realpath(source)
    with tarfile.open(fileobj=fileobj, mode="w|", format=tarfile.PAX_FORMAT) as archive:
        archive.add(root, arcname="payload", recursive=True, filter=keep)
        if not directory_times:
            return
        manifest = b"".join(
            os.fsencode(path) + b"\0" + str(seconds).encode() + b"\0"
            for path, seconds in directories
        )
        info = tarfile.TarInfo(DIRECTORY_TIMES)
        info.size, info.mode = len(manifest), 0o600
        archive.addfile(info, io.BytesIO(manifest))


class ChannelWriter(io.RawIOBase):
    """Writes into a :class:`ByteChannel` from a worker thread."""

    def __init__(self, channel: "ByteChannel") -> None:
        self._channel = channel

    def writable(self) -> bool:
        return True

    def write(self, data: bytes | bytearray | memoryview) -> int:  # type: ignore[override]
        chunk = bytes(data)
        if chunk and not self._channel.put(chunk):
            raise TransferStreamAborted("the upload stream was abandoned")
        return len(chunk)


class TransferStreamAborted(Exception):
    """The other end of a :class:`ByteChannel` gave up on the stream."""


class ByteChannel:
    """A bounded hand-off of byte chunks between the event loop and a thread.

    The SSH reader puts chunks from a worker thread and the tar extractor reads
    them in another, so neither blocks the event loop and a slow disk applies
    back-pressure to the SSH channel. Either side can :meth:`abort`, after
    which the other stops waiting instead of hanging on a full or empty queue.
    """

    _POLL_SECONDS = 0.05

    def __init__(self, max_chunks: int = 64) -> None:
        self._queue: queue.Queue[bytes | None] = queue.Queue(max_chunks)
        self._aborted = threading.Event()

    def abort(self) -> None:
        self._aborted.set()

    def put(self, chunk: bytes | None) -> bool:
        """Queue ``chunk`` (``None`` ends the stream); False once aborted."""

        while not self._aborted.is_set():
            try:
                self._queue.put(chunk, timeout=self._POLL_SECONDS)
                return True
            except queue.Full:
                continue
        return False

    def reader(self) -> io.BufferedReader:
        return io.BufferedReader(_ChannelReader(self), buffer_size=1 << 16)

    def get(self) -> bytes | None:
        """The next chunk, or ``None`` at the end of the stream."""
        return self._get()

    def _get(self) -> bytes | None:
        while True:
            try:
                return self._queue.get(timeout=self._POLL_SECONDS)
            except queue.Empty:
                if self._aborted.is_set():
                    raise TransferStreamAborted("the download stream was abandoned")


class _ChannelReader(io.RawIOBase):
    def __init__(self, channel: ByteChannel) -> None:
        self._channel = channel
        self._pending = memoryview(b"")
        self._eof = False

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: memoryview | bytearray) -> int:  # type: ignore[override]
        while not self._pending and not self._eof:
            chunk = self._channel._get()
            if chunk is None:
                self._eof = True
            else:
                self._pending = memoryview(chunk)
        count = min(len(buffer), len(self._pending))
        buffer[:count] = self._pending[:count]
        self._pending = self._pending[count:]
        return count


def _archive_member_parts(name: str) -> tuple[str, ...]:
    """Return a member's path components, refusing names that could escape."""

    if not name or "\x00" in name:
        raise SandboxFailedError("download archive contains an empty member name")
    if name.startswith("/"):
        raise SandboxFailedError(f"download archive contains an absolute path: {name!r}")
    parts = tuple(part for part in name.split("/") if part not in ("", "."))
    for part in parts:
        if part == "..":
            raise SandboxFailedError(
                f"download archive contains a parent reference: {name!r}"
            )
        # A separator or drive in a component would land elsewhere on Windows.
        if any(sep and sep != "/" and sep in part for sep in (os.sep, os.altsep)) or (
            os.name == "nt" and ":" in part
        ):
            raise SandboxFailedError(
                f"download archive name is not valid on this system: {name!r}"
            )
    return parts


def extract_download_archive(
    stream: io.BufferedReader, destination: Path, *, single_root: bool
) -> str | None:
    """Extract a downloaded tar stream into the empty ``destination``.

    The archive comes from inside the sandbox, so it is untrusted. Every member
    must stay inside ``destination`` and appear only once, and a hard link must
    name a file earlier in the archive. The sender follows symlinks (tar -h),
    so a symlink in the archive is refused: extracted here, its target would
    name the caller's own files, which a later reader would then follow.
    Entries are owned by the local user and readable by them, as an SCP
    download was. With ``single_root`` every member must sit under one
    top-level name, which is returned.
    """

    links: set[tuple[str, ...]] = set()
    seen: set[tuple[str, ...]] = set()
    files: set[tuple[str, ...]] = set()
    roots: set[str] = set()
    uid = os.getuid() if hasattr(os, "getuid") else None
    gid = os.getgid() if hasattr(os, "getgid") else None

    def members(archive: tarfile.TarFile) -> Iterator[tarfile.TarInfo]:
        for member in archive:
            parts = _archive_member_parts(member.name)
            if not parts:
                # The "." entry of a contents archive is destination itself.
                continue
            if member.issym():
                raise SandboxFailedError(
                    f"download archive contains a symlink: {member.name!r}"
                )
            if not (member.isfile() or member.isdir() or member.islnk()):
                # Devices, FIFOs and sockets cannot be downloaded usefully.
                continue
            if parts in seen:
                raise SandboxFailedError(
                    f"download archive repeats the member {member.name!r}"
                )
            for depth in range(1, len(parts)):
                if parts[:depth] in links:
                    raise SandboxFailedError(
                        f"download archive member {member.name!r} passes through a link"
                    )
            if member.islnk():
                target = _archive_member_parts(member.linkname)
                if target not in files:
                    raise SandboxFailedError(
                        f"download archive hard link {member.name!r} has no target "
                        "earlier in the archive"
                    )
            seen.add(parts)
            roots.add(parts[0])
            if single_root and len(roots) > 1:
                raise SandboxFailedError("download archive has more than one top-level entry")
            if member.islnk():
                links.add(parts)
            elif member.isfile():
                files.add(parts)
            member.name = posixpath.join(*parts)
            if member.islnk():
                member.linkname = posixpath.join(*_archive_member_parts(member.linkname))
            member.mode = (member.mode & 0o777) | (0o700 if member.isdir() else 0o600)
            if uid is not None and gid is not None:
                member.uid, member.gid = uid, gid
            member.uname = member.gname = ""
            yield member

    try:
        with tarfile.open(fileobj=stream, mode="r|") as archive:
            if hasattr(tarfile, "tar_filter"):
                # The checks above also cover Pythons without filters.
                archive.extractall(
                    os.fspath(destination),
                    members=members(archive),
                    numeric_owner=True,
                    # The members are already checked and their modes set
                    # above. "data" would change them again, and differently
                    # across Python versions.
                    filter="fully_trusted",
                )
            else:
                archive.extractall(
                    os.fspath(destination),
                    members=members(archive),
                    numeric_owner=True,
                )
    except tarfile.TarError as exc:
        raise SandboxFailedError(f"download archive is invalid: {exc}") from exc
    if single_root:
        if not roots:
            raise SandboxFailedError("download archive is empty")
        return next(iter(roots))
    return None


__all__ = [
    "ByteChannel",
    "ParsedTransferPath",
    "TransferStreamAborted",
    "extract_download_archive",
    "parse_transfer_path",
    "ChannelWriter",
    "STAGE_PREFIX",
    "nearest_existing_directory",
    "publish_local",
    "remove_local_transfer_path",
    "write_upload_archive",
]
