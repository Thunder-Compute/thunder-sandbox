"""Image recipes for sandboxes, and canonical Docker build contexts."""

from __future__ import annotations

import hashlib
import os
import posixpath
import re
import stat
import tarfile
import tempfile
import time
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from ._common.exceptions import InvalidRequestError
from ._common.types import MAIN_WORKSPACE_ID

if TYPE_CHECKING:
    from .snapshot import Snapshot

MAX_BUILD_CONTEXT_BYTES = 5 * 1024 * 1024 * 1024
# Thunder's builder refuses a context with more entries (files, directories
# and links) than this; counted here so it is refused before the upload.
MAX_BUILD_CONTEXT_ENTRIES = 100_000
# The API's limit on a registry reference.
MAX_REGISTRY_URL_LENGTH = 2048
# An archive this old was left by a process that ended before deleting it: an
# upload expires within the hour.
_STALE_ARCHIVE_SECONDS = 24 * 60 * 60
_ARCHIVE_PREFIX = "thunder-build-context-"
_BUILD_OPTIONS = b"thunder-sandbox-build-options-v1\0Dockerfile"
_RECIPE_DOMAIN = b"thunder-sandbox-dockerfile-recipe-v1\0"


@dataclass(frozen=True, repr=False)
class Image:
    """An image recipe for a sandbox: a registry reference, a directory
    with a Dockerfile, or a snapshot of a sandbox (``from_snapshot``).

    Nothing is built or pulled when an ``Image`` is made. Thunder resolves the
    recipe on every ``Sandbox.create``, and builds each recipe once per
    organization, so a recipe already built (here or in another workspace)
    is ready at once. Images are never addressed by ID, except snapshots: a
    resolved image may be removed once no sandbox uses it, and is resolved
    again when needed.

    The image's ENTRYPOINT, CMD, WORKDIR and ENV are the sandbox's defaults.
    ``Sandbox.create`` overrides them for that sandbox only; the image itself
    is never changed. ``Sandbox.get_command`` reads the command as it runs.

    Frozen and hashable. Two images are equal when they describe the same
    recipe: the same registry URL, or the same Dockerfile directory.
    Credentials and ``display_name`` are not part of the recipe, so they take
    no part in equality, and the repr never shows credentials.
    """

    _source: Literal["registry", "dockerfile", "snapshot"]
    _registry_url: str | None = None
    _registry_username: str | None = field(default=None, compare=False)
    _registry_password: str | None = field(default=None, compare=False)
    _registry_host: str | None = field(default=None, compare=False)
    _context_directory: Path | None = None
    _display_name: str | None = field(default=None, compare=False)
    _snapshot_id: str | None = None

    @staticmethod
    def from_snapshot(snapshot: "str | Snapshot") -> "Image":
        """A snapshot of a sandbox, by its ID (what
        ``sandbox.filesystem.snapshot()`` returns) or a ``Snapshot``.

        A sandbox created from it boots the snapshot's image with the
        snapshot's files restored and runs its image command, unless
        ``Sandbox.create`` overrides it. ``create`` first waits for the
        snapshot to be taken, as for an image build, and raises
        ``SandboxFailedError`` if it failed. The sandbox gets at least the
        snapshot sandbox's ``storage_gib``, in the snapshot's workspace.
        The API refuses a restore it doesn't support.
        """
        from .snapshot import Snapshot, _check_snapshot_id

        snapshot_id = snapshot.id if isinstance(snapshot, Snapshot) else snapshot
        _check_snapshot_id(snapshot_id)
        return Image(_source="snapshot", _snapshot_id=snapshot_id)

    @staticmethod
    def from_registry(
        url: str,
        username: str | None = None,
        password: str | None = None,
        display_name: str | None = None,
    ) -> "Image":
        """A public or private registry image, such as ``"python:3.12-slim"``
        or ``"ghcr.io/org/app@sha256:..."``.

        ``username`` and ``password`` come together, and Thunder uses them
        only to pull ``url``. ``display_name`` labels the image in Thunder's
        listings: trimmed, single-line, at most 128 bytes.
        """
        if not isinstance(url, str) or not url.strip():
            raise InvalidRequestError("registry image URL must be a non-empty string")
        if any(character.isspace() for character in url):
            raise InvalidRequestError("registry image URL cannot contain whitespace")
        if len(url) > MAX_REGISTRY_URL_LENGTH:
            raise InvalidRequestError(
                f"registry image URL is longer than {MAX_REGISTRY_URL_LENGTH} characters"
            )
        if (username is None) != (password is None):
            raise InvalidRequestError(
                "registry username and password must be provided together"
            )
        if username is not None:
            _validate_registry_credentials(username, password)
        _validate_display_name(display_name)
        return Image(
            _source="registry",
            _registry_url=url.strip(),
            _registry_username=username,
            _registry_password=password,
            _display_name=display_name,
        )

    @staticmethod
    def from_dockerfile(
        directory_path: str | Path,
        display_name: str | None = None,
        *,
        registry_host: str | None = None,
        registry_username: str | None = None,
        registry_password: str | None = None,
    ) -> "Image":
        """A directory containing a ``Dockerfile``, built by Thunder.

        The directory is the build context, filtered by its ``.dockerignore``.
        Only its existence and the Dockerfile's are checked here: the context
        is read at each ``Sandbox.create``, so later edits are picked up, and
        it is uploaded only when Thunder hasn't built that exact recipe.

        ``registry_host``, ``registry_username`` and ``registry_password``
        optionally authenticate the build's base-image pulls (the Dockerfile's
        ``FROM``) from a private registry. All three come together, and the
        credential is offered only to ``registry_host`` (for example
        ``ghcr.io`` or ``registry.example.com:5000``), never to any other
        registry. ``display_name`` is as for ``from_registry``.
        """
        if not isinstance(directory_path, (str, Path)):
            raise InvalidRequestError("Dockerfile directory must be a path")
        context_directory = Path(directory_path).expanduser().resolve()
        if not context_directory.is_dir():
            raise InvalidRequestError(
                f"Dockerfile directory does not exist: {context_directory}"
            )
        dockerfile = context_directory / "Dockerfile"
        if dockerfile.is_symlink() or not dockerfile.is_file():
            raise InvalidRequestError(
                "Dockerfile directory does not contain a Dockerfile (a regular "
                f"file, not a link): {context_directory}"
            )
        _validate_display_name(display_name)
        _validate_build_registry_auth(
            registry_host, registry_username, registry_password
        )
        return Image(
            _source="dockerfile",
            _registry_host=registry_host,
            _registry_username=registry_username,
            _registry_password=registry_password,
            _context_directory=context_directory,
            _display_name=display_name,
        )

    def __repr__(self) -> str:
        if self._source == "snapshot":
            return f"Image.from_snapshot({self._snapshot_id!r})"
        if self._source == "registry":
            credentials = ", credentials=<redacted>" if self._registry_username else ""
            return f"Image.from_registry({self._registry_url!r}{credentials})"
        credentials = (
            f", registry_host={self._registry_host!r}, credentials=<redacted>"
            if self._registry_username
            else ""
        )
        return f"Image.from_dockerfile({str(self._context_directory)!r}{credentials})"


_MAX_REGISTRY_USERNAME_BYTES = 1024
_MAX_REGISTRY_PASSWORD_BYTES = 8192
_REGISTRY_HOST_PATTERN = re.compile(
    r"^(?:[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)*"
    r"|\[[0-9A-Fa-f:.]+\])(?::[0-9]{1,5})?$"
)


def _validate_build_registry_auth(
    host: str | None, username: str | None, password: str | None
) -> None:
    if host is None and username is None and password is None:
        return
    if (username is None) != (password is None):
        raise InvalidRequestError(
            "registry username and password must be provided together"
        )
    if username is None:
        raise InvalidRequestError("registry_host requires registry credentials")
    if host is None:
        raise InvalidRequestError(
            "registry credentials require the registry_host they are for"
        )
    if not isinstance(host, str):
        raise InvalidRequestError("registry host must be a string")
    _validate_registry_credentials(username, password)
    if not _REGISTRY_HOST_PATTERN.fullmatch(host):
        raise InvalidRequestError(
            "registry_host must be a bare registry host such as ghcr.io or "
            "registry.example.com:5000, without a scheme or path"
        )


def _validate_registry_credentials(username: object, password: object) -> None:
    """A username and password, as the API takes them: non-empty strings
    within its size limits."""
    if not isinstance(username, str) or not isinstance(password, str):
        raise InvalidRequestError("registry username and password must be strings")
    if not username or not password:
        raise InvalidRequestError("registry username and password cannot be empty")
    if (
        len(username.encode("utf-8")) > _MAX_REGISTRY_USERNAME_BYTES
        or len(password.encode("utf-8")) > _MAX_REGISTRY_PASSWORD_BYTES
    ):
        raise InvalidRequestError("registry credentials exceed the size limit")


def _validate_display_name(display_name: str | None) -> None:
    if display_name is None:
        return
    if (
        not isinstance(display_name, str)
        or display_name != display_name.strip()
        or len(display_name.encode("utf-8")) > 128
        or any(character in display_name for character in "\x00\r\n")
    ):
        raise InvalidRequestError(
            "display name must be trimmed, single-line, and at most 128 bytes"
        )


@dataclass(frozen=True)
class _ResolvedImage:
    """A Thunder-managed image, ready for a sandbox start. Internal: Thunder
    may remove it once no sandbox uses it, so it is never kept or exposed.

    ``workspace_id`` is the workspace the image was resolved in, which lists it.
    ``vm`` is true for an image built to boot as the whole VM, which only
    starts VM sandboxes; false for a container image (timing-sensitive
    sandboxes, which gVisor runs).
    """

    id: str
    managed_reference: str
    managed_digest: str
    workspace_id: str = MAIN_WORKSPACE_ID
    vm: bool = False


@dataclass(frozen=True)
class _CanonicalBuildContext:
    archive_path: Path
    archive_bytes: int
    context_hash: str
    dockerfile_hash: str
    build_options_hash: str
    recipe_hash: str

    def close(self) -> None:
        self.archive_path.unlink(missing_ok=True)


@dataclass(frozen=True)
class _IgnoreRule:
    expression: re.Pattern[str]
    negated: bool


class _DockerIgnore:
    def __init__(self, contents: str) -> None:
        rules: list[_IgnoreRule] = []
        negated_patterns: list[str] = []
        for raw_line in contents.splitlines():
            if raw_line.startswith("#"):
                continue
            pattern = raw_line.strip()
            if not pattern or pattern == ".":
                continue
            negated = pattern.startswith("!")
            if negated:
                pattern = pattern[1:].strip()
                if not pattern:
                    raise InvalidRequestError(".dockerignore contains an empty negation")
            pattern = pattern.strip("/")
            if pattern:
                rules.append(_IgnoreRule(_compile_ignore_pattern(pattern), negated))
                if negated:
                    negated_patterns.append(pattern)
        self._rules = rules
        self._negated_patterns = negated_patterns

    def excludes(self, path: str) -> bool:
        excluded = False
        for rule in self._rules:
            if rule.expression.fullmatch(path):
                excluded = not rule.negated
        return excluded

    def could_include_descendant(self, directory: str) -> bool:
        prefix = directory + "/"
        return any(pattern.startswith(prefix) for pattern in self._negated_patterns)


def _compile_ignore_pattern(pattern: str) -> re.Pattern[str]:
    expression = ""
    index = 0
    while index < len(pattern):
        character = pattern[index]
        if character == "*":
            if index + 1 < len(pattern) and pattern[index + 1] == "*":
                index += 1
                if index + 1 < len(pattern) and pattern[index + 1] == "/":
                    index += 1
                    expression += "(?:.*/)?"
                else:
                    expression += ".*"
            else:
                expression += "[^/]*"
        elif character == "?":
            expression += "[^/]"
        elif character == "[":
            closing = pattern.find("]", index + 1)
            if closing == -1:
                expression += r"\["
            else:
                character_class = pattern[index + 1 : closing]
                if character_class.startswith("!"):
                    character_class = "^" + character_class[1:]
                expression += "[" + character_class.replace("\\", r"\\") + "]"
                index = closing
        elif character == "\\" and index + 1 < len(pattern):
            index += 1
            expression += re.escape(pattern[index])
        else:
            expression += re.escape(character)
        index += 1
    return re.compile(expression + "(?:/.*)?")


def _digest_bytes(contents: bytes) -> str:
    return "sha256:" + hashlib.sha256(contents).hexdigest()


def _digest_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return "sha256:" + digest.hexdigest()


def _recipe_hash(
    context_hash: str, dockerfile_hash: str, build_options_hash: str
) -> str:
    payload = (
        _RECIPE_DOMAIN
        + context_hash.encode("ascii")
        + b"\0"
        + dockerfile_hash.encode("ascii")
        + b"\0"
        + build_options_hash.encode("ascii")
    )
    return _digest_bytes(payload)


def _normalized_relative_path(root: Path, path: Path) -> str:
    relative = path.relative_to(root)
    normalized = unicodedata.normalize("NFC", relative.as_posix())
    if not normalized or normalized.startswith("/") or any(
        part in ("", ".", "..") for part in normalized.split("/")
    ):
        raise InvalidRequestError(f"unsafe build context path: {relative}")
    return normalized


@dataclass(frozen=True)
class _ContextEntry:
    """One entry of the build context: its archive name, where it is on disk,
    and what it is (for a link, ``target`` is where it points)."""

    name: str
    path: Path
    kind: Literal["file", "directory", "symlink"]
    executable: bool = False
    target: str = ""


def _symlink_target(name: str, path: Path) -> str:
    """Where the link at ``name`` points, if Thunder's builder accepts it:
    relative, and inside the context."""
    target = os.readlink(path)
    if not target or any(character in target for character in "\0\\"):
        raise InvalidRequestError(f"build context link has an unusable target: {name}")
    combined = posixpath.normpath(posixpath.join(posixpath.dirname(name), target))
    if posixpath.isabs(target) or combined == ".." or combined.startswith("../"):
        raise InvalidRequestError(
            f"build context link points outside the context: {name} -> {target}"
        )
    return target


def _context_files(
    root: Path, dockerignore: _DockerIgnore, artifact_directory: Path
) -> list[_ContextEntry]:
    """Every entry of the context ``.dockerignore`` keeps, in archive order:
    regular files, directories, and links that stay inside the context, as
    Docker sends them. A directory the ignore file excludes is left out, though
    its contents may be kept by a ``!`` rule."""
    entries: list[_ContextEntry] = []
    normalized_paths: dict[str, Path] = {}

    def inspect(path: Path) -> tuple[str, os.stat_result | None]:
        normalized = _normalized_relative_path(root, path)
        if (
            normalized not in ("Dockerfile", ".dockerignore")
            and dockerignore.excludes(normalized)
        ):
            return normalized, None
        metadata = path.lstat()
        existing = normalized_paths.get(normalized)
        if existing is not None:
            raise InvalidRequestError(
                f"build context paths normalize to the same name: "
                f"{existing.relative_to(root)} and {path.relative_to(root)}"
            )
        normalized_paths[normalized] = path
        return normalized, metadata

    def add(normalized: str, path: Path, metadata: os.stat_result) -> None:
        mode = metadata.st_mode
        if stat.S_ISLNK(mode):
            entry = _ContextEntry(normalized, path, "symlink", target=_symlink_target(normalized, path))
        elif stat.S_ISDIR(mode):
            entry = _ContextEntry(normalized, path, "directory")
        elif stat.S_ISREG(mode):
            entry = _ContextEntry(normalized, path, "file", executable=bool(mode & 0o111))
        else:
            raise InvalidRequestError(
                f"build context can contain only files, directories and links: {normalized}"
            )
        entries.append(entry)
        if len(entries) > MAX_BUILD_CONTEXT_ENTRIES:
            raise InvalidRequestError(
                f"build context has more than {MAX_BUILD_CONTEXT_ENTRIES} files, "
                "directories and links; exclude some in .dockerignore"
            )

    try:
        for directory, directory_names, file_names in os.walk(
            root, topdown=True, followlinks=False
        ):
            directory_names.sort()
            file_names.sort()
            parent = Path(directory)
            included_directories: list[str] = []
            for name in directory_names:
                path = parent / name
                if path == artifact_directory:
                    continue
                normalized, metadata = inspect(path)
                if metadata is None:
                    if dockerignore.could_include_descendant(normalized):
                        included_directories.append(name)
                    continue
                add(normalized, path, metadata)
                # A link to a directory is archived as the link, not followed.
                if stat.S_ISDIR(metadata.st_mode):
                    included_directories.append(name)
            directory_names[:] = included_directories
            for name in file_names:
                path = parent / name
                normalized, metadata = inspect(path)
                if metadata is not None:
                    add(normalized, path, metadata)
    except OSError as error:
        raise InvalidRequestError(f"could not read build context: {error}") from error
    return sorted(entries, key=lambda entry: entry.name)


def _dockerignore(root: Path) -> _DockerIgnore:
    path = root / ".dockerignore"
    if not path.exists():
        return _DockerIgnore("")
    try:
        return _DockerIgnore(path.read_text(encoding="utf-8-sig"))
    except UnicodeError as error:
        raise InvalidRequestError(".dockerignore must be UTF-8") from error


def _remove_stale_archives(artifact_directory: Path) -> None:
    """Delete archives that processes which ended mid-create left behind.
    Best effort: another process's archive in use is far younger."""
    cutoff = time.time() - _STALE_ARCHIVE_SECONDS
    try:
        candidates = list(artifact_directory.glob(f"{_ARCHIVE_PREFIX}*.tar"))
    except OSError:
        return
    for candidate in candidates:
        try:
            if candidate.lstat().st_mtime < cutoff:
                candidate.unlink()
        except OSError:
            pass


def _tar_entry(entry: _ContextEntry) -> tarfile.TarInfo:
    """``entry``'s archive header, the same on every machine: owned by root,
    dated 1970, and 0755 or 0644 whatever the local umask (a file keeps
    whether it is executable)."""
    info = tarfile.TarInfo(entry.name)
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    info.mtime = 0
    if entry.kind == "directory":
        info.type = tarfile.DIRTYPE
        info.mode = 0o755
    elif entry.kind == "symlink":
        info.type = tarfile.SYMTYPE
        info.linkname = entry.target
        info.mode = 0o777
    else:
        info.mode = 0o755 if entry.executable else 0o644
    return info


def _create_canonical_build_context(
    root: Path, artifact_directory: Path
) -> _CanonicalBuildContext:
    root = root.resolve()
    try:
        artifact_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not stat.S_ISDIR(artifact_directory.lstat().st_mode):
            raise InvalidRequestError(
                f"image artifact path is not a directory: {artifact_directory}"
            )
        artifact_directory.chmod(0o700)
        artifact_directory = artifact_directory.resolve()
    except InvalidRequestError:
        raise
    except OSError as error:
        raise InvalidRequestError(
            f"could not create image artifacts under {artifact_directory}: {error}"
        ) from error
    _remove_stale_archives(artifact_directory)

    entries = _context_files(root, _dockerignore(root), artifact_directory)
    if not any(entry.name == "Dockerfile" and entry.kind == "file" for entry in entries):
        raise InvalidRequestError(
            "build context does not contain a Dockerfile (a regular file, not a link)"
        )

    try:
        descriptor, archive_name = tempfile.mkstemp(
            prefix=_ARCHIVE_PREFIX,
            suffix=".tar",
            dir=artifact_directory,
        )
    except OSError as error:
        raise InvalidRequestError(
            f"could not create image artifacts under {artifact_directory}: {error}"
        ) from error
    os.close(descriptor)
    archive_path = Path(archive_name)
    try:
        with tarfile.open(archive_path, mode="w", format=tarfile.GNU_FORMAT) as archive:
            for entry in entries:
                info = _tar_entry(entry)
                if entry.kind != "file":
                    archive.addfile(info)
                    continue
                flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
                try:
                    file_descriptor = os.open(entry.path, flags)
                except OSError as error:
                    raise InvalidRequestError(
                        f"could not read build context file {entry.name}: {error}"
                    ) from error
                with os.fdopen(file_descriptor, "rb") as source:
                    metadata = os.fstat(source.fileno())
                    if not stat.S_ISREG(metadata.st_mode):
                        raise InvalidRequestError(
                            f"build context file changed while being archived: {entry.name}"
                        )
                    info.size = metadata.st_size
                    try:
                        archive.addfile(info, source)
                    except OSError as error:
                        # Shorter than it was a moment ago: written to meanwhile.
                        raise InvalidRequestError(
                            f"build context file changed while being archived: "
                            f"{entry.name}: {error}"
                        ) from error
        archive_bytes = archive_path.stat().st_size
        if archive_bytes > MAX_BUILD_CONTEXT_BYTES:
            raise InvalidRequestError(
                f"canonical build context exceeds the {MAX_BUILD_CONTEXT_BYTES}-byte limit"
            )
        context_hash = _digest_file(archive_path)
        with tarfile.open(archive_path, mode="r:") as archive:
            dockerfile = archive.extractfile("Dockerfile")
            if dockerfile is None:
                raise InvalidRequestError("canonical build context has no Dockerfile")
            dockerfile_hash = _digest_bytes(dockerfile.read())
        build_options_hash = _digest_bytes(_BUILD_OPTIONS)
        return _CanonicalBuildContext(
            archive_path=archive_path,
            archive_bytes=archive_bytes,
            context_hash=context_hash,
            dockerfile_hash=dockerfile_hash,
            build_options_hash=build_options_hash,
            recipe_hash=_recipe_hash(
                context_hash, dockerfile_hash, build_options_hash
            ),
        )
    except InvalidRequestError:
        archive_path.unlink(missing_ok=True)
        raise
    except OSError as error:
        archive_path.unlink(missing_ok=True)
        raise InvalidRequestError(
            f"could not write the build context archive under {artifact_directory}: {error}"
        ) from error
    except BaseException:
        archive_path.unlink(missing_ok=True)
        raise


__all__ = ["Image"]
