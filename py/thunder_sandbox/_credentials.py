"""The SSH credential a client presents to a workspace's sandboxes.

One key is generated on this machine and never leaves it. Thunder signs its
public half into a certificate that every sandbox in one workspace accepts, so
a machine that created no sandbox can still reach them all. A sandbox trusts
only its own workspace, so each workspace has its own certificate over that key.

The credential is cached under TNR_HOME so it survives across processes, but
only ever as an optimisation: a read-only home or a container with no writable
mount must not stop a client from connecting. AsyncSSH takes keys and
certificates as values rather than paths, so the SDK's own connections never
need the files. ``write_files`` is the exception: it is for OpenSSH, which
reads only files (``sandbox.network.ssh_credential``).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING

import asyncssh

from ._common.config import ThunderPaths
from ._common.exceptions import AuthenticationError, SandboxError
from ._common.timestamps import parse_time
from ._common.types import MAIN_WORKSPACE_ID

if TYPE_CHECKING:
    from .client import Client

# Where the credential is cached, under the SDK's root (``ThunderPaths``).
# One key serves every workspace, so it isn't named after one; each workspace
# has its own certificate over it. Main keeps the unsuffixed names, beside the
# key as OpenSSH looks for them, so caches from older SDKs still work.
KEY_DIRECTORY = "sandbox_keys"
KEY_NAME = "id_ed25519"


def key_directory(paths: ThunderPaths) -> Path:
    return paths.root / KEY_DIRECTORY


def key_path(paths: ThunderPaths) -> Path:
    return key_directory(paths) / KEY_NAME


def certificate_path(paths: ThunderPaths, workspace_id: str) -> Path:
    return key_directory(paths) / f"{KEY_NAME}{_workspace_suffix(workspace_id)}-cert.pub"


def certificate_meta_path(paths: ThunderPaths, workspace_id: str) -> Path:
    return key_directory(paths) / f"{KEY_NAME}{_workspace_suffix(workspace_id)}-cert.json"


def _workspace_suffix(workspace_id: str) -> str:
    if workspace_id == MAIN_WORKSPACE_ID:
        return ""
    # Workspace IDs come from the API, so they never become part of a path as is.
    return "-" + hashlib.sha256(workspace_id.encode("utf-8")).hexdigest()[:16]


# Renew this far ahead of expiry so a certificate cannot lapse midway through
# a command that was valid when it started, and so a modest clock difference
# between this machine and Thunder cannot hand out a dead credential.
RENEWAL_MARGIN_SECONDS = 15 * 60


_SAME_BURST_SECONDS = 60.0


class Credential:
    """A key and the certificate that authorises it, held in memory."""

    def __init__(
        self,
        key: asyncssh.SSHKey,
        certificate: asyncssh.SSHCertificate,
        expires_at: float,
    ) -> None:
        self.key = key
        self.certificate = certificate
        self.expires_at = expires_at

    def is_usable(self, *, now: float | None = None) -> bool:
        current = time.time() if now is None else now
        return self.expires_at - current > RENEWAL_MARGIN_SECONDS


class CredentialStore:
    """Resolves one workspace's credential, minting or renewing as needed.

    Stores for different workspaces share a lock, because the first mint on a
    machine generates the key they all use.
    """

    def __init__(
        self,
        paths: ThunderPaths,
        *,
        workspace_id: str = MAIN_WORKSPACE_ID,
        lock: asyncio.Lock | None = None,
    ) -> None:
        self._paths = paths
        self._workspace_id = workspace_id
        self._key_path = key_path(paths)
        self._certificate_path = certificate_path(paths, workspace_id)
        self._certificate_meta_path = certificate_meta_path(paths, workspace_id)
        self._current: Credential | None = None
        self._lock = lock or asyncio.Lock()

    async def ensure(self, client: "Client") -> Credential:
        """Reuse the process credential, then the cached one, then mint."""
        if self._current is not None and self._current.is_usable():
            return self._current
        async with self._lock:
            if self._current is not None and self._current.is_usable():
                return self._current
            key, cached = self._load()
            if cached is not None and cached.is_usable():
                self._current = cached
                return cached
            self._current = await self._mint(client, key)
            return self._current

    async def renew(
        self, client: "Client", *, rejected: Credential | None = None
    ) -> Credential:
        """Mint a replacement for a credential the sandbox would not accept.

        A cached certificate can be unexpired and still useless: signed by
        another environment's authority, or by one that has since rotated.
        Expiry cannot detect either, so the only evidence is the sandbox
        refusing it.
        """
        async with self._lock:
            # Another sandbox may have renewed this shared Client's credential
            # while this connection attempt was waiting for the lock.
            if (
                rejected is not None
                and self._current is not None
                and self._current is not rejected
                and self._current.is_usable()
            ):
                return self._current
            key, _ = self._load()
            self._current = await self._mint(client, key, replace=True)
            return self._current

    async def write_files(self, client: "Client") -> tuple[Path, Path, float]:
        """The credential as files OpenSSH can use: the key, this workspace's
        certificate over it, and when that expires. Renewed first if due.

        Unlike the cache, which is best effort, these files are the point:
        ``OSError`` if they can't be written."""
        credential = await self.ensure(client)
        async with self._lock:
            # The files may hold another usable pair (another process's): any
            # usable pair on disk will do, since OpenSSH reads them together.
            _, persisted = self._load()
            if persisted is None or not persisted.is_usable():
                certificate = credential.certificate.export_certificate().decode("utf-8").strip()
                self._write(credential.key, certificate, credential.expires_at, write_key=True)
                persisted = credential
        return self._key_path, self._certificate_path, persisted.expires_at

    def _load(self) -> tuple[asyncssh.SSHKey | None, Credential | None]:
        """The cached key, and the cached credential over it. Any damage means
        minting afresh: a new key if the key is unreadable, else only a new
        certificate."""
        try:
            key = asyncssh.import_private_key(self._key_path.read_bytes())
        except (OSError, asyncssh.Error, ValueError):
            return None, None
        try:
            certificate = asyncssh.import_certificate(self._certificate_path.read_bytes())
            meta = json.loads(self._certificate_meta_path.read_text(encoding="utf-8"))
            expires_at = float(meta["expires_at"])
            # A certificate over another key: two processes that each minted
            # a first key can leave one's key beside the other's certificate.
            # AsyncSSH refuses the pair before connecting, so no sandbox would
            # ever refuse it, which is what renews a certificate.
            asyncssh.load_keypairs([(key, certificate)])
        except (OSError, asyncssh.Error, ValueError, KeyError, TypeError):
            return key, None
        return key, Credential(key, certificate, expires_at)

    async def _mint(
        self,
        client: "Client",
        key: asyncssh.SSHKey | None,
        *,
        replace: bool = False,
    ) -> Credential:
        # Reuse the cached key so this machine keeps one identity; only the
        # certificate authorising it is short lived.
        new_key = key is None
        if key is None:
            key = asyncssh.generate_private_key("ssh-ed25519", comment="thunder-sandbox")
        public_key = key.export_public_key().decode("utf-8").strip()
        request = {"ssh_public_key": public_key}
        if self._workspace_id != MAIN_WORKSPACE_ID:
            request["workspace_id"] = self._workspace_id
        response = await self._request(client, request)
        line = str(response.get("ssh_certificate", "")).strip()
        if not line:
            raise SandboxError("Thunder did not return an SSH certificate")
        try:
            certificate = asyncssh.import_certificate(line)
        except (asyncssh.Error, ValueError) as exc:
            raise SandboxError(f"Thunder returned an unusable SSH certificate: {exc}") from exc
        expires_at = _expiry(response)
        self._save(key, line, expires_at, replace_key=new_key, replace=replace)
        return Credential(key, certificate, expires_at)

    async def _request(self, client: "Client", request: dict[str, str]) -> dict[str, object]:
        """Ask Thunder to sign the key. (A 503 is retried by ``_request``:
        signing a key again is harmless.)"""
        try:
            return await client._request("POST", "/sandboxes/ssh-certificate", request)
        except AuthenticationError as exc:
            # A role that cannot connect is not a bad token, which is what
            # this error type otherwise suggests.
            if exc.code != "forbidden":
                raise
            raise AuthenticationError(
                f"developer access to workspace {self._workspace_id!r} is required "
                "to connect to its sandboxes",
                code=exc.code,
                status=exc.status,
            ) from exc

    def _save(
        self,
        key: asyncssh.SSHKey,
        certificate: str,
        expires_at: float,
        *,
        replace_key: bool,
        replace: bool = False,
    ) -> None:
        """Cache best effort. A client that cannot write still connects.

        Opening several sandboxes at once has each one mint its own
        credential. They are all valid, so the first to arrive is written and
        the rest are simply used from memory: no caller waits on another's
        write, and the cache is not rewritten once per sandbox. A genuine
        renewal, hours later, carries a later expiry and does replace it.
        A replacement for a certificate the sandbox refused is written even
        when its expiry is no later: the cached one is the one that failed.
        """
        # Skip only when the cache already holds a credential that is itself
        # usable and just as fresh, which is exactly the case where a sibling
        # from the same burst got here first. Anything else -- an empty cache, a
        # corrupt key, a certificate due for renewal, a refused certificate --
        # is written. Asking the cache what it actually holds keeps this
        # independent of whether some earlier write landed.
        _, persisted = self._load()
        if (
            not replace
            and persisted is not None
            and persisted.is_usable()
            and expires_at < persisted.expires_at + _SAME_BURST_SECONDS
        ):
            return
        try:
            # Written whenever this key is new, which includes the case where a
            # damaged file is what forced a fresh one. Skipping on mere
            # existence would leave the unreadable key in place for every later
            # process to trip over.
            self._write(key, certificate, expires_at, write_key=replace_key)
        except OSError:
            pass

    def _write(
        self, key: asyncssh.SSHKey, certificate: str, expires_at: float, *, write_key: bool
    ) -> None:
        keys = key_directory(self._paths)
        keys.mkdir(mode=0o700, parents=True, exist_ok=True)
        # mkdir sets the mode only of a directory it creates.
        keys.chmod(0o700)
        if write_key:
            _write_private(self._key_path, key.export_private_key())
        _write_private(self._certificate_path, (certificate + "\n").encode("utf-8"))
        # The expiry is recorded beside the certificate rather than read
        # back out of it: AsyncSSH does not expose the validity window as
        # public API, and depending on its internals would break silently.
        _write_private(
            self._certificate_meta_path,
            json.dumps({"expires_at": expires_at}).encode("utf-8"),
        )


def _write_private(path: Path, data: bytes) -> None:
    """Replace ``path`` with ``data`` all at once, readable only by this user:
    another process reads the old file or the new one, never part of one."""
    staging = path.with_name(f".{path.name}.{uuid.uuid4().hex}")
    fd = os.open(staging, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
        os.replace(staging, path)
    except BaseException:
        staging.unlink(missing_ok=True)
        raise


def _expiry(response: dict[str, object]) -> float:
    raw = response.get("expires_at")
    if isinstance(raw, str) and raw:
        try:
            return parse_time(raw).timestamp()
        except ValueError:
            pass
    # Without a usable expiry the credential is treated as already due for
    # renewal rather than trusted indefinitely.
    return 0.0


__all__ = ["CredentialStore", "Credential", "RENEWAL_MARGIN_SECONDS"]
