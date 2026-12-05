"""``sandbox.network``: a sandbox's outbound network policy, and tunnels to
its ports."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import datetime, timezone
from types import TracebackType
from typing import TYPE_CHECKING

from ._common.exceptions import (
    InvalidRequestError,
    SandboxTimeoutError,
    UnsupportedFeatureError,
)
from ._common.types import NetworkPolicy, SSHCredential
from ._sync import bridge, on_bridge
from .channels.channel import TunnelHandle
from .channels.spec import check_seconds
from .process import StreamReader

if TYPE_CHECKING:
    from .sandbox import Sandbox


# The account ssh logs in as on a sandbox that boots its image as the whole
# VM, when the API doesn't say.
VM_ROOT_SSH_USER = "root"


class Network:
    """A sandbox's network, as ``sandbox.network``: which outbound traffic it
    lets through, and tunnels to the ports it listens on."""

    def __init__(self, sandbox: Sandbox) -> None:
        self._sandbox = sandbox

    @property
    def policy(self) -> NetworkPolicy:
        """The policy last observed; ``Sandbox.refresh`` updates it."""
        return self._sandbox.info.network_policy

    @on_bridge
    async def update_policy_async(
        self,
        *,
        block_network: bool = False,
        outbound_cidr_allowlist: Sequence[str] | None = None,
        outbound_domain_allowlist: Sequence[str] | None = None,
        timeout_sec: float | None = 300,
    ) -> None:
        """Awaitable form of ``update_policy``."""
        # The sandbox does it, since it reads and replaces the sandbox's state:
        # PATCH the policy, wait for the API to report it enforced, then give
        # the channel its internal hook (after_network_policy_change).
        await self._sandbox._update_network_policy_async(
            block_network=block_network,
            outbound_cidr_allowlist=outbound_cidr_allowlist,
            outbound_domain_allowlist=outbound_domain_allowlist,
            timeout_sec=timeout_sec,
        )

    def update_policy(
        self,
        *,
        block_network: bool = False,
        outbound_cidr_allowlist: Sequence[str] | None = None,
        outbound_domain_allowlist: Sequence[str] | None = None,
        timeout_sec: float | None = 300,
    ) -> None:
        """Replace the whole outbound policy and wait until it is enforced.

        The sandbox must be ready: one still starting, or stopped, raises
        ``ConflictError`` (code ``sandbox_not_ready``). If another update
        replaces this one before it is enforced, ``ConflictError`` (code
        ``sandbox_update_conflict``) says so.

        - ``block_network=True`` blocks all outbound traffic; it can't be
          combined with an allowlist.
        - Neither allowlist given (both None) allows all outbound traffic.
        - Either allowlist given restricts traffic to what the two allow: an
          omitted or empty allowlist then allows nothing of its kind.
        - ``outbound_cidr_allowlist`` takes CIDRs such as ``10.0.0.0/8``.
        - ``outbound_domain_allowlist`` takes ``example.com``,
          ``*.example.com`` (its subdomains) or ``*`` (any name).
        - ``timeout_sec`` bounds the wait for enforcement. Default 300.

        The policy is stored normalized: CIDRs reduced to their network
        address (``10.1.2.3/8`` is ``10.0.0.0/8``), domains lowercased
        without a trailing dot, duplicates dropped, and each list sorted. So
        ``policy`` afterwards can differ from what was passed. An entry that
        isn't a valid CIDR or domain raises ``InvalidRequestError`` before
        anything is sent.

        A timeout or cancellation doesn't undo an update the API accepted.
        """
        bridge().run(self.update_policy_async(
            block_network=block_network,
            outbound_cidr_allowlist=outbound_cidr_allowlist,
            outbound_domain_allowlist=outbound_domain_allowlist,
            timeout_sec=timeout_sec,
        ))

    @on_bridge
    async def connect_async(self, port: int) -> Tunnel:
        """Awaitable form of ``connect``."""
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            raise InvalidRequestError(f"port must be an int from 1 to 65535, got {port!r}")
        channel = await self._sandbox._get_channel()
        return Tunnel(await channel.open_tunnel(port), port)

    def connect(self, port: int) -> Tunnel:
        """A TCP connection to ``port`` in the sandbox, over Thunder's
        gateways: the port needn't be exposed.

        Returns once the sandbox has connected to the port. The connection
        survives the network between here and the sandbox failing for up to
        about four and a half minutes: what was sent is sent again, and
        every byte arrives once and in order. After that, or if the sandbox
        restarts, the next read or write raises ``ConnectionError``.

        Only sandboxes that boot their image as the whole VM can be
        connected to; others raise ``UnsupportedFeatureError``. A port
        nothing listens on raises ``ConnectionError`` after about 10
        seconds, and a sandbox with 256 tunnels open ``CapacityError``.
        Close the tunnel when done, or use it as a context manager."""
        return bridge().run(self.connect_async(port))

    @on_bridge
    async def ssh_credential_async(self) -> SSHCredential:
        """Awaitable form of ``ssh_credential``."""
        channel = await self._sandbox._get_channel()
        if channel.name != "grpc":
            raise UnsupportedFeatureError(
                "only sandboxes that boot their image as the whole VM can be reached with ssh"
            )
        info = self._sandbox.info
        client = self._sandbox._client
        identity, certificate, expires_at = await client._credentials_for(
            info.workspace_id
        ).write_files(client)
        return SSHCredential(
            identity_file=identity,
            certificate_file=certificate,
            user=info._ssh.user if info._ssh is not None else VM_ROOT_SSH_USER,
            expires_at=datetime.fromtimestamp(expires_at, timezone.utc),
        )

    def ssh_credential(self) -> SSHCredential:
        """Files that let the system's ``ssh`` (OpenSSH) log in to the sandbox,
        through a tunnel to its port 22 (see ``connect``):

            cred = sandbox.network.ssh_credential()
            ssh -i {cred.identity_file} -o CertificateFile={cred.certificate_file} \\
                -o IdentitiesOnly=yes \\
                -o ProxyCommand="python -m thunder_sandbox.tunnel {sandbox.id} 22" \\
                -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=/dev/null \\
                {cred.user}@{sandbox.id}

        The key is this machine's, kept under the SDK's root (``ThunderPaths``)
        and never sent anywhere; the certificate authorises it for every
        sandbox in this one's workspace until ``expires_at``. Calling again
        renews the certificate once it has less than 15 minutes left. An
        expired certificate ends no session already logged in; it only
        refuses new ones.

        ``python -m thunder_sandbox.tunnel`` is the proxy: run it with a
        Python that has this SDK installed. It is a process of its own, so it
        doesn't use this client: it authenticates as the Thunder CLI does,
        with ``TNR_API_TOKEN`` if set, else the credentials ``tnr login``
        saved (under ``TNR_HOME``, if set).

        Only sandboxes that boot their image as the whole VM can be reached
        this way; others raise ``UnsupportedFeatureError``. ``OSError`` if the
        files can't be written.
        """
        return bridge().run(self.ssh_credential_async())


class _Chunks:
    """A tunnel's incoming bytes for a ``StreamReader``. Not a generator: one
    that raised would be finished, and the next read would look like the
    end of the stream."""

    def __init__(self, handle: TunnelHandle) -> None:
        self._handle = handle

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self

    async def __anext__(self) -> bytes:
        chunk = await self._handle.read()
        if not chunk:
            raise StopAsyncIteration
        return chunk


class Tunnel:
    """A TCP connection to a port in a sandbox, from ``sandbox.network.connect``.

    Reads return ``bytes``. A tunnel holds up to 4 MiB in each direction
    that the other side hasn't taken yet: ``write`` waits while that much is
    outstanding, and the sandbox's side waits until this one reads. Use one
    reader and one writer at a time.

    Once the tunnel is lost, reads (after everything that arrived) and
    writes raise ``ConnectionError``; after ``close`` they raise
    ``ValueError``."""

    def __init__(self, handle: TunnelHandle, port: int) -> None:
        self._handle = handle
        self._port = port
        self._reader: StreamReader[bytes] = StreamReader(_Chunks(handle), text=False)

    def __repr__(self) -> str:
        state = "closed" if self.closed else "open"
        return f"<Tunnel {self._handle.id} to port {self._port}, {state}>"

    @property
    def id(self) -> str:
        """The tunnel's ID, chosen by this client."""
        return self._handle.id

    @property
    def port(self) -> int:
        return self._port

    @property
    def closed(self) -> bool:
        """Whether the tunnel has ended: both sides closed it, ``close`` was
        called, or it was lost."""
        return self._handle.closed

    @on_bridge
    async def read_async(self, n: int = -1) -> bytes:
        """Awaitable form of ``read``."""
        return await self._reader.read_async(n)

    def read(self, n: int = -1) -> bytes:
        """Up to ``n`` bytes, waiting only until some arrive; with ``n``
        negative (the default), everything until the sandbox's side closes.
        Empty once it has closed and everything before was read."""
        return bridge().run(self.read_async(n))

    @on_bridge
    async def readline_async(self) -> bytes:
        """Awaitable form of ``readline``."""
        return await self._reader.readline_async()

    def readline(self) -> bytes:
        """One line including its newline; empty once the sandbox's side has
        closed and everything before was read."""
        return bridge().run(self.readline_async())

    @on_bridge
    async def write_async(self, data: bytes) -> None:
        """Awaitable form of ``write``."""
        await self._handle.write(data)

    def write(self, data: bytes) -> None:
        """Send ``data``. Returns once it is queued, which waits while 4 MiB
        written earlier hasn't reached the sandbox's side. ``ValueError``
        after ``write_eof``."""
        bridge().run(self.write_async(data))

    @on_bridge
    async def write_eof_async(self) -> None:
        """Awaitable form of ``write_eof``."""
        await self._handle.write_eof()

    def write_eof(self) -> None:
        """Close this side for writing, once what was written is sent; the
        sandbox's side still reads to the end and can keep writing."""
        bridge().run(self.write_eof_async())

    @on_bridge
    async def wait_closed_async(self, *, timeout_sec: float | None = None) -> None:
        """Awaitable form of ``wait_closed``."""
        check_seconds(timeout_sec, "timeout_sec")
        try:
            await asyncio.wait_for(self._handle.wait_closed(), timeout=timeout_sec)
        except asyncio.TimeoutError:
            raise SandboxTimeoutError(
                f"tunnel {self._handle.id} did not end within {timeout_sec} seconds"
            ) from None

    def wait_closed(self, *, timeout_sec: float | None = None) -> None:
        """Wait until the tunnel ends. It ends cleanly once both sides have
        closed for writing and read everything; ``ConnectionError`` if it
        was lost instead. ``timeout_sec`` limits only this wait: on expiry
        it raises ``SandboxTimeoutError``."""
        bridge().run(self.wait_closed_async(timeout_sec=timeout_sec))

    @on_bridge
    async def close_async(self) -> None:
        """Awaitable form of ``close``."""
        await self._handle.close()

    def close(self) -> None:
        """End the tunnel now, resetting the connection in the sandbox and
        discarding anything not yet delivered. Does nothing once it has
        ended, other than make later reads and writes raise ``ValueError``."""
        bridge().run(self.close_async())

    def __enter__(self) -> Tunnel:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    async def __aenter__(self) -> Tunnel:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close_async()
