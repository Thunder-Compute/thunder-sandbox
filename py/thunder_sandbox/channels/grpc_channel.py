"""The gRPC channel: a sandbox's processes and files over gRPC.

Calls go through one of Thunder's gateways to the sandbox (the services in
``proto/thunder_sandbox.proto``). Nothing here holds state the protocol
depends on: every message names its sandbox, its process or transfer (by an
ID the client chose) and its byte offset, so a call that breaks is sent again
as a new call, through any gateway, with the same effect.

Three things make a call:

- **A token.** The API issues a short-lived token for this one sandbox. It
  is sent as ``authorization: Bearer`` on every call, renewed shortly before
  it expires, and fetched again once when a call is refused as
  ``UNAUTHENTICATED``.
- **A gateway.** The API lists them, with the CA and server name their TLS
  certificate is checked against. Each is probed with the token. Of those
  that serve the sandbox and
  aren't overloaded, the nearest by total round trip are the candidates
  (within a small band of the lowest), and of two drawn at random the less
  loaded is used. The choice doesn't wait for the slowest gateway: once one
  serves the sandbox, the others get about the band's width to answer, and
  the probes still out are cancelled. After a transport failure the gateway
  is probed again, and another chosen for new calls only if that probe fails
  too; calls still using the old one finish there, or fail and retry on
  their own. A gateway letting the connection go (GOAWAY) has the next call
  choose again. A sandbox that has ended, or doesn't exist, fails a call at
  once. For a few seconds after the sandbox is reported ready
  (``JUST_READY_SEC``), a gateway may not serve it yet: one that answers
  without serving is probed again every few tens of milliseconds, and a
  farther gateway serving first is taken only if the nearer one still
  doesn't serve after ``PREFER_NEAR_SEC``. A call only ever goes to a
  gateway that reported serving the sandbox. ``RECONSIDER_AFTER_SEC`` after
  the first choice, every gateway is probed once more, and new calls move to
  one clearly nearer than the one in use.
- **Retries.** A transport failure (``UNAVAILABLE``, ``DEADLINE_EXCEEDED``,
  ``RESOURCE_EXHAUSTED``) is retried with backoff until ``RETRY_GRACE_SEC``
  has passed without progress, and so is Thunder's API being unreachable or
  unavailable, or the sandbox briefly not ready, while a call gets its access
  token or a gateway. A token due for renewal is used until it expires if a
  new one can't be had yet. Streams resume at their offset; an upload asks
  the sandbox how much it has.

A tunnel (``open_tunnel``, behind ``sandbox.network.connect``) is one TCP
connection to a port in the sandbox. It outlives its calls too: each
direction's bytes are numbered and acknowledged, the client keeps what the
sandbox hasn't acknowledged and resends it on the next call, and a broken
call is attached again, under the tunnel's ID, for up to
``TUNNEL_RESUME_GRACE_SEC``.

While a sandbox starts, ``prepare`` gets the first call's way ready in the
background: it lists the gateways, starts connecting to each (TCP and TLS),
and asks for the token, all at once. An API that issues tokens only once the
sandbox is ready refuses that request, and the first call then asks again.
None of it is required: whatever didn't work, the first call does as above.
The gateways are the same for every sandbox, so the sandboxes of one client
share one list: it is listed by the first that needs it, while others that
need it meanwhile wait for that answer, and listed again once it is older
than ``PREPARED_LIST_MAX_AGE_SEC``, or once a sandbox could connect to none
of its gateways or found none serving it. The moment
the sandbox is seen ready (``sandbox_ready``), the token is asked for if it
wasn't issued early, and a gateway is chosen, in the background, while the
caller goes on; the first call waits for that choice rather than making
its own.

A call made while the sandbox it created is still starting doesn't wait to
hear from the API that it is ready (``send_early``): it goes to a gateway at
once, and the gateway holds it until the sandbox can serve it. A gateway
can't answer a probe for a sandbox that hasn't reached it yet, so the
gateway is chosen without one: the one whose connection completed its TCP
and TLS handshakes first, the nearest by that measure (``_handshake_sec``).
The first call the sandbox answers ends this, and from then on gateways are
compared by probing, as above. Any other outcome (the sandbox failed or
stopped, the gateway gave up holding it, a gateway that doesn't hold calls
for a starting sandbox) has the call wait for the sandbox to start as
before, through the API, which raises why it didn't; then the call is sent
again under the same IDs.

``Sandbox`` uses it for every sandbox created with SDK 1.0 or later: once it
is ready, or at once for a call on a sandbox it created that is still
starting. It prepares it while waiting for a sandbox to start. Sandboxes
from before SDK 1.0 use the deprecated SSH channels.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import gc
import io
import logging
import os
import random
import shutil
import tempfile
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn, TypeVar
from urllib.parse import quote

import grpc
import grpc.aio

from .._common.exceptions import (
    AuthenticationError,
    CapacityError,
    ConflictError,
    ConnectionError,
    InvalidRequestError,
    NotFoundError,
    RateLimitError,
    SandboxFailedError,
    SandboxTimeoutError,
    ServiceUnavailableError,
    ThunderError,
    UnsupportedFeatureError,
)
from .._common.timestamps import parse_time
from .._common.types import (
    MAIN_WORKSPACE_ID,
    CpuMetrics,
    DiskMetrics,
    GpuMetrics,
    MemoryMetrics,
    NetworkMetrics,
    SandboxInfo,
    SandboxMetrics,
    SandboxStatus,
    TransferPhase,
)
from .._sync import AsyncBridge, bridge
from ._jobs import new_job_id
from ._rpc import thunder_sandbox_pb2 as pb
from ._rpc import thunder_sandbox_pb2_grpc as pb_grpc
from ._transfer import (
    STAGE_PREFIX,
    check_upload_source,
    extract_download_archive,
    local_download_target,
    nearest_existing_directory,
    publish_local,
    write_upload_archive,
)
from .channel import SUPPORTED, ExecHandle, ExecutionChannel, TunnelHandle
from .spec import (
    IMAGE_COMMAND_ID,
    DownloadRequest,
    ExecRequest,
    ExecState,
    ExecStatus,
    ExitReason,
    TransferMeter,
    TransferResult,
    UploadRequest,
    check_window,
)

_log = logging.getLogger("thunder_sandbox")

if TYPE_CHECKING:
    from ..client import Client

T = TypeVar("T")

# A token is renewed this long before it expires, so none expires in flight.
TOKEN_REFRESH_MARGIN_SEC = 60.0
# How long a call keeps retrying transport failures without making progress.
RETRY_GRACE_SEC = 30.0
# The API's error code for listing gateways when none is ready (a 503).
GATEWAYS_UNAVAILABLE = "sandbox_gateway_unavailable"
# How the API refuses a gateway token for a sandbox that isn't ready: one
# briefly unreachable, or one that has stopped.
SANDBOX_NOT_READY = "sandbox_not_ready"
_RETRY_INITIAL_DELAY_SEC = 0.2
_RETRY_MAX_DELAY_SEC = 5.0
# A call that stayed open at least this long before it broke had reached the
# sandbox: if a gateway still serves it, the outage clock starts again.
_RETRY_ESTABLISHED_SEC = 5.0
# How long one Probe may take before its gateway counts as unreachable.
PROBE_TIMEOUT_SEC = 5.0
# Gateways whose total round trip is within this of the lowest count as
# equally near: max(RTT_BAND_ABS_SEC, RTT_BAND_REL × the lowest). A single
# probe can't tell closer differences apart from noise.
RTT_BAND_ABS_SEC = 0.002
RTT_BAND_REL = 0.2
# A gateway is overloaded, and never chosen, once its load (its busiest
# second's bytes, lately) exceeds OVERLOAD_FACTOR × the least loaded one's
# plus LOAD_FLOOR_BYTES, the floor keeping idle gateways from being told
# apart by noise.
OVERLOAD_FACTOR = 4.0
LOAD_FLOOR_BYTES = 64 << 20
# Bytes per message of an upload or of stdin: well under gRPC's 4 MiB default.
CHUNK_BYTES = 1 << 20
# The largest message the sandbox accepts: gRPC's default. A larger one is
# refused as RESOURCE_EXHAUSTED, which also means a busy gateway, so it would
# be retried in vain.
MAX_REQUEST_BYTES = 4 << 20
# A tunnel's bytes in flight per direction, unacknowledged, at most.
TUNNEL_WINDOW_BYTES = 4 << 20
# Bytes per TunnelData sent: small, so an interactive session's keystrokes
# never queue behind a bulk transfer's megabyte.
TUNNEL_CHUNK_BYTES = 64 << 10
# How long an open tunnel keeps retrying to reattach: under the 300 seconds
# a tunnel waits for a call before it ends.
TUNNEL_RESUME_GRACE_SEC = 280.0
# How long ``close`` waits for the sandbox to take the reset.
TUNNEL_CLOSE_GRACE_SEC = 5.0
# A gateway list, shared by the sandboxes of one client, is used up to this
# old; an older one is listed again.
PREPARED_LIST_MAX_AGE_SEC = 60.0
# Choosing a gateway within this long of the sandbox being reported ready, a
# gateway that answers but doesn't serve it yet is probed again after
# _QUICK_PROBE_* rather than after the call's backoff, for up to this long
# again: it may not have heard yet.
JUST_READY_SEC = 3.0
_QUICK_PROBE_INITIAL_SEC = 0.025
_QUICK_PROBE_MAX_SEC = 0.1
# While gateways not serving the sandbox yet are probed again, a serving
# gateway beyond the round-trip band of a nearer one that doesn't serve yet is
# taken only once this long has passed since the first serving answer: the
# nearer one likely serves within milliseconds, and every later call gains.
PREFER_NEAR_SEC = 0.25
# This long after the first gateway is chosen, every gateway is probed once
# more, and new calls move to one clearly nearer than the one in use. The
# first choice is made in a hurry, while a gateway's first probe of a new
# sandbox is slower because it must connect to it.
RECONSIDER_AFTER_SEC = 5.0
_STATUS_POLL_INITIAL_SEC = 0.1
_STATUS_POLL_MAX_SEC = 1.0

_RETRYABLE = frozenset({
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
})
_CHANNEL_OPTIONS: list[tuple[str, Any]] = [
    # Notice a dead connection to the gateway within ~40 s, even while a
    # stream waits on a process that prints nothing: pings go on without data
    # or calls, no more often than the gateways accept.
    ("grpc.keepalive_time_ms", 30_000),
    ("grpc.keepalive_timeout_ms", 10_000),
    ("grpc.http2.max_pings_without_data", 0),
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.max_receive_message_length", 16 << 20),
]

# A Probe refused for one of these is the answer for every gateway: the token,
# or the sandbox itself (gone, or ended). Any other failure is the gateway's.
_PROBE_REFUSALS = frozenset({
    grpc.StatusCode.UNAUTHENTICATED,
    grpc.StatusCode.PERMISSION_DENIED,
    grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.FAILED_PRECONDITION,
})
# A token the local clock says expires this soon after it arrives can't be
# right (tokens last minutes): the clocks disagree, so it is
# renewed this long after it arrived instead, by the local clock.
_SKEWED_TOKEN_LIFETIME_SEC = 300.0

_STATES = {
    pb.ExecStatus.STATE_STARTING: ExecState.STARTING,
    pb.ExecStatus.STATE_RUNNING: ExecState.RUNNING,
    pb.ExecStatus.STATE_ENDED: ExecState.ENDED,
}
_REASONS = {
    pb.EXIT_REASON_EXITED: ExitReason.EXITED,
    pb.EXIT_REASON_TERMINATED: ExitReason.TERMINATED,
    pb.EXIT_REASON_INTERRUPTED: ExitReason.INTERRUPTED,
    pb.EXIT_REASON_TIMED_OUT: ExitReason.TIMED_OUT,
}


# ============================================================ errors


class _GatewayUnavailable(Exception):
    """No gateway can serve the sandbox right now: retried like a transport
    failure."""


async def _api_request(
    client: Client,
    info: Callable[[], SandboxInfo],
    method: str,
    path: str,
    body: dict[str, object] | None = None,
    *,
    check_stopped: bool = True,
    send: Callable[[], Awaitable[Any]] | None = None,
) -> Any:
    """A request to Thunder's API that a call needs before it reaches the
    sandbox (a gateway token, the gateway list). What may pass is raised as
    ``_GatewayUnavailable``, so the call retries it within its grace period
    rather than failing at once: the API unreachable or unavailable, its rate
    limit, and the sandbox not ready. A sandbox that has stopped raises
    ``SandboxFailedError`` instead, if ``check_stopped``. A call sent early
    (``check_stopped`` false) raises any refusal as ``_GatewayUnavailable``:
    it then waits for the sandbox to start, which says why it didn't, and is
    sent again, meeting a refusal that remains. ``send``, if given, makes
    the request instead (a request shared with other callers)."""
    try:
        if send is not None:
            return await send()
        return await client._request(method, path, body)
    except (ConnectionError, ServiceUnavailableError, RateLimitError) as exc:
        raise _GatewayUnavailable(f"Thunder is unavailable: {exc}") from exc
    except ConflictError as exc:
        if exc.code != SANDBOX_NOT_READY:
            if not check_stopped:
                raise _GatewayUnavailable(f"sandbox {info().id}: {exc}") from exc
            raise
        sandbox_id = info().id
        if check_stopped and await _stopped(client, sandbox_id):
            raise SandboxFailedError(f"sandbox {sandbox_id} is no longer running") from exc
        raise _GatewayUnavailable(f"sandbox {sandbox_id} is not ready: {exc}") from exc
    except ThunderError as exc:
        if not check_stopped:
            raise _GatewayUnavailable(f"sandbox {info().id}: {exc}") from exc
        raise


async def _stopped(client: Client, sandbox_id: str) -> bool:
    """Whether the API reports the sandbox stopped; False if it can't be
    asked right now, so the call retries."""
    try:
        response = await client._request("GET", f"/sandboxes/{quote(sandbox_id, safe='')}")
    except (ConnectionError, ServiceUnavailableError, RateLimitError):
        return False
    return SandboxStatus(str(response.get("status", "unknown"))).terminal


def _error(exc: grpc.aio.AioRpcError, what: str) -> ThunderError:
    """The SDK's exception for a call the server refused; ``code`` is the
    gRPC status's name, such as ``FAILED_PRECONDITION``."""
    code, detail = exc.code(), exc.details() or exc.code().name
    message, name = f"{what}: {detail}", code.name
    if code in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.OUT_OF_RANGE):
        return InvalidRequestError(message, code=name)
    if code is grpc.StatusCode.NOT_FOUND:
        return NotFoundError(message, code=name)
    if code in (grpc.StatusCode.ALREADY_EXISTS, grpc.StatusCode.ABORTED):
        return ConflictError(message, code=name)
    if code in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED):
        return AuthenticationError(message, code=name)
    if code is grpc.StatusCode.UNIMPLEMENTED:
        return UnsupportedFeatureError(message, code=name)
    if code in _RETRYABLE:
        return ConnectionError(message, code=name)
    return SandboxFailedError(message, code=name)


def _parse_time(value: object) -> datetime:
    """An RFC 3339 time from the API (up to nanoseconds, ``Z`` for UTC)."""
    try:
        return parse_time(str(value))
    except ValueError as exc:
        raise SandboxFailedError(f"Thunder returned an invalid time: {value!r}") from exc


# ============================================================ token


class _TokenSource:
    """The gateway token for one sandbox, cached until shortly before it
    expires. The API issues it to callers with the workspace developer role.

    Its lifetime is measured on the local monotonic clock from when it
    arrives, so a local clock set wrong can't have every call fetch a new
    one. One set behind Thunder's keeps a token past its expiry, and the call
    it fails renews it (see ``_Retry``)."""

    def __init__(
        self,
        client: Client,
        info: Callable[[], SandboxInfo],
    ) -> None:
        self._client = client
        self._info = info
        self._token: str | None = None
        # On time.monotonic(): when to fetch the next, and when it expires.
        self._renew_at = 0.0
        self._expires_at = 0.0
        self._lock = asyncio.Lock()

    async def get(self, *, renew: bool = False, early: bool = False) -> str:
        """The token; ``renew`` fetches a new one, as after a refusal. A
        scheduled renewal that can't be made yet keeps the current token while
        it is still valid, and the next call tries again. ``early``: for a
        call sent before the sandbox is known ready (see ``_api_request``)."""
        async with self._lock:
            if self._token is None or renew or time.monotonic() >= self._renew_at:
                try:
                    await self._fetch(early=early)
                except _GatewayUnavailable:
                    if renew or self._token is None or time.monotonic() >= self._expires_at:
                        raise
            assert self._token is not None
            return self._token

    async def prefetch(self) -> None:
        """Fetch the token ahead of the first call, while the sandbox may still
        be starting. Any failure is left to that call, which fetches it again:
        an API that issues tokens only for a ready sandbox refuses this one
        (``SANDBOX_NOT_READY``)."""
        async with self._lock:
            if self._token is None:
                with contextlib.suppress(Exception):
                    await self._fetch(ahead=True)

    async def _fetch(self, *, ahead: bool = False, early: bool = False) -> None:
        info = self._info()
        body: dict[str, object] = {"sandboxId": info.id}
        if info.workspace_id != MAIN_WORKSPACE_ID:
            body["workspaceId"] = info.workspace_id
        path = "/sandbox-gateway/token"
        if ahead:
            # Not through _api_request: a refusal for a sandbox still
            # starting is expected here, and needs no check that it stopped.
            response = await self._client._request("POST", path, body)
        else:
            response = await _api_request(
                self._client, self._info, "POST", path, body, check_stopped=not early
            )
        token = response.get("token")
        if not isinstance(token, str) or not token:
            raise SandboxFailedError("Thunder did not return a gateway token")
        if response.get("sandboxId") not in (None, info.id):
            raise SandboxFailedError("Thunder returned a gateway token for another sandbox")
        lifetime = (_parse_time(response.get("expiresAt")) - datetime.now(timezone.utc)).total_seconds()
        if lifetime <= 2 * TOKEN_REFRESH_MARGIN_SEC:
            lifetime = _SKEWED_TOKEN_LIFETIME_SEC
        self._token = token
        self._expires_at = time.monotonic() + lifetime
        self._renew_at = self._expires_at - TOKEN_REFRESH_MARGIN_SEC


# ============================================================ gateways


@dataclass(frozen=True)
class _Gateways:
    addresses: tuple[str, ...]
    ca_bundle: bytes | None  # None: the gateways serve plaintext
    server_name: str | None


def _parse_gateways(response: dict[str, Any]) -> _Gateways:
    """The API's gateway list; ``_GatewayUnavailable`` if it lists none."""
    addresses = tuple(
        str(item["address"])
        for item in response.get("gateways") or []
        if isinstance(item, dict) and item.get("address")
    )
    if not addresses:
        raise _GatewayUnavailable("Thunder listed no gateway")
    ca = response.get("caBundle")
    return _Gateways(
        addresses,
        ca.encode() if isinstance(ca, str) and ca else None,
        str(response.get("serverName") or "") or None,
    )


class _GatewayList:
    """The gateway list the sandboxes of one client share, with when it was
    listed (time.monotonic(), when the request was sent). Listed by the
    first sandbox that needs it; one that needs it while it is being listed
    waits for that answer, failure included, rather than listing it too. A
    list older than ``PREPARED_LIST_MAX_AGE_SEC``, or one ``forget`` was
    called for, is listed again."""

    def __init__(self) -> None:
        self._listed: tuple[float, _Gateways] | None = None
        self._listing: asyncio.Task[tuple[float, _Gateways]] | None = None

    async def get(self, client: Client) -> tuple[float, _Gateways]:
        listed = self._listed
        if listed is not None and time.monotonic() - listed[0] <= PREPARED_LIST_MAX_AGE_SEC:
            return listed
        listing = self._listing
        if listing is None or listing.get_loop() is not asyncio.get_running_loop():
            listing = self._listing = asyncio.ensure_future(self._list(client))
            # Retrieved even if every sandbox waiting on it was cancelled.
            listing.add_done_callback(lambda done: done.cancelled() or done.exception())
        # A caller cancelled doesn't cancel the others' answer.
        return await asyncio.shield(listing)

    async def _list(self, client: Client) -> tuple[float, _Gateways]:
        try:
            sent_at = time.monotonic()
            listed = (sent_at, _parse_gateways(await client._request("GET", "/sandbox-gateway/gateways")))
            self._listed = listed
            return listed
        finally:
            if self._listing is asyncio.current_task():
                self._listing = None

    def forget(self, gateways: _Gateways) -> None:
        """No gateway of ``gateways`` could be connected to, or served the
        sandbox: the next sandbox to need the list lists it again, unless a
        newer one has been listed meanwhile."""
        if self._listed is not None and self._listed[1] is gateways:
            self._listed = None


# The gateway list of each client (see _GatewayList).
_gateway_lists: weakref.WeakKeyDictionary[Client, _GatewayList] = weakref.WeakKeyDictionary()


def _gateway_list(client: Client) -> _GatewayList:
    gateways = _gateway_lists.get(client)
    if gateways is None:
        gateways = _gateway_lists[client] = _GatewayList()
    return gateways


@dataclass(eq=False)
class _Connection:
    address: str
    channel: grpc.aio.Channel
    sandbox: pb_grpc.GuestDaemonStub
    gateway: pb_grpc.GatewayStub
    # Calls and open streams using it. Closing a channel cancels its calls
    # (they raise CancelledError, not an RPC error), so a dropped connection
    # is closed only once the last of them is done.
    users: int = 0
    dropped: bool = False
    # Notices the gateway letting the connection go; see ``_watch``.
    watcher: asyncio.Task[None] | None = None
    # From ``_open_all``: when it started connecting (time.monotonic()), and
    # how long its TCP and TLS handshakes took from then (None: not done
    # within PROBE_TIMEOUT_SEC).
    opened_at: float = 0.0
    handshake: asyncio.Task[float | None] | None = None


@dataclass(frozen=True)
class _Prepared:
    """What ``prepare`` got ready for the first call."""

    listed_at: float  # time.monotonic()
    gateways: _Gateways
    connections: list[_Connection]


@dataclass(frozen=True)
class _Probe:
    connection: _Connection
    total_sec: float  # client → gateway → sandbox
    load: int
    serving: bool


# Channels still open, and the bridge that closes them when it stops. An open
# grpc.aio channel can block interpreter exit (seen with grpcio 1.66).
_open_channels: weakref.WeakSet[grpc.aio.Channel] = weakref.WeakSet()
_closing_bridge: weakref.ref[AsyncBridge] | None = None


def _close_at_exit(channel: grpc.aio.Channel) -> None:
    """Close ``channel`` when the bridge stops, if nothing closed it first.
    Called on the bridge, where every channel is made."""
    global _closing_bridge
    _open_channels.add(channel)
    owner = bridge()
    if _closing_bridge is None or _closing_bridge() is not owner:
        owner.add_cleanup(_close_open_channels)
        _closing_bridge = weakref.ref(owner)


async def _close_open_channels() -> None:
    for channel in list(_open_channels):
        with contextlib.suppress(Exception):
            await channel.close(grace=None)
    # Free channels only garbage refers to, such as a failed call's, whose
    # exception and frames form a cycle, while the loop still runs: one freed
    # during interpreter shutdown hangs it, waiting on gRPC's poller thread.
    gc.collect()


def _open(address: str, gateways: _Gateways) -> _Connection:
    if gateways.ca_bundle is None:
        channel = grpc.aio.insecure_channel(address, options=_CHANNEL_OPTIONS)
    else:
        # The certificate is checked against the listed name, not the address.
        options = list(_CHANNEL_OPTIONS)
        if gateways.server_name:
            options += [
                ("grpc.ssl_target_name_override", gateways.server_name),
                ("grpc.default_authority", gateways.server_name),
            ]
        credentials = grpc.ssl_channel_credentials(root_certificates=gateways.ca_bundle)
        channel = grpc.aio.secure_channel(address, credentials, options=options)
    _close_at_exit(channel)
    return _Connection(
        address,
        channel,
        pb_grpc.GuestDaemonStub(channel),  # type: ignore[no-untyped-call]
        pb_grpc.GatewayStub(channel),  # type: ignore[no-untyped-call]
    )


def _open_all(gateways: _Gateways) -> list[_Connection]:
    """A connection to every gateway, each already connecting: the TCP and
    TLS handshakes go on while the caller does other things."""
    opened_at = time.monotonic()
    connections = [_open(address, gateways) for address in gateways.addresses]
    for connection in connections:
        connection.channel.get_state(try_to_connect=True)
        connection.opened_at = opened_at
        connection.handshake = asyncio.ensure_future(_handshake_sec(connection.channel, opened_at))
    return connections


async def _handshake_sec(channel: grpc.aio.Channel, started: float) -> float | None:
    """How long after ``started`` (time.monotonic()), when it was told to
    connect, ``channel`` is connected: the TCP and TLS handshakes, a few
    round trips to its gateway. None if it isn't within ``PROBE_TIMEOUT_SEC``
    from now, or is closed first."""
    try:
        await asyncio.wait_for(channel.channel_ready(), PROBE_TIMEOUT_SEC)
    except Exception:  # noqa: BLE001 - a timeout, or a channel closed meanwhile
        return None
    return time.monotonic() - started


async def _nearest_by_handshake(connections: list[_Connection]) -> _Connection | None:
    """For a sandbox no gateway can probe yet: the connection whose
    handshakes took least, of those done within the round-trip band of the
    first (see ``_band``); None if none connected. Doesn't wait for the
    slowest. One that hadn't connected in time when last asked (as after a
    first call that came long after ``prepare``) is waited for again, its
    time still counted from when it started connecting."""
    pending: dict[asyncio.Task[float | None], _Connection] = {}
    for connection in connections:
        task = connection.handshake
        if task is None:
            continue
        if task.done() and task.result() is None:
            task = asyncio.ensure_future(_handshake_sec(connection.channel, connection.opened_at))
            connection.handshake = task
        pending[task] = connection
    timed: list[tuple[float, _Connection]] = []
    while pending:
        timeout = None
        if timed:
            # Those still connecting count while they could yet fall within
            # the band of the nearest so far, on the clock the handshakes
            # are timed on: from when the connections started.
            best, nearest = min(timed, key=lambda answer: answer[0])
            timeout = nearest.opened_at + _band(best) - time.monotonic()
            if timeout <= 0:
                break
        done, _ = await asyncio.wait(pending, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        if not done:
            break
        for task in done:
            connection = pending.pop(task)
            seconds = task.result()
            if seconds is not None:
                timed.append((seconds, connection))
    if not timed:
        return None
    return min(timed, key=lambda answer: answer[0])[1]


def _band(best_sec: float) -> float:
    """The largest round trip as near as ``best_sec``: see RTT_BAND_ABS_SEC."""
    return best_sec + max(RTT_BAND_ABS_SEC, RTT_BAND_REL * best_sec)


def _decide_at(
    answers: dict[_Connection, tuple[_Probe, float]], first_serving: float, *, reprobing: bool
) -> float:
    """When, on time.monotonic(), to choose among ``answers`` (each probe
    with when it arrived; at least one serving): the width of the nearest
    serving gateway's round-trip band after its answer, the time a gateway
    within that band may take to answer too. While gateways not serving yet
    are probed again (``reprobing``) and one of them is clearly nearer than
    every serving one, no sooner than ``PREFER_NEAR_SEC`` after the first
    serving answer."""
    probe, arrived = min(
        (answer for answer in answers.values() if answer[0].serving), key=lambda answer: answer[0].total_sec
    )
    at = arrived + _band(probe.total_sec) - probe.total_sec
    nearest = min(answer[0].total_sec for answer in answers.values())
    if reprobing and probe.total_sec > _band(nearest):
        at = max(at, first_serving + PREFER_NEAR_SEC)
    return at


def _choose(probes: list[_Probe], rng: random.Random | None = None) -> _Probe | None:
    """A serving gateway: the nearest first, then the less loaded, at random.

    Overloaded gateways are left out. Of the rest, those within the round-trip
    band of the nearest are candidates; two of them are drawn at random and
    the less loaded taken (the "power of two choices"), so clients probing at
    once spread out instead of all taking the same gateway. Never overloaded:
    see OVERLOAD_FACTOR."""
    serving = [probe for probe in probes if probe.serving]
    if not serving:
        return None
    least = min(probe.load for probe in serving)
    ceiling = least * OVERLOAD_FACTOR + LOAD_FLOOR_BYTES
    usable = [probe for probe in serving if probe.load <= ceiling]
    band = _band(min(probe.total_sec for probe in usable))
    candidates = [probe for probe in usable if probe.total_sec <= band]
    if len(candidates) == 1:
        return candidates[0]
    # Drawn independently, so with two candidates the busier one is still
    # taken one time in four, and clients spread across both.
    draw = rng.choice if rng is not None else random.choice
    first, second = draw(candidates), draw(candidates)
    return second if second.load < first.load else first


# ============================================================ channel


class GRPCChannel(ExecutionChannel):
    """Commands and files of a sandbox over gRPC, through one of Thunder's
    gateways. Every field of every request is supported, as the protocol
    defines it."""

    name = "grpc"
    kind = "a sandbox"
    exec_support: ClassVar = {
        field: SUPPORTED
        for field in (
            "workdir", "env", "user", "group", "umask", "pty", "pty_rows", "pty_cols",
            "pty_term", "stdin", "capture_stdout", "capture_stderr", "retain",
            "timeout_sec", "grace_period_sec",
        )
    }
    upload_support: ClassVar = {
        "options.contents_only": SUPPORTED,
        "options.timeout_sec": SUPPORTED,
        "user": SUPPORTED,
        "group": SUPPORTED,
    }
    download_support: ClassVar = {
        "options.contents_only": SUPPORTED,
        "options.timeout_sec": SUPPORTED,
    }

    def __init__(self, client: Client, info: Callable[[], SandboxInfo]) -> None:
        self._client = client
        self._info = info
        self._tokens = _TokenSource(client, info)
        self._connection: _Connection | None = None
        # Dropped connections that calls are still using.
        self._retired: set[_Connection] = set()
        self._connect_lock = asyncio.Lock()
        self._tunnels: weakref.WeakSet[_GRPCTunnel] = weakref.WeakSet()
        # prepare's work: its tasks, and what the first _select takes.
        self._preparing: tuple[asyncio.Task[None], asyncio.Task[None]] | None = None
        self._prepared: _Prepared | None = None
        # When, on time.monotonic(), the sandbox was seen becoming ready, and
        # the token and gateway sandbox_ready then asks for.
        self._ready_at: float | None = None
        self._readying: tuple[asyncio.Task[None], asyncio.Task[None]] | None = None
        # The gateway list the last choice was made from, and the one later
        # comparison of the gateways (see _reconsider).
        self._gateways: _Gateways | None = None
        self._reconsidering: asyncio.Task[None] | None = None
        # While calls are sent early (see send_early): how a call the sandbox
        # didn't serve waits for it to start, and what to tell once it has
        # served one.
        self._until_started: Callable[[], Awaitable[None]] | None = None
        self._on_served: Callable[[], None] | None = None
        # close() was called: calls still out fail (see _raise_if_closed).
        self._closed = False

    @property
    def early(self) -> bool:
        """Whether calls are sent before the sandbox is known to be ready."""
        return self._until_started is not None

    def send_early(
        self, until_started: Callable[[], Awaitable[None]], on_served: Callable[[], None]
    ) -> None:
        """Send calls at once, while the sandbox is still starting: the gateway
        holds a call until the sandbox can serve it. The first call the
        sandbox answers ends this, and ``on_served`` is called. A call that
        fails otherwise awaits ``until_started``, which waits for the sandbox
        to start through the API and raises if it didn't, and is then sent
        again, under the same IDs; this ends it too. Prepares the channel
        (``prepare``) for the first call."""
        self._until_started, self._on_served = until_started, on_served
        self.prepare()

    def prepare(self) -> None:
        """Start, in the background, what the first call needs, while the
        sandbox is still starting: the gateway list, a connection to each
        gateway, and the token. Nothing waits on it, and a part that fails
        is done again by the first call, as without it. ``close`` stops it."""
        if self._preparing is None:
            self._preparing = (
                asyncio.ensure_future(self._prepare_gateways()),
                asyncio.ensure_future(self._tokens.prefetch()),
            )

    def sandbox_ready(self) -> None:
        """The sandbox was just seen becoming ready: the token, if ``prepare``
        couldn't get it, is asked for at once, and a gateway chosen, in the
        background, so the first call finds both. For ``JUST_READY_SEC``, a
        gateway not serving the sandbox yet is probed again at once. Anything
        that fails here is done again by the first call. Calls are no longer
        sent early (``send_early``)."""
        self._until_started = self._on_served = None
        self._ready_at = time.monotonic()
        if self._readying is None:
            self._readying = (
                asyncio.ensure_future(self._tokens.prefetch()),
                asyncio.ensure_future(self._choose_now()),
            )
        self._start_reconsidering()

    def _served(self) -> None:
        """A call was served: if calls were sent early, the sandbox is ready."""
        if self._until_started is None:
            return
        on_served = self._on_served
        self._until_started = self._on_served = None
        self._ready_at = time.monotonic()
        self._start_reconsidering()
        if on_served is not None:
            on_served()

    async def _fall_back(self) -> None:
        """For a call sent early that the sandbox didn't serve, or one that
        must not be sent early: wait for the sandbox to start through the
        API, which raises if it didn't; calls are then sent as on a ready
        sandbox."""
        until_started = self._until_started
        if until_started is None:
            return  # another call ended the early sending meanwhile
        await until_started()
        if self._until_started is until_started:
            self.sandbox_ready()

    async def _choose_now(self) -> None:
        with contextlib.suppress(Exception):
            await self._release(await self._acquire())

    async def _prepare_gateways(self) -> None:
        try:
            listed_at, gateways = await self._list_gateways()
        except Exception:  # noqa: BLE001 - the first call lists them again, and reports why
            return
        # Kept at once, with no await between: close() finds what was opened.
        self._prepared = _Prepared(listed_at, gateways, _open_all(gateways))

    async def _take_prepared(self) -> _Prepared | None:
        """What ``prepare`` got ready, once, if it is recent enough; a listing
        still under way is waited for rather than made again."""
        if self._preparing is not None:
            listing = self._preparing[0]
            if not listing.done():
                await asyncio.wait({listing})
        prepared, self._prepared = self._prepared, None
        if prepared is not None and time.monotonic() - prepared.listed_at > PREPARED_LIST_MAX_AGE_SEC:
            for connection in prepared.connections:
                await connection.channel.close(grace=None)
            return None
        return prepared

    @property
    def _sandbox_id(self) -> str:
        return self._info().id

    # ------------------------------------------------------------ plumbing

    async def _metadata(self) -> tuple[tuple[str, str], ...]:
        return (("authorization", f"Bearer {await self._tokens.get(early=self.early)}"),)

    async def _acquire(self) -> _Connection:
        """The gateway connection, choosing a gateway if there is none, held
        until ``_release``."""
        async with self._connect_lock:
            if self._closed:
                # A call retried after close() doesn't connect again.
                raise self._closed_error()
            if self._connection is None:
                self._connection = await self._select()
                if not self.early:
                    self._start_reconsidering()
            self._connection.users += 1
            return self._connection

    def _start_reconsidering(self) -> None:
        """The later comparison of the gateways, once, from the first
        gateway chosen for a ready sandbox: a sandbox still starting has none
        serving it to compare."""
        if self._reconsidering is None and self._connection is not None:
            self._reconsidering = asyncio.ensure_future(self._reconsider(self._connection))

    async def _release(self, connection: _Connection) -> None:
        connection.users -= 1
        if connection.dropped and connection.users == 0:
            self._retired.discard(connection)
            await connection.channel.close(grace=None)

    async def _drop(self, connection: _Connection) -> None:
        """Stop giving out ``connection``; it is closed once no call uses it."""
        if self._connection is connection:
            self._connection = None
        connection.dropped = True
        # Kept until closed, so close() finds it if this is cancelled.
        self._retired.add(connection)
        if connection.users == 0:
            await connection.channel.close(grace=None)
            self._retired.discard(connection)

    @contextlib.asynccontextmanager
    async def _using(self) -> AsyncIterator[tuple[_Connection, tuple[tuple[str, str], ...]]]:
        """The gateway connection and the call's metadata, for one call."""
        connection = await self._acquire()
        try:
            yield connection, await self._metadata()
        except asyncio.CancelledError:
            self._raise_if_closed()
            raise
        finally:
            await self._release(connection)

    def _raise_if_closed(self) -> None:
        """For a call that just raised CancelledError: if the channel was
        closed (the sandbox was stopped), it failed, and the caller gets why.
        Closing a connection cancels its calls, and the caller's own task
        must not look cancelled. A caller that cancelled the call itself
        still gets CancelledError (on Python 3.10, only when the channel is
        still open)."""
        if not self._closed:
            return
        cancelling = getattr(asyncio.current_task(), "cancelling", None)  # Python 3.11+
        if cancelling is not None and cancelling():
            return
        raise self._closed_error() from None

    def _closed_error(self) -> SandboxFailedError:
        info = self._info()
        if info.status.terminal:
            return SandboxFailedError(f"sandbox {info.id} was stopped (status: {info.status.value})")
        return SandboxFailedError(f"sandbox {info.id}: its connection was closed")

    async def _list_gateways(self) -> tuple[float, _Gateways]:
        """The gateway list this client's sandboxes share, and when it was
        listed (see ``_GatewayList``)."""
        # The API reports no gateway ready (GATEWAYS_UNAVAILABLE) as
        # unavailable, which is retried like any gateway outage.
        shared = _gateway_list(self._client)
        listed: tuple[float, _Gateways] = await _api_request(
            self._client,
            self._info,
            "GET",
            "/sandbox-gateway/gateways",
            check_stopped=not self.early,
            send=lambda: shared.get(self._client),
        )
        return listed

    def _just_ready(self) -> bool:
        return self._ready_at is not None and time.monotonic() - self._ready_at < JUST_READY_SEC

    async def _probe_all(
        self,
        connections: list[_Connection],
        metadata: tuple[tuple[str, str], ...],
        *,
        quick_sec: float = 0.0,
    ) -> tuple[_Probe | None, list[BaseException]]:
        """The gateway chosen among ``connections`` (None if none serves the
        sandbox), and the refusals.

        All are probed at once, and the choice is made without waiting for
        the slowest: once a gateway serves the sandbox, the others get until
        ``_decide_at`` to answer too, and those still out are cancelled. For
        ``quick_sec``, a gateway that answers but doesn't serve the sandbox
        yet is probed again after ``_QUICK_PROBE_*``, and its answer kept if
        one of those probes goes unanswered; one that never answered is no
        nearer to answering, and isn't. A refusal stops the probing again:
        it is the answer only if no gateway serves the sandbox."""
        # Each gateway's latest answer, and when it arrived.
        answers: dict[_Connection, tuple[_Probe, float]] = {}
        refusals: list[BaseException] = []
        pending: dict[asyncio.Task[_Probe | None], _Connection] = {}
        delays: dict[_Connection, float] = {}

        def probe(connection: _Connection, delay: float = 0.0) -> None:
            pending[asyncio.ensure_future(self._probe_after(delay, connection, metadata))] = connection

        for connection in connections:
            probe(connection)
        quick_until = time.monotonic() + quick_sec
        first_serving: float | None = None
        try:
            while pending:
                timeout = None
                if first_serving is not None:
                    reprobing = not refusals and time.monotonic() < quick_until
                    timeout = _decide_at(answers, first_serving, reprobing=reprobing) - time.monotonic()
                    if timeout <= 0:
                        break
                done, _ = await asyncio.wait(pending, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
                now = time.monotonic()
                for task in done:
                    connection = pending.pop(task)
                    try:
                        answer = task.result()
                    except Exception as exc:  # noqa: BLE001 - a refusal, raised by the caller if nothing serves
                        answers.pop(connection, None)
                        refusals.append(exc)
                        continue
                    if answer is None:
                        # A gateway that answered before (not serving yet)
                        # keeps that answer, and is probed again.
                        if connection not in answers:
                            continue
                    else:
                        answers[connection] = (answer, now)
                    if answer is not None and answer.serving:
                        if first_serving is None:
                            first_serving = now
                    elif not refusals and now < quick_until:
                        delay = delays.get(connection, _QUICK_PROBE_INITIAL_SEC)
                        delays[connection] = min(_QUICK_PROBE_MAX_SEC, delay * 2.0)
                        probe(connection, delay)
        finally:
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.wait(pending)
        return _choose([probe for probe, _ in answers.values()]), refusals

    async def _probe_after(
        self, delay: float, connection: _Connection, metadata: tuple[tuple[str, str], ...]
    ) -> _Probe | None:
        if delay > 0:
            await asyncio.sleep(delay)
        return await self._probe(connection, metadata)

    async def _select(self) -> _Connection:
        prepared = await self._take_prepared()
        if prepared is not None:
            gateways, connections = prepared.gateways, prepared.connections
        else:
            # Connecting while the token is fetched.
            _, gateways = await self._list_gateways()
            connections = _open_all(gateways)
        if self.early:
            return await self._select_early(gateways, connections)
        chosen: _Probe | None = None
        quick_sec = JUST_READY_SEC if self._just_ready() else 0.0
        try:
            metadata = await self._metadata()
            # A gateway that refused, while another serves the sandbox, is
            # left out: a refusal is the answer only when no gateway serves it.
            chosen, refusals = await self._probe_all(connections, metadata, quick_sec=quick_sec)
        finally:
            for connection in connections:
                if chosen is None or connection is not chosen.connection:
                    await connection.channel.close(grace=None)
        if chosen is None:
            if refusals:
                # The token, which the caller's retry renews once, or the
                # sandbox itself (gone, or ended), which fails the call.
                raise refusals[0]
            # Perhaps a list from before the gateways changed: the retry
            # lists them again.
            _gateway_list(self._client).forget(gateways)
            raise _GatewayUnavailable(
                f"sandbox {self._sandbox_id}: no gateway can reach it (it may still be starting)"
            )
        self._gateways = gateways
        self._watch(chosen.connection)
        return chosen.connection

    async def _select_early(self, gateways: _Gateways, connections: list[_Connection]) -> _Connection:
        """The gateway for calls sent while the sandbox starts: no gateway can
        probe it yet (one waits for the sandbox to reach it first), so the
        nearest by its handshakes, without probing. The call that follows
        is held there until the sandbox can serve it."""
        chosen: _Connection | None = None
        try:
            chosen = await _nearest_by_handshake(connections)
        finally:
            for connection in connections:
                if connection is not chosen:
                    await connection.channel.close(grace=None)
        if chosen is None:
            _gateway_list(self._client).forget(gateways)
            raise _GatewayUnavailable(f"sandbox {self._sandbox_id}: no gateway could be connected to")
        self._gateways = gateways
        self._watch(chosen)
        return chosen

    async def _reconsider(self, current: _Connection) -> None:
        """Once, ``RECONSIDER_AFTER_SEC`` after the first choice: probe every
        gateway again, and have new calls use another one if it is clearly
        nearer than ``current``, beyond the round-trip band. Calls and streams
        using ``current`` finish there; it is closed after the last. Nothing
        here fails a call: what goes wrong leaves ``current`` in use."""
        await asyncio.sleep(RECONSIDER_AFTER_SEC)
        gateways = self._gateways
        if gateways is None or self._connection is not current:
            return
        others = [_open(address, gateways) for address in gateways.addresses if address != current.address]
        for connection in others:
            connection.channel.get_state(try_to_connect=True)
        switched: _Connection | None = None
        try:
            metadata = await self._metadata()
            now, *results = await asyncio.gather(
                *(self._probe(connection, metadata) for connection in [current, *others]),
                return_exceptions=True,
            )
            if not isinstance(now, _Probe) or not now.serving:
                return
            # Judged with the gateway in use, so the load limit counts it.
            better = _choose([now, *(result for result in results if isinstance(result, _Probe))])
            if (
                better is None
                or better.connection is current
                or now.total_sec <= _band(better.total_sec)
            ):
                return
            async with self._connect_lock:
                if self._connection is not current:
                    return
                switched = better.connection
                self._connection = switched
                self._watch(switched)
                await self._drop(current)
        except Exception:  # noqa: BLE001 - the gateway in use stays, as chosen
            return
        finally:
            for connection in others:
                if connection is not switched:
                    await connection.channel.close(grace=None)

    def _watch(self, connection: _Connection) -> None:
        """Choose again once the gateway lets ``connection`` go: one shutting
        down or rebalancing sends GOAWAY, which leaves the channel idle. The
        next call then probes the gateways again, rather than reconnecting
        to the one that let it go."""

        async def watch() -> None:
            state = connection.channel.get_state()
            while state not in (grpc.ChannelConnectivity.IDLE, grpc.ChannelConnectivity.SHUTDOWN):
                await connection.channel.wait_for_state_change(state)
                state = connection.channel.get_state()
            if state is grpc.ChannelConnectivity.IDLE and not connection.dropped:
                async with self._connect_lock:
                    await self._drop(connection)

        connection.watcher = asyncio.ensure_future(watch())

    async def _probe(
        self,
        connection: _Connection,
        metadata: tuple[tuple[str, str], ...],
    ) -> _Probe | None:
        """One gateway's Probe for this sandbox, or None if it can't be reached
        in time. A refusal every gateway would give
        (``_PROBE_REFUSALS``) is raised as it came: the caller's retry renews
        a refused token, and fails at once for a sandbox that is gone or has
        ended. The connection
        is left open: other calls may be using it, and the caller decides what
        becomes of it.

        The clock starts once the channel is connected, so the round trip
        leaves out the TCP and TLS handshakes."""
        deadline = time.monotonic() + PROBE_TIMEOUT_SEC
        try:
            await asyncio.wait_for(connection.channel.channel_ready(), PROBE_TIMEOUT_SEC)
        except asyncio.TimeoutError:
            return None
        started = time.monotonic()
        try:
            reply = await connection.gateway.Probe(
                pb.ProbeRequest(sandbox_id=self._sandbox_id),
                metadata=metadata,
                timeout=max(0.0, deadline - started),
            )
        except grpc.aio.AioRpcError as exc:
            if exc.code() in _PROBE_REFUSALS:
                raise
            return None
        to_gateway = max(0.0, time.monotonic() - started - reply.server_time_sec)
        return _Probe(connection, to_gateway + reply.backend_rtt_sec, reply.load, reply.serving)

    async def _recover(self) -> bool:
        """After a transport failure: probe the gateway in use, and drop it
        if that probe fails too; with none in use, choose one. Return whether
        a gateway serving the sandbox is in use afterwards. Calls still using
        a dropped gateway are left to finish, or to fail and retry, on their
        own. Raises, as the call's failure, once the channel is closed."""
        async with self._connect_lock:
            if self._closed:
                raise self._closed_error()
            connection = self._connection
            if connection is not None:
                try:
                    probe = await self._probe(connection, await self._metadata())
                except (grpc.aio.AioRpcError, ThunderError, _GatewayUnavailable):
                    probe = None
                if probe is not None and probe.serving:
                    return True
                await self._drop(connection)
            try:
                self._connection = await self._select()
            except (grpc.aio.AioRpcError, ThunderError, _GatewayUnavailable):
                # The next call chooses again and reports the cause.
                return False
            return True

    async def _unary(self, what: str, call: Callable[[_Connection, Any], Awaitable[T]]) -> T:
        """Run ``call(connection, metadata)``, retrying transport failures; every
        unary call here is idempotent."""
        retry = _Retry(self, what)
        while True:
            try:
                async with self._using() as (connection, metadata):
                    retry.connected()
                    reply = await call(connection, metadata)
            except (grpc.aio.AioRpcError, _GatewayUnavailable) as exc:
                await retry.failed(exc)
            else:
                self._served()
                return reply

    def _exec_id_request(self, message: Callable[..., T], exec_id: str, **fields: Any) -> T:
        return message(sandbox_id=self._sandbox_id, exec_id=exec_id, **fields)

    async def _status(self, exec_id: str) -> ExecStatus:
        reply = await self._unary(
            f"status of process {exec_id}",
            lambda c, md: c.sandbox.Status(self._exec_id_request(pb.StatusRequest, exec_id), metadata=md),
        )
        return _status_from_pb(exec_id, reply)

    # ------------------------------------------------------------ processes

    async def _exec(self, request: ExecRequest) -> ExecHandle:
        message = _exec_request(self._sandbox_id, request)
        if (size := message.ByteSize()) > MAX_REQUEST_BYTES:
            raise InvalidRequestError(
                f"process {request.exec_id}'s command, environment and working "
                f"directory take {size} bytes, over the {MAX_REQUEST_BYTES} a "
                "request can carry: pass large data through stdin or a file"
            )
        reply = await self._unary(
            f"start process {request.exec_id}",
            lambda c, md: c.sandbox.Exec(message, metadata=md),
        )
        return _DirectHandle(
            self,
            request.exec_id,
            _status_from_pb(request.exec_id, reply),
            pty=request.pty,
            stdin=request.pty or request.stdin,
            captured={"stdout": request.capture_stdout, "stderr": request.capture_stderr},
        )

    async def _attach(self, exec_id: str) -> ExecHandle:
        return _DirectHandle(self, exec_id, await self._status(exec_id))

    async def _attach_image_command(self) -> ExecHandle:
        return _DirectHandle(
            self, IMAGE_COMMAND_ID, await self._status(IMAGE_COMMAND_ID), read_only=True
        )

    # ------------------------------------------------------------ transfers

    async def _upload(self, request: UploadRequest) -> TransferResult:
        await self._started_for(request.options.timeout_sec)
        return await _within(
            self._upload_now(request),
            request.options.timeout_sec,
            f"upload to sandbox {self._sandbox_id}",
        )

    async def _started_for(self, timeout_sec: float | None) -> None:
        """A transfer's ``timeout_sec`` bounds the transfer, not the sandbox's
        start: one with a timeout, while calls are sent early, waits for the
        sandbox to start first."""
        if timeout_sec is not None and self.early:
            await self._fall_back()

    async def _upload_now(self, request: UploadRequest) -> TransferResult:
        source = request.local_path
        contents_only = request.options.contents_only
        check_upload_source(source, contents_only=contents_only)
        what = f"upload to sandbox {self._sandbox_id}"
        opening = pb.UploadRequest(
            sandbox_id=self._sandbox_id,
            transfer_id=uuid.uuid4().hex,
            destination=os.fsencode(request.destination),
            contents_only=contents_only,
            name=b"" if contents_only else os.fsencode(source.name),
            **_account(request.user, request.group),
        )
        # Spooled first: a resumed upload must send the same bytes, which
        # reading the source again wouldn't promise.
        with tempfile.TemporaryFile(prefix=STAGE_PREFIX) as spool:
            await asyncio.to_thread(
                write_upload_archive, source, spool, directory_times=False  # type: ignore[arg-type]
            )
            size = spool.tell()
            opening.size = size
            meter = request.meter
            if meter is not None:
                meter.transferring(size)
            # OUT_OF_RANGE: the sandbox has less than it said (it restarted
            # since): ask again where to resume, like after any failure.
            retry = _Retry(self, what, resumable=frozenset({grpc.StatusCode.OUT_OF_RANGE}))
            offset: int | None = 0
            # The furthest the sandbox has confirmed. Only passing it is
            # progress: asking again and hearing the same offset is not, or
            # a data call that keeps failing would retry forever.
            confirmed = 0
            while True:
                try:
                    async with self._using() as (connection, metadata):
                        retry.connected()
                        messages = (
                            # After a failure: the request alone reports where to resume.
                            _messages([pb.UploadMessage(request=opening)])
                            if offset is None
                            else _upload_messages(opening, spool, offset, size, meter)
                        )
                        reply = await connection.sandbox.Upload(messages, metadata=metadata)
                except (grpc.aio.AioRpcError, _GatewayUnavailable) as exc:
                    # Before the retry's wait: bytes are to be sent again.
                    _resending(meter)
                    await retry.failed(exc)
                    offset = None
                    continue
                self._served()
                if reply.done:
                    return TransferResult(os.fsdecode(reply.path))
                # The sandbox has less than all of it: the rest is sent again.
                _resending(meter)
                if offset is not None and reply.offset <= offset:
                    raise SandboxFailedError(f"{what}: the sandbox accepted no data")
                offset = reply.offset
                if offset > confirmed:
                    confirmed = offset
                    retry.progressed()

    async def _download(self, request: DownloadRequest) -> TransferResult:
        await self._started_for(request.options.timeout_sec)
        return await _within(
            self._download_now(request),
            request.options.timeout_sec,
            f"download {request.source} from sandbox {self._sandbox_id}",
        )

    async def _download_now(self, request: DownloadRequest) -> TransferResult:
        contents_only = request.options.contents_only
        target = local_download_target(request.source, request.local_path, contents_only=contents_only)
        what = f"download {request.source} from sandbox {self._sandbox_id}"
        transfer_root = Path(
            tempfile.mkdtemp(prefix=STAGE_PREFIX, dir=os.fspath(nearest_existing_directory(target)))
        )
        extracted = transfer_root / "archive"
        extracted.mkdir()
        try:
            with open(transfer_root / "download.tar", "w+b") as spool:
                await self._receive(request.source, contents_only, spool, what, request.meter)
                if request.meter is not None:
                    request.meter.phase(TransferPhase.FINISHING)
                spool.seek(0)
                root = await asyncio.to_thread(
                    extract_download_archive,
                    spool,  # type: ignore[arg-type]  # a BufferedRandom reads like a BufferedReader
                    extracted,
                    single_root=not contents_only,
                )
            payload = extracted if contents_only else extracted / str(root)
            await asyncio.to_thread(publish_local, payload, target, contents_only=contents_only)
        except OSError as exc:
            raise SandboxFailedError(f"could not complete {what}: {exc}") from exc
        finally:
            await asyncio.to_thread(shutil.rmtree, transfer_root, True)
        return TransferResult(os.fspath(target))

    async def _receive(
        self,
        source: str,
        contents_only: bool,
        spool: io.BufferedRandom,
        what: str,
        meter: TransferMeter | None = None,
    ) -> None:
        """The download's tar stream into ``spool``, resumed at its offset after
        a failure, and started again under a new transfer ID if the sandbox
        lost it (ABORTED). ``meter`` is TRANSFERRING from the first chunk,
        counts what has arrived, and learns the total once the sandbox
        reports it."""
        retry = _Retry(self, what, resumable=frozenset({grpc.StatusCode.ABORTED}))
        transfer_id = uuid.uuid4().hex
        # The stream's length, once the sandbox reports it (None until then,
        # and from a sandbox that never does).
        size: int | None = None
        while True:
            try:
                async with self._using() as (connection, metadata):
                    call = connection.sandbox.Download(
                        pb.DownloadRequest(
                            sandbox_id=self._sandbox_id,
                            transfer_id=transfer_id,
                            source=os.fsencode(source),
                            contents_only=contents_only,
                            offset=spool.tell(),
                        ),
                        metadata=metadata,
                    )
                    retry.connected()
                    try:
                        async for chunk in call:
                            self._served()
                            if meter is not None and meter.progress.phase is TransferPhase.PREPARING:
                                meter.transferring()
                            if chunk.HasField("size"):
                                size = _download_size(size, chunk.size, what)
                                if meter is not None:
                                    meter.total(size)
                            data = _from_offset(chunk.offset, chunk.data, spool.tell(), what)
                            if size is not None and spool.tell() + len(data) > size:
                                raise SandboxFailedError(
                                    f"{what}: the sandbox sent more than the {size} bytes it reported"
                                )
                            if data:
                                await asyncio.to_thread(spool.write, data)
                                retry.progressed()
                                if meter is not None:
                                    meter.moved(spool.tell())
                            if chunk.eof:
                                if size is not None and spool.tell() != size:
                                    raise SandboxFailedError(
                                        f"{what}: the sandbox ended the stream at byte "
                                        f"{spool.tell()} of the {size} it reported"
                                    )
                                return
                    finally:
                        call.cancel()
                # The stream ended without its last chunk: resume.
                raise _GatewayUnavailable(f"{what}: the stream ended early")
            except (grpc.aio.AioRpcError, _GatewayUnavailable) as exc:
                if isinstance(exc, grpc.aio.AioRpcError) and exc.code() is grpc.StatusCode.ABORTED:
                    # The sandbox lost the transfer: its source is read again,
                    # and may differ in length.
                    transfer_id = uuid.uuid4().hex
                    size = None
                    spool.seek(0)
                    spool.truncate()
                    if meter is not None:
                        meter.restarted()
                await retry.failed(exc)

    # ------------------------------------------------------------ metrics

    async def metrics(self) -> SandboxMetrics:
        reply = await self._unary(
            f"metrics of sandbox {self._sandbox_id}",
            lambda c, md: c.sandbox.Metrics(pb.MetricsRequest(sandbox_id=self._sandbox_id), metadata=md),
        )
        return _metrics_from_pb(reply)

    # ------------------------------------------------------------ lifecycle

    async def after_network_policy_change(self) -> None:
        # Best effort, as on the SSH channels: the sandbox's resolver may still
        # hold answers from before the policy. A resolver without resolvectl
        # keeps its cache; only a lost connection raises.
        try:
            handle = await self.exec(ExecRequest(
                new_job_id(), ("resolvectl", "flush-caches"), capture_stdout=False, capture_stderr=False
            ))
            await handle.wait()
        except ConnectionError:
            raise
        except ThunderError:
            pass

    # ------------------------------------------------------------ tunnels

    def ssh_user(self) -> str:
        # The API names the login once the sandbox is ready; before then, the
        # default: every sandbox on this channel lets root log in.
        ssh = self._info()._ssh
        return ssh.user if ssh is not None else "root"

    async def open_tunnel(self, port: int) -> TunnelHandle:
        tunnel = _GRPCTunnel(self, port)
        self._tunnels.add(tunnel)
        await tunnel.open()
        return tunnel

    async def close(self) -> None:
        background = [
            *(self._preparing or ()),
            *(self._readying or ()),
            *([self._reconsidering] if self._reconsidering is not None else []),
        ]
        for task in background:
            task.cancel()
        if background:
            await asyncio.wait(background)
        prepared, self._prepared = self._prepared, None
        if prepared is not None:
            for connection in prepared.connections:
                await connection.channel.close(grace=None)
        await asyncio.gather(*(tunnel.close() for tunnel in list(self._tunnels)))
        async with self._connect_lock:
            # After the tunnels, which may still send their resets.
            self._closed = True
            connections = [*self._retired, *([self._connection] if self._connection else [])]
            self._connection = None
            self._retired.clear()
        for connection in connections:
            connection.dropped = True
            if connection.watcher is not None:
                connection.watcher.cancel()
            await connection.channel.close(grace=None)


# ============================================================ retry


class _Retry:
    """Retry policy for one call: transport failures are retried with backoff
    until ``grace_sec`` (``RETRY_GRACE_SEC``) passes without progress,
    recovering the gateway each time; ``UNAUTHENTICATED`` renews the token
    once, and again after each progress. ``resumable`` codes are retried too
    (an upload's OUT_OF_RANGE, a download's ABORTED). While calls are sent
    early (``GRPCChannel.send_early``), any other failure waits for the
    sandbox to start first, and is then retried at once.

    A call that stayed open ``_RETRY_ESTABLISHED_SEC`` after it got its
    connection (``connected``) and then broke, after which a gateway still
    serves the sandbox, starts the grace again: a stream waiting on a quiet
    process, or a long upload, cut by one gateway restart and then by
    another, never lost the sandbox."""

    def __init__(
        self,
        channel: GRPCChannel,
        what: str,
        *,
        resumable: frozenset[grpc.StatusCode] = frozenset(),
        grace_sec: float = RETRY_GRACE_SEC,
    ) -> None:
        self._channel = channel
        self._what = what
        self._resumable = resumable
        self._grace_sec = grace_sec
        self.progressed()

    def progressed(self) -> None:
        self._since: float | None = None
        self._delay = _RETRY_INITIAL_DELAY_SEC
        self._renewed = False
        self._connected_at: float | None = None

    def connected(self) -> None:
        """The attempt holds its gateway connection and has opened its call."""
        self._connected_at = time.monotonic()

    async def failed(self, exc: BaseException) -> None:
        """Return to retry, or raise what the caller should see."""
        channel = self._channel
        if isinstance(exc, grpc.aio.AioRpcError):
            code = exc.code()
            if code is grpc.StatusCode.UNAUTHENTICATED and not self._renewed:
                try:
                    await channel._tokens.get(renew=True, early=channel.early)
                except _GatewayUnavailable as unavailable:
                    # No new token yet: retried as the outage it is, and the
                    # next refusal tries to renew again.
                    exc = unavailable
                else:
                    self._renewed = True
                    self._connected_at = None
                    return
            elif code not in _RETRYABLE and code not in self._resumable and not channel.early:
                raise _error(exc, self._what) from exc
        elif not isinstance(exc, _GatewayUnavailable):
            raise exc
        if channel.early:
            # Sent before the sandbox was known ready, and not served: wait
            # for it to start (raising why it didn't), then send it again.
            self._connected_at = None
            await channel._fall_back()
            return
        now = time.monotonic()
        established = (
            self._connected_at is not None and now - self._connected_at >= _RETRY_ESTABLISHED_SEC
        )
        self._connected_at = None
        serving = await self._channel._recover()
        if self._since is None or (established and serving):
            self._since = now
            self._delay = _RETRY_INITIAL_DELAY_SEC
        if now - self._since >= self._grace_sec:
            detail = exc.details() if isinstance(exc, grpc.aio.AioRpcError) else str(exc)
            raise ConnectionError(
                f"{self._what}: the sandbox was unreachable for {self._grace_sec:.0f} seconds: {detail}"
            ) from exc
        await asyncio.sleep(self._delay + random.uniform(0.0, self._delay * 0.2))
        self._delay = min(_RETRY_MAX_DELAY_SEC, self._delay * 2.0)


# ============================================================ tunnels


def _predates_tunnels(exc: BaseException) -> bool:
    """Whether a sandbox refused opening a tunnel as one from before tunnels
    does: it reads the request as an older one without a port
    (INVALID_ARGUMENT), or has no such call (UNIMPLEMENTED). A current sandbox
    refuses no request the SDK makes."""
    return isinstance(exc, grpc.aio.AioRpcError) and exc.code() in (
        grpc.StatusCode.INVALID_ARGUMENT,
        grpc.StatusCode.UNIMPLEMENTED,
    )


def _too_many_tunnels(exc: BaseException) -> bool:
    """Whether a sandbox refused a new tunnel because it has 256 open
    (RESOURCE_EXHAUSTED, which a call to an open tunnel never gets)."""
    return isinstance(exc, grpc.aio.AioRpcError) and exc.code() is grpc.StatusCode.RESOURCE_EXHAUSTED


_RESET_NAMES = {number: name for name, number in pb.TunnelReset.Code.items()}
_RESET_MEANINGS = {
    pb.TunnelReset.PORT_REFUSED: "nothing accepted a connection to the port",
    pb.TunnelReset.CLOSED: "the sandbox closed the tunnel",
    pb.TunnelReset.CONNECTION_FAILED: "the sandbox's connection to the port failed",
    pb.TunnelReset.LOST: "the sandbox lost the tunnel",
}


def _segment(**field: Any) -> pb.TunnelMessage:
    return pb.TunnelMessage(segment=pb.TunnelSegment(**field))


class _GRPCTunnel(TunnelHandle):
    """A tunnel over Tunnel calls (see the proto's "tunnels"). A task,
    ``_run``, keeps one call attached at a time and attaches again after a
    transport failure; reads and writes only touch the buffers here, so a
    broken call is never seen by the caller.

    Out: ``_out`` holds what was written and the sandbox hasn't acknowledged,
    from offset ``_out_start``; each call resends it from there. In:
    ``_chunks`` holds what arrived and wasn't read, up to offset ``_arrived``.
    Reading moves ``_taken``, which is acknowledged, and only that makes the
    sandbox send more: a caller that stops reading stops the sandbox's
    side."""

    def __init__(self, channel: GRPCChannel, port: int) -> None:
        self._channel = channel
        self._port = port
        self._id = uuid.uuid4().hex
        self._what = f"tunnel to port {port} of sandbox {channel._sandbox_id}"
        self._out = bytearray()
        self._out_start = 0
        self._eof_written = False
        self._eof_acked = False
        self._chunks: collections.deque[bytes] = collections.deque()
        self._arrived = 0
        self._taken = 0
        self._eof = False
        self._eof_taken = False
        self._ack_due = False
        self._reset: int | None = None  # the sandbox's TunnelReset.Code
        self._closing = False  # close() wants a reset sent
        self._closed_here = False  # close() was called
        self._opened = False  # a call has attached
        self._attached = False  # a call is attached now
        self._done = False
        self._error: BaseException | None = None
        self._changed = asyncio.Event()
        self._read_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._retry = _Retry(channel, self._what)
        self._task: asyncio.Task[None] | None = None

    @property
    def id(self) -> str:
        return self._id

    @property
    def closed(self) -> bool:
        return self._done

    # ------------------------------------------------------------ state

    def _notify(self) -> None:
        self._changed.set()
        self._changed = asyncio.Event()

    async def _until(self, ready: Callable[[], bool]) -> None:
        while not ready():
            await self._changed.wait()

    def _finish(self, error: BaseException | None) -> None:
        if not self._done:
            self._done, self._error = True, error
            self._out.clear()
            self._notify()

    def _lost(self, why: str) -> ConnectionError:
        return ConnectionError(f"{self._what}: {why}")

    def _reset_error(self, code: int) -> ConnectionError:
        """The error for a reset from the sandbox: its code's name is the
        error's ``code``."""
        name = _RESET_NAMES.get(code, "CODE_UNSPECIFIED")
        why = _RESET_MEANINGS.get(code, "reset by the sandbox")
        return ConnectionError(f"{self._what}: {why}", code=name)

    # ------------------------------------------------------------ caller's side

    async def open(self) -> None:
        """Start the tunnel and wait for its first call to attach."""
        self._task = asyncio.ensure_future(self._run())
        try:
            await self._until(lambda: self._opened or self._done)
        except BaseException:
            await self._stop()
            raise
        if not self._opened:
            raise self._error or self._lost("the tunnel ended before it opened")

    async def read(self) -> bytes:
        async with self._read_lock:
            await self._until(lambda: bool(self._chunks) or self._eof or self._done)
            if self._closed_here:
                raise ValueError("I/O on a closed tunnel")
            if self._chunks:
                chunk = self._chunks.popleft()
                self._taken += len(chunk)
                self._ack_due = True
                self._notify()
                return chunk
            if self._eof:
                if not self._eof_taken:
                    self._eof_taken = self._ack_due = True
                    self._notify()
                return b""
            raise self._error or self._lost("the tunnel has ended")

    def _check_writable(self) -> None:
        if self._closed_here:
            raise ValueError("I/O on a closed tunnel")
        if self._eof_written:
            raise ValueError("write after write_eof")
        if self._done:
            raise self._error or self._lost("the tunnel has ended")

    async def write(self, data: bytes) -> None:
        view = memoryview(data).cast("B")
        async with self._write_lock:
            self._check_writable()
            while view:
                await self._until(lambda: self._done or len(self._out) < TUNNEL_WINDOW_BYTES)
                self._check_writable()
                room = TUNNEL_WINDOW_BYTES - len(self._out)
                self._out += view[:room]
                view = view[room:]
                self._notify()

    async def write_eof(self) -> None:
        async with self._write_lock:
            if self._eof_written and not self._closed_here:
                return
            self._check_writable()
            self._eof_written = True
            self._notify()

    async def wait_closed(self) -> None:
        await self._until(lambda: self._done)
        if self._error is not None and not self._closed_here:
            raise self._error

    async def close(self) -> None:
        self._closed_here = True
        self._chunks.clear()
        if not self._done:
            self._closing = True
            self._notify()
            # The reset ends the sandbox's connection at once, rather than
            # when the tunnel has waited out its detach timeout.
            loop = asyncio.get_running_loop()
            deadline = loop.time() + TUNNEL_CLOSE_GRACE_SEC
            if self._attached and self._task is not None:
                await asyncio.wait({self._task}, timeout=TUNNEL_CLOSE_GRACE_SEC)
            # Done here means the call carried the reset and ended OK.
            reset_sent = self._done
            await self._stop()
            remaining = deadline - loop.time()
            if not reset_sent and self._opened and remaining > 0:
                # Between calls, or the call broke: attach once more to send it.
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(self._reset_detached(), remaining)
            self._finish(None)
        self._notify()

    async def _stop(self) -> None:
        task = self._task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task})

    # ------------------------------------------------------------ calls

    async def _run(self) -> None:
        try:
            while True:
                try:
                    async with self._channel._using() as (connection, metadata):
                        call = connection.sandbox.Tunnel(metadata=metadata)
                        self._retry.connected()
                        try:
                            await self._carry(call)
                        finally:
                            self._attached = False
                            call.cancel()
                    # The call ended OK: the tunnel has ended.
                    self._finish(self._ending())
                    return
                except (grpc.aio.AioRpcError, _GatewayUnavailable) as exc:
                    if self._closing:
                        return  # close() sends the reset on a call of its own.
                    if self._ended_while_detached(exc):
                        self._finish(None)
                        return
                    if not self._opened and _predates_tunnels(exc):
                        raise UnsupportedFeatureError(
                            f"{self._what}: this sandbox was created before tunnels; "
                            "a new sandbox supports them",
                            code=exc.code().name,
                        ) from exc
                    if not self._opened and _too_many_tunnels(exc):
                        raise CapacityError(
                            f"{self._what}: the sandbox has too many tunnels open: {exc.details()}",
                            code=exc.code().name,
                        ) from exc
                    await self._retry.failed(exc)
        except asyncio.CancelledError:
            self._finish(None if self._closing else self._lost("the tunnel was closed"))
            raise
        except Exception as exc:  # noqa: BLE001 - the caller's next read or write raises it
            self._finish(exc)

    def _ending(self) -> BaseException | None:
        """Why the tunnel ended, when its call ended OK."""
        if self._closing or (self._eof_taken and self._eof_acked):
            return None
        if self._reset is not None:
            return self._reset_error(self._reset)
        return self._lost("the tunnel ended without both sides closing")

    def _ended_while_detached(self, exc: BaseException) -> bool:
        """Whether a failed attach means the tunnel is over: done if every
        byte both ways was delivered, else raise ``ConnectionError``."""
        if not self._opened or not isinstance(exc, grpc.aio.AioRpcError):
            return False
        code = exc.code()
        if code is grpc.StatusCode.NOT_FOUND:
            if self._eof_taken and self._eof_acked:
                return True
            if self._reset is not None:
                # The reset ended it, and the call carrying it broke first.
                raise self._reset_error(self._reset) from exc
            raise self._lost(f"the sandbox no longer has the tunnel: {exc.details()}") from exc
        if code is grpc.StatusCode.ABORTED:
            raise self._lost("another connection took the tunnel over") from exc
        return False

    def _request(self) -> pb.TunnelMessage:
        return pb.TunnelMessage(request=pb.TunnelRequest(
            sandbox_id=self._channel._sandbox_id,
            tunnel_id=self._id,
            port=self._port,
            received=self._taken,
        ))

    async def _carry(self, call: Any) -> None:
        """Attach ``call``, then send and take segments until it ends."""
        await call.write(self._request())
        first = await call.read()
        if first is grpc.aio.EOF:
            return
        if (
            not self._opened
            and first.WhichOneof("msg") == "reset"
            and first.reset.code == pb.TunnelReset.PORT_REFUSED
        ):
            raise self._reset_error(first.reset.code)
        if first.WhichOneof("msg") != "ack":
            raise SandboxFailedError(f"{self._what}: the sandbox's first segment was not an ack")
        if first.ack.offset < self._out_start or (self._eof_acked and not first.ack.eof):
            # The sandbox acknowledges less than it did: it restarted, and
            # this is a new connection under the old ID. End that one too.
            with contextlib.suppress(grpc.aio.AioRpcError, asyncio.InvalidStateError):
                await call.write(_segment(reset=pb.TunnelReset(code=pb.TunnelReset.LOST)))
                await call.done_writing()
            raise self._lost("the sandbox lost the tunnel")
        self._channel._served()
        if self._opened:
            self._retry.progressed()
        else:
            self._opened = True
            self._retry = _Retry(self._channel, self._what, grace_sec=TUNNEL_RESUME_GRACE_SEC)
        self._attached = True
        # An ack lost with the last call is sent again.
        self._ack_due = True
        self._take(first)
        sender = asyncio.ensure_future(self._send(call))
        try:
            while True:
                segment = await call.read()
                if segment is grpc.aio.EOF:
                    return
                self._take(segment)
        finally:
            sender.cancel()
            await asyncio.wait({sender})
            if not sender.cancelled() and sender.exception() is not None:
                raise sender.exception()  # type: ignore[misc]

    async def _reset_detached(self) -> None:
        """Attach once more, only to send the reset ``close`` owes the
        sandbox, and wait for the call to end."""
        async with self._channel._using() as (connection, metadata):
            call = connection.sandbox.Tunnel(metadata=metadata)
            try:
                await call.write(self._request())
                await call.write(_segment(reset=pb.TunnelReset(code=pb.TunnelReset.CLOSED)))
                await call.done_writing()
                while await call.read() is not grpc.aio.EOF:
                    pass
            finally:
                call.cancel()

    def _take(self, segment: pb.TunnelSegment) -> None:
        kind = segment.WhichOneof("msg")
        if kind == "data":
            data = segment.data
            end = data.offset + len(data.data)
            if data.offset > self._arrived:
                raise SandboxFailedError(
                    f"{self._what}: the sandbox sent offset {data.offset} after {self._arrived} bytes"
                )
            if end > self._arrived:
                if self._eof:
                    raise SandboxFailedError(f"{self._what}: the sandbox sent data past its end")
                self._chunks.append(data.data[self._arrived - data.offset:])
                self._arrived = end
            else:
                # A resend of what arrived: acknowledged again, in case the
                # ack was lost.
                self._ack_due = True
            if data.eof:
                if end != self._arrived:
                    raise SandboxFailedError(f"{self._what}: the sandbox ended its stream twice")
                self._eof = True
        elif kind == "ack":
            ack = segment.ack
            if ack.offset > self._out_start:
                dropped = min(ack.offset - self._out_start, len(self._out))
                del self._out[:dropped]
                self._out_start += dropped
            if ack.eof:
                self._eof_acked = True
        elif kind == "reset":
            self._reset = segment.reset.code
        self._notify()

    async def _send(self, call: Any) -> None:
        """Send what the call owes the sandbox: acks of what was read, the
        unacknowledged bytes and eof, or the reset ``close`` asked for."""
        sent = self._out_start
        eof_sent = False

        def ready() -> bool:
            return (
                self._closing
                or self._ack_due
                or max(sent, self._out_start) < self._out_start + len(self._out)
                or (self._eof_written and not eof_sent and not self._eof_acked)
            )

        try:
            while True:
                await self._until(ready)
                if self._closing:
                    await call.write(_segment(reset=pb.TunnelReset(code=pb.TunnelReset.CLOSED)))
                    await call.done_writing()
                    return
                if self._ack_due:
                    self._ack_due = False
                    await call.write(_segment(ack=pb.TunnelAck(offset=self._taken, eof=self._eof_taken)))
                    continue
                sent = max(sent, self._out_start)
                start = sent - self._out_start
                chunk = bytes(self._out[start:start + TUNNEL_CHUNK_BYTES])
                end = sent + len(chunk)
                eof = self._eof_written and end == self._out_start + len(self._out)
                await call.write(_segment(data=pb.TunnelData(offset=sent, data=chunk, eof=eof)))
                sent, eof_sent = end, eof_sent or eof
        except (grpc.aio.AioRpcError, asyncio.InvalidStateError):
            return  # The call ended; reading it says how.


# ============================================================ handle


class _DirectHandle(ExecHandle):
    """A process over gRPC. ``pty``, ``stdin`` and ``captured`` are known for a
    process this handle started, and None when attached, in which case the
    sandbox decides what is refused."""

    def __init__(
        self,
        channel: GRPCChannel,
        exec_id: str,
        status: ExecStatus,
        *,
        pty: bool | None = None,
        stdin: bool | None = None,
        captured: dict[str, bool] | None = None,
        read_only: bool = False,
    ) -> None:
        self._channel = channel
        self._exec_id = exec_id
        self._status = status
        self._pty = pty
        self._stdin = stdin
        self._captured = captured
        self._read_only = read_only
        self._streamed: set[str] = set()
        # How much of stdin the sandbox has accepted, asked for before the
        # first write. Even a handle from exec can't assume 0: an exec_id
        # sent again finds the process it started, whose stdin an earlier
        # handle may have written, and from 0 this one's bytes would read as
        # ones the sandbox already has, and be dropped.
        self._stdin_offset: int | None = None
        self._stdin_closed = False
        self._stdin_lock = asyncio.Lock()

    @property
    def exec_id(self) -> str:
        return self._exec_id

    def last_status(self) -> ExecStatus:
        return self._status

    async def poll(self) -> ExecStatus:
        self._status = await self._channel._status(self._exec_id)
        return self._status

    async def wait(self) -> ExecStatus:
        # No call waits for a process; the protocol has the client poll.
        delay = _STATUS_POLL_INITIAL_SEC
        while (status := await self.poll()).state is not ExecState.ENDED:
            await asyncio.sleep(delay)
            delay = min(_STATUS_POLL_MAX_SEC, delay * 2.0)
        return status

    # ------------------------------------------------------------ streams

    def stdout(self) -> AsyncIterator[bytes]:
        return self._stream("stdout", pb.STREAM_STDOUT)

    def stderr(self) -> AsyncIterator[bytes]:
        return self._stream("stderr", pb.STREAM_STDERR)

    def _stream(self, name: str, stream: int) -> AsyncIterator[bytes]:
        if name in self._streamed:
            raise RuntimeError(f"process {self._exec_id}'s {name} can be iterated only once per handle")
        self._streamed.add(name)
        if self._captured is not None and not self._captured[name]:
            return _Empty()
        if self._pty and name == "stderr":
            return _Empty()  # a PTY's output all arrives on stdout
        return _OutputStream(self, name, stream)

    # ------------------------------------------------------------ input

    def _refuse(self, what: str) -> NoReturn:
        raise io.UnsupportedOperation(f"process {self._exec_id} {what}")

    async def write_stdin(self, data: bytes) -> None:
        if self._read_only:
            self._refuse("is the image's command, which is read-only")
        if self._stdin is False:
            self._refuse("has no stdin: start it with pty=True or stdin=True")
        if not data:
            return
        async with self._stdin_lock:
            start = await self._stdin_position()
            if self._stdin_closed:
                raise SandboxFailedError(f"process {self._exec_id}'s stdin is closed")
            end = start + len(data)
            while (offset := await self._stdin_position()) < end:
                # Resent as is after a failure: the sandbox ignores bytes it has.
                await self._send_input(data[offset - start:], eof=False)

    async def close_stdin(self) -> None:
        if self._read_only:
            self._refuse("is the image's command, which is read-only")
        if self._stdin is False:
            self._refuse("has no stdin: start it with pty=True or stdin=True")
        async with self._stdin_lock:
            await self._stdin_position()
            if not self._stdin_closed:
                await self._send_input(b"", eof=True)
                self._stdin_closed = True

    async def _stdin_position(self) -> int:
        """How much of stdin the sandbox has accepted, asked for once by an
        attached handle: an empty chunk at 0 writes nothing and is answered
        with the sandbox's offset, and whether stdin is closed."""
        if self._stdin_offset is None:
            reply = await self._input([pb.InputChunk(
                sandbox_id=self._channel._sandbox_id, exec_id=self._exec_id, offset=0,
            )])
            self._stdin_offset, self._stdin_closed = reply.offset, reply.closed
            self._stdin = True  # answered, so it has one
        return self._stdin_offset

    async def _send_input(self, data: bytes, *, eof: bool) -> None:
        offset = await self._stdin_position()
        chunks = [
            pb.InputChunk(
                sandbox_id=self._channel._sandbox_id,
                exec_id=self._exec_id,
                offset=offset + position,
                data=data[position:position + CHUNK_BYTES],
            )
            for position in range(0, len(data), CHUNK_BYTES)
        ]
        if eof:
            chunks.append(pb.InputChunk(
                sandbox_id=self._channel._sandbox_id, exec_id=self._exec_id,
                offset=offset + len(data), eof=True,
            ))
        reply = await self._input(chunks)
        if reply.offset < offset:
            raise SandboxFailedError(f"process {self._exec_id}'s stdin went backwards")
        self._stdin_offset = reply.offset

    async def _input(self, chunks: list[pb.InputChunk]) -> pb.InputResponse:
        try:
            return await self._channel._unary(
                f"stdin of process {self._exec_id}",
                lambda c, md: c.sandbox.Input(_messages(chunks), metadata=md),
            )
        except SandboxFailedError as exc:
            raise await self._refused(
                exc, self._stdin, "has no stdin: start it with pty=True or stdin=True"
            ) from exc

    async def _refused(self, exc: SandboxFailedError, has: bool | None, missing: str) -> Exception:
        """What a call the sandbox refused means: the process lacks what the
        call needs (``io.UnsupportedOperation``), or something else, such as
        its having ended, raised as it came.

        The sandbox refuses both as FAILED_PRECONDITION. A handle that knows
        the process has what the call needs (``has``) raises it as it came;
        an attached one asks for the process's state, since while it is still
        running the refusal can only mean it lacks it."""
        if exc.code != "FAILED_PRECONDITION" or has is True:
            return exc
        if has is None and (await self.poll()).state is ExecState.ENDED:
            return exc
        return io.UnsupportedOperation(f"process {self._exec_id} {missing}")

    async def resize(self, rows: int, cols: int) -> None:
        if self._read_only:
            self._refuse("is the image's command, which has no terminal")
        if self._pty is False:
            self._refuse("has no terminal: only a PTY process can be resized")
        check_window(rows, cols)
        try:
            await self._channel._unary(
                f"resize process {self._exec_id}",
                lambda c, md: c.sandbox.Resize(
                    self._channel._exec_id_request(pb.ResizeRequest, self._exec_id, rows=rows, cols=cols),
                    metadata=md,
                ),
            )
        except SandboxFailedError as exc:
            raise await self._refused(
                exc, self._pty, "has no terminal: only a PTY process can be resized"
            ) from exc
        self._pty = True

    # ------------------------------------------------------------ ending

    async def terminate(self, grace_period_sec: float | None = None) -> ExecStatus:
        if self._read_only:
            self._refuse("is the image's command, which can't be terminated")
        self._channel.check_grace_period(grace_period_sec)
        fields = {} if grace_period_sec is None else {"grace_period_sec": grace_period_sec}
        await self._channel._unary(
            f"terminate process {self._exec_id}",
            lambda c, md: c.sandbox.Terminate(
                self._channel._exec_id_request(pb.TerminateRequest, self._exec_id, **fields),
                metadata=md,
            ),
        )
        # Answered at once; the final status comes once the process exits.
        return await self.wait()

    async def cleanup(self) -> None:
        if self._read_only:
            self._refuse("is the image's command, which can't be cleaned up")
        if self._pty:
            self._refuse("has a PTY: only a process without one is cleaned up")
        await self.wait()
        try:
            await self._channel._unary(
                f"clean up process {self._exec_id}",
                lambda c, md: c.sandbox.Cleanup(
                    self._channel._exec_id_request(pb.CleanupRequest, self._exec_id), metadata=md
                ),
            )
        except SandboxFailedError as exc:
            if exc.code == "FAILED_PRECONDITION" and self._pty is None:
                # It has ended (waited for above), so it was refused for a PTY.
                raise io.UnsupportedOperation(
                    f"process {self._exec_id} has a PTY: only a process without one is cleaned up"
                ) from exc
            raise


class _Empty:
    """A stream that wasn't captured: it ends at once."""

    def __aiter__(self) -> _Empty:
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration


class _OutputStream:
    """One captured stream, read with Output calls from its offset. An
    iterator object rather than a generator, so a failed step can be retried:
    a broken call is reopened at the offset reached, losing and repeating
    nothing."""

    def __init__(self, handle: _DirectHandle, name: str, stream: int) -> None:
        self._handle = handle
        self._name = name
        self._stream = stream
        self._offset = 0
        self._eof = False
        # Output the sandbox removed before it was read (a DroppingStream).
        self.bytes_dropped = 0
        # The open call holds its gateway connection between steps.
        self._connection: _Connection | None = None
        self._call: Any = None
        self._messages: AsyncIterator[pb.OutputChunk] | None = None
        self._retry = _Retry(handle._channel, f"{name} of process {handle.exec_id}")

    def __aiter__(self) -> _OutputStream:
        return self

    async def __anext__(self) -> bytes:
        try:
            while not self._eof:
                try:
                    message = await self._next_message()
                    if message.offset > self._offset:
                        # The sandbox keeps only the newest output of each
                        # stream; what it no longer has is skipped.
                        _log.warning(
                            "%s of process %s: %d bytes were removed before they were read",
                            self._name, self._handle.exec_id, message.offset - self._offset,
                        )
                        self.bytes_dropped += message.offset - self._offset
                        self._offset = message.offset
                    data = _from_offset(message.offset, message.data, self._offset, self._name)
                    self._eof = message.eof
                    if data:
                        self._offset += len(data)
                        self._retry.progressed()
                        return data
                except (grpc.aio.AioRpcError, _GatewayUnavailable) as exc:
                    await self._close_call()
                    await self._retry.failed(exc)
        except asyncio.CancelledError:
            await self._close_call()
            self._handle._channel._raise_if_closed()
            raise
        except BaseException:
            await self._close_call()
            raise
        await self._close_call()
        raise StopAsyncIteration

    async def _next_message(self) -> pb.OutputChunk:
        channel = self._handle._channel
        if self._messages is None:
            self._connection = await channel._acquire()
            self._call = self._connection.sandbox.Output(
                channel._exec_id_request(
                    pb.OutputRequest, self._handle.exec_id, stream=self._stream, offset=self._offset
                ),
                metadata=await channel._metadata(),
            )
            self._messages = self._call.__aiter__()
            self._retry.connected()
        try:
            message = await self._messages.__anext__()
        except StopAsyncIteration:
            # Ended without its last chunk: reopen where it got to.
            raise _GatewayUnavailable(f"{self._name} stream ended early") from None
        channel._served()
        return message

    async def aclose(self) -> None:
        """Stop reading early, releasing the call and its connection."""
        self._eof = True
        await self._close_call()

    async def _close_call(self) -> None:
        if self._call is not None:
            self._call.cancel()
        self._call = self._messages = None
        connection, self._connection = self._connection, None
        if connection is not None:
            await self._handle._channel._release(connection)


# ============================================================ messages


def _status_from_pb(exec_id: str, reply: pb.ExecStatus) -> ExecStatus:
    state = _STATES.get(reply.state)
    if state is None:
        raise SandboxFailedError(f"process {exec_id} has an unknown state: {reply.state}")
    reason = _REASONS.get(reply.reason)
    if state is ExecState.ENDED and reason is None:
        reason = ExitReason.INTERRUPTED  # ended with no exit recorded, as the sandbox reads it
    try:
        return ExecStatus(
            exec_id,
            state,
            reason,
            reply.returncode if reply.HasField("returncode") else None,
        )
    except ValueError as exc:
        raise SandboxFailedError(f"process {exec_id} has an inconsistent status: {exc}") from exc


def _metrics_from_pb(reply: pb.MetricsResponse) -> SandboxMetrics:
    """The SDK's form of a MetricsResponse; a section the sandbox left unset
    is None."""
    cpu, memory, disk, network = reply.cpu, reply.memory, reply.disk, reply.network
    return SandboxMetrics(
        boot_id=reply.boot_id,
        sampled_at_sec=reply.sampled_at_sec,
        cpu=CpuMetrics(cpu.usage_sec, cpu.limit_cores) if reply.HasField("cpu") else None,
        memory=MemoryMetrics(
            memory.used_bytes, memory.cache_bytes, memory.limit_bytes, memory.oom_kills
        ) if reply.HasField("memory") else None,
        disk=DiskMetrics(
            disk.used_bytes, disk.limit_bytes, disk.read_bytes, disk.write_bytes,
            disk.inodes_used, disk.inodes_limit,
        ) if reply.HasField("disk") else None,
        network=NetworkMetrics(
            network.rx_bytes, network.tx_bytes, network.rx_packets, network.tx_packets
        ) if reply.HasField("network") else None,
        gpus=tuple(
            GpuMetrics(
                gpu.index, gpu.utilization_percent, gpu.memory_used_bytes,
                gpu.memory_total_bytes, gpu.memory_utilization_percent,
            )
            for gpu in reply.gpus
        ),
    )


def _account(user: int | str | None, group: int | str | None) -> dict[str, Any]:
    """The user and group oneofs, as a request's fields."""
    fields: dict[str, Any] = {}
    if isinstance(user, int):
        fields["user_id"] = user
    elif user is not None:
        fields["user_name"] = user
    if isinstance(group, int):
        fields["group_id"] = group
    elif group is not None:
        fields["group_name"] = group
    return fields


def _encode(text: str) -> bytes:
    return text.encode("utf-8", "surrogateescape")


def _exec_request(sandbox_id: str, request: ExecRequest) -> pb.ExecRequest:
    """``request`` as the protocol's ExecRequest. Every optional field the
    request has is set, so nothing depends on the two sides' defaults
    agreeing; the PTY's size and TERM only with a PTY, as the server requires."""
    fields: dict[str, Any] = dict(
        sandbox_id=sandbox_id,
        exec_id=request.exec_id,
        args=[_encode(argument) for argument in request.args],
        env={name: _encode(value) for name, value in request.env.items()},
        umask=request.umask,
        pty=request.pty,
        capture_stdout=request.capture_stdout,
        capture_stderr=request.capture_stderr,
        retain=request.retain,
        grace_period_sec=request.grace_period_sec,
        stdin=request.stdin,
        **_account(request.user, request.group),
    )
    if request.workdir is not None:
        fields["workdir"] = _encode(request.workdir)
    if request.timeout_sec is not None:
        fields["timeout_sec"] = request.timeout_sec
    if request.pty:
        fields.update(pty_rows=request.pty_rows, pty_cols=request.pty_cols, pty_term=request.pty_term)
    return pb.ExecRequest(**fields)


def _from_offset(offset: int, data: bytes, expected: int, what: str) -> bytes:
    """The part of ``data`` (which starts at ``offset``) from ``expected`` on:
    bytes already had are dropped, and a gap is an error."""
    if offset > expected:
        raise SandboxFailedError(f"{what}: the sandbox skipped from byte {expected} to {offset}")
    return data[expected - offset:]


def _download_size(known: int | None, reported: int, what: str) -> int:
    """A download's length as a chunk reports it, which must match any the
    transfer reported before."""
    if known is not None and reported != known:
        raise SandboxFailedError(
            f"{what}: the sandbox reported the stream's length as {known}, then {reported}"
        )
    return reported


async def _messages(items: list[T]) -> AsyncIterator[T]:
    for item in items:
        yield item


def _resending(meter: TransferMeter | None) -> None:
    """An upload call ended without the sandbox taking all of it: bytes move
    again, so it is no longer FINISHING. The count holds where it got to."""
    if meter is not None and meter.progress.phase is TransferPhase.FINISHING:
        meter.phase(TransferPhase.TRANSFERRING)


async def _upload_messages(
    opening: pb.UploadRequest, spool: Any, offset: int, size: int, meter: TransferMeter | None = None
) -> AsyncIterator[pb.UploadMessage]:
    """The Upload call's messages: the request, then the spool from ``offset``,
    the last chunk carrying eof (alone, for an empty remainder). ``meter``
    counts each chunk once the call has taken it, and is FINISHING once the
    last is sent: the sandbox then unpacks it."""
    yield pb.UploadMessage(request=opening)
    position = offset
    while True:
        def read(at: int = position) -> bytes:
            spool.seek(at)
            return bytes(spool.read(CHUNK_BYTES))

        data = await asyncio.to_thread(read)
        last = position + len(data) >= size
        yield pb.UploadMessage(chunk=pb.TransferChunk(
            sandbox_id=opening.sandbox_id,
            transfer_id=opening.transfer_id,
            offset=position,
            data=data,
            eof=last,
        ))
        position += len(data)
        if meter is not None:
            meter.moved(position)
        if last:
            if meter is not None:
                meter.phase(TransferPhase.FINISHING)
            return


async def _within(operation: Awaitable[T], timeout_sec: float | None, what: str) -> T:
    """``operation``, bounded by a transfer's ``timeout_sec``."""
    try:
        return await asyncio.wait_for(operation, timeout=timeout_sec)
    except asyncio.TimeoutError:
        raise SandboxTimeoutError(f"{what} did not finish within {timeout_sec} seconds") from None
