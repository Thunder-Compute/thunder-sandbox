"""Native asynchronous HTTP client for Thunder sandboxes."""

from __future__ import annotations

import asyncio
import json
import math
import os
import threading
import time
from collections.abc import AsyncGenerator, Mapping
from typing import TYPE_CHECKING, Any, BinaryIO
from urllib.parse import quote

import aiohttp

from ._common.config import WORKSPACE_ENV_VAR, ClientConfig
from ._common.exceptions import (
    AccountError,
    AuthenticationError,
    CapacityError,
    ConflictError,
    ConnectionError,
    InvalidRequestError,
    NotFoundError,
    RateLimitError,
    RetryableError,
    SandboxFailedError,
    SandboxTimeoutError,
    ServiceUnavailableError,
    ThunderError,
    _WaitWindowElapsedError,
)
from ._common.timestamps import parse_time
from ._common.types import MAIN_WORKSPACE_ID, GPUType, Pricing, Regions, Workspace, workspace_scope
from ._version import __version__
from ._credentials import CredentialStore
from ._sync import AsyncBridge, bridge, on_bridge

if TYPE_CHECKING:
    from .image import Image, _CanonicalBuildContext

USER_AGENT = f"thunder-python-sdk/{__version__}"

# The framework a client is used through, sent with every sandbox it creates
# so Thunder can tell which frameworks and SDK versions are in use. A
# wrapper passes its own name.
DEFAULT_SOURCE = "Thunder-Compute/thunder-sandbox"
# The API refuses a longer source.
MAX_SOURCE_LENGTH = 64

WORKSPACE_ID_PREFIX = "ws-"
WORKSPACE_CACHE_SECONDS = 60.0

# Pauses before each retry of a request whose connection failed. A pooled
# connection to the API is occasionally reset by the network; the
# next attempt opens a fresh one, so a short pause is enough.
CONNECTION_RETRY_DELAYS = (0.2, 1.0)
# Methods safe to send again when a connection fails after the request may
# have reached the server.
IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})
# Pauses before each retry of a request Thunder turned away for now: a 429,
# for any request, since a rate limit refuses it before it is acted on, or a
# 502, 503 or 504 for one safe to send again. The Retry-After is waited
# instead when Thunder sends one. A longer wait than BUSY_RETRY_MAX_WAIT_SECONDS,
# or one past the call's timeout, raises the error at once, with its
# retry_after: the caller decides whether it waits that long.
BUSY_RETRY_DELAYS = (1.0, 2.0, 4.0)
BUSY_RETRY_MAX_WAIT_SECONDS = 10.0

# A snapshot is polled after 1 second, then twice as long each time, up to
# this: every create waiting on one polls, against one rate limit for the
# whole organization.
IMAGE_POLL_MAX_DELAY_SECONDS = 5.0
# A build context upload attempt that connects or answers no faster than
# this is cut off and retried while its presigned URL is still valid.
UPLOAD_STALL_SECONDS = 120.0
# How long polling a snapshot may keep failing before its error is raised.
IMAGE_POLL_OUTAGE_SECONDS = 120.0

_ERROR_CODES: dict[str, type[ThunderError]] = {
    "sandbox_capacity_unavailable": CapacityError,
    "sandbox_scheduler_unavailable": ServiceUnavailableError,
    "sandbox_scheduler_timeout": ServiceUnavailableError,
    "sandbox_already_exists": ConflictError,
    "sandbox_name_in_use": ConflictError,
    "sandbox_scheduler_rejected_request": InvalidRequestError,
    "sandbox_wait_timeout": _WaitWindowElapsedError,
    "rate_limit_exceeded": RateLimitError,
    "sandbox_image_invalid_source": InvalidRequestError,
    "sandbox_image_source_collision": ConflictError,
    "sandbox_image_registry_unavailable": ServiceUnavailableError,
    "sandbox_image_control_plane_unavailable": ServiceUnavailableError,
    "sandbox_image_job_creation_failed": ServiceUnavailableError,
    "sandbox_image_upload_unavailable": ServiceUnavailableError,
    "sandbox_image_stale_attempt": ConflictError,
    "sandbox_image_not_ready": ConflictError,
    "sandbox_image_rebuild_required": ConflictError,
    # A start answers these while the image it needs is still being prepared;
    # Sandbox.create retries the start until it is ready.
    "sandbox_image_preparing": ServiceUnavailableError,
    "sandbox_default_vm_image_preparing": ServiceUnavailableError,
    "sandbox_image_failed": SandboxFailedError,
    # A 403, but the token is fine: the account is under review.
    "account_suspended": AccountError,
}

_ERROR_STATUSES: dict[int, type[ThunderError]] = {
    400: InvalidRequestError,
    401: AuthenticationError,
    402: AccountError,
    403: AuthenticationError,
    404: NotFoundError,
    409: ConflictError,
    429: RateLimitError,
    502: ServiceUnavailableError,
    503: ServiceUnavailableError,
    504: ServiceUnavailableError,
}


def _api_error(
    status: int, code: str | None, message: str, headers: object
) -> ThunderError:
    error_type = _ERROR_CODES.get(code or "") or _ERROR_STATUSES.get(status, ThunderError)
    retry_after = None
    getter = getattr(headers, "get", None)
    if getter is not None:
        try:
            retry_after = float(getter("Retry-After"))
        except (TypeError, ValueError):
            retry_after = None
    return error_type(message, code=code, status=status, retry_after=retry_after)


def _image_read_query(workspace_id: str) -> dict[str, object]:
    """The query that reads an image: its workspace, without which an image
    only a private workspace lists is not found while it builds; and the
    SDK's version, as a build sends it, so the image reads READY only once
    its configuration (ENTRYPOINT, CMD, WORKDIR) is recorded."""
    return {**workspace_scope(workspace_id), "sdkVersion": __version__}


def _idempotent(method: str, path: str) -> bool:
    """Whether sending this request twice has the same effect as once.

    Besides the idempotent methods: minting an SSH certificate or a gateway
    token only issues another one, stopping a stopped sandbox does nothing,
    and a network-policy update replaces the complete policy. Starting a
    sandbox is not.
    """
    method = method.upper()
    if method in IDEMPOTENT_METHODS:
        return True
    if method == "POST":
        return path in ("/sandboxes/ssh-certificate", "/sandbox-gateway/token") or (
            path.startswith("/sandboxes/") and path.endswith("/stop")
        )
    if method == "PATCH":
        return path.startswith("/sandboxes/") and path.endswith("/network-policy")
    return False


def _resendable(exc: BaseException, idempotent: bool) -> bool:
    """Whether a request that failed with ``exc`` may be sent again.

    A failure to connect means the request never left, so any request can be
    resent. A reset or disconnect afterwards may hit a request the server
    already acted on, so only an idempotent one is resent. A timeout is never
    resent: the server may still be working on it. Neither is a TLS failure,
    which a new connection repeats.
    """
    # aiohttp's ServerTimeoutError is also a ClientConnectionError.
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError, aiohttp.ClientSSLError)):
        return False
    if isinstance(exc, aiohttp.ClientConnectorError):
        return True
    # ClientConnectionError covers every reset and disconnect, including
    # ClientConnectionResetError (aiohttp >= 3.10.6), which is not a
    # ClientOSError.
    return idempotent and isinstance(
        exc,
        (
            aiohttp.ClientConnectionError,
            aiohttp.ClientPayloadError,
            ConnectionResetError,
            BrokenPipeError,
        ),
    )


def _describe(exc: BaseException) -> str:
    # asyncio.TimeoutError and some resets have an empty message.
    return f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__


class Client:
    """An asynchronous Thunder API client backed by :mod:`aiohttp`.

    Sandbox lifecycle lives on ``Sandbox`` (``create``, ``from_id``, ``from_name``,
    ``list``), which takes an optional client: without one, the shared client
    (``Client.default``). A client made with ``Client(...)`` or ``from_cli()``
    is its caller's to close; the shared one is closed at exit.
    """

    def __init__(self, config: ClientConfig | None = None, *, source: str = DEFAULT_SOURCE) -> None:
        """``source`` names the framework the client is used through, for
        Thunder's analytics only: ``"Thunder-Compute/thunder-sandbox"`` by
        default, and a wrapper's own name when a wrapper makes the client,
        such as its repository's ``owner/name``. Non-empty, at most 64
        characters."""
        if not isinstance(source, str) or not source or len(source) > MAX_SOURCE_LENGTH:
            raise InvalidRequestError(
                f"source must be a non-empty string of at most {MAX_SOURCE_LENGTH} characters"
            )
        self._source = source
        self._config = config or ClientConfig.from_cli()
        if not self._config.api_token:
            raise AuthenticationError("no authentication token found; run 'tnr login'")
        self._session: aiohttp.ClientSession | None = None
        self._credential_lock = asyncio.Lock()
        self._credentials = CredentialStore(self._config.paths, lock=self._credential_lock)
        self._workspace_credentials = {MAIN_WORKSPACE_ID: self._credentials}
        self._workspace_ids: dict[str, str] = {}
        self._workspace_ids_at = 0.0
        self._closed = False
        # Whether the API offers the blocking readiness wait. Assumed until a
        # request proves otherwise, and remembered here because it is a
        # property of the API this client talks to: an older API then costs
        # one extra read per client rather than one per wait.
        self._wait_endpoint_available = True

    @classmethod
    def from_cli(cls, *, source: str = DEFAULT_SOURCE, singleton: bool = False) -> "Client":
        """A client with the Thunder CLI's credentials (or ``TNR_API_TOKEN``
        and ``TNR_API_URL``).

        Without ``singleton``, a client of its own, for the caller to close.
        With ``singleton=True``, the shared client that every call without a
        ``client`` uses (see ``default``): this one becomes it if there is
        none yet, and the existing one is returned if it has the same API URL,
        token and ``source``. One that differs raises ``ConflictError``; close
        it first to replace it.
        """
        if not singleton:
            return cls(ClientConfig.from_cli(), source=source)
        with _shared.lock:
            config = ClientConfig.from_cli()
            current = _shared.current()
            if current is None:
                return _shared.install(cls(config, source=source))
            if current._source != source:
                raise ConflictError(
                    f"the shared client already exists with source {current._source!r}, "
                    f"not {source!r}; close it first to replace it"
                )
            if (current._config.api_url, current._config.api_token) != (config.api_url, config.api_token):
                raise ConflictError(
                    "the shared client already exists with other credentials or another "
                    "API URL; close it first to replace it"
                )
            return current

    @staticmethod
    def default() -> "Client":
        """The shared client, used by every call made without a ``client``.

        Made from the CLI's credentials with the default source on first use,
        unless ``from_cli(..., singleton=True)`` made it first. It is made
        again after it is closed, or in a forked child, and closed when the
        interpreter exits.
        """
        with _shared.lock:
            return _shared.current() or _shared.install(Client(ClientConfig.from_cli()))

    def _start_attribution(self) -> dict[str, str]:
        """The fields every sandbox start request carries: this SDK's version
        and the client's ``source``."""
        return {"sdkVersion": __version__, "source": self._source}

    def _get_session(self) -> aiohttp.ClientSession:
        if self._closed:
            raise ConnectionError("client is closed")
        if self._session is None:
            self._session = aiohttp.ClientSession(
                headers={
                    "Content-Type": "application/json",
                    "Thunder-Client": "PYTHON-SDK",
                    "User-Agent": USER_AGENT,
                },
                timeout=aiohttp.ClientTimeout(total=30),
            )
        return self._session

    async def _request(
        self,
        method: str,
        path: str,
        body: object | None = None,
        query: dict[str, object] | None = None,
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        result = await self._request_json(method, path, body, query, timeout=timeout)
        if not isinstance(result, dict):
            raise ConnectionError("Thunder returned an unexpected response")
        return result

    async def _request_json(
        self,
        method: str,
        path: str,
        body: object | None = None,
        query: dict[str, object] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        """Send one API request and return its decoded JSON.

        ``timeout`` bounds the whole call, in seconds, retries included, for
        calls the server deliberately holds open longer than the session
        default allows. Callers size it to their own deadline.

        A request whose connection fails is sent again, up to
        ``len(CONNECTION_RETRY_DELAYS)`` times: always when the connection
        could not be opened, and after a reset only when the request is
        idempotent (see :func:`_idempotent`). One Thunder turns away for now
        is sent again up to ``len(BUSY_RETRY_DELAYS)`` times (see
        ``BUSY_RETRY_DELAYS``). A retry gets only the time left of
        ``timeout`` and is not sent once none is left.
        """
        idempotent = _idempotent(method, path)
        expires_at = None if timeout is None else time.monotonic() + timeout
        attempt_timeout = timeout
        delays = iter(CONNECTION_RETRY_DELAYS)
        busy_delays = iter(BUSY_RETRY_DELAYS)
        renewed_token = False
        while True:
            # _send puts this token in the header before it first awaits.
            sent_with = self._config.api_token
            try:
                payload = await self._send(method, path, body, query, attempt_timeout)
                break
            except AuthenticationError as exc:
                # The API refused the request before acting on it, so sending
                # it again with the CLI's renewed token is safe for any method.
                # A concurrent request may already have read the renewed token.
                if exc.status != 401 or renewed_token or not (
                    self._config.api_token != sent_with or self._config.reload_cli_token()
                ):
                    raise
                renewed_token = True
                if expires_at is not None:
                    attempt_timeout = expires_at - time.monotonic()
                    if attempt_timeout <= 0:
                        raise
            except (RateLimitError, ServiceUnavailableError) as exc:
                if isinstance(exc, ServiceUnavailableError) and not idempotent:
                    raise
                delay = next(busy_delays, None)
                if delay is None:
                    raise
                if exc.retry_after is not None:
                    delay = max(exc.retry_after, 0.0)
                if delay > BUSY_RETRY_MAX_WAIT_SECONDS or (
                    expires_at is not None and time.monotonic() + delay >= expires_at
                ):
                    raise
                await asyncio.sleep(delay)
                if expires_at is not None:
                    attempt_timeout = expires_at - time.monotonic()
                    if attempt_timeout <= 0:
                        raise
            except ThunderError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                failure = ConnectionError(
                    f"could not communicate with Thunder: {_describe(exc)}"
                )
                delay = next(delays, None)
                if delay is None or not _resendable(exc, idempotent):
                    raise failure from exc
                await asyncio.sleep(delay)
                if expires_at is not None:
                    attempt_timeout = expires_at - time.monotonic()
                    if attempt_timeout <= 0:
                        raise failure from exc

        if not payload:
            return {}
        try:
            return json.loads(payload)
        except json.JSONDecodeError as exc:
            raise ConnectionError("Thunder returned an invalid JSON response") from exc

    async def _send(
        self,
        method: str,
        path: str,
        body: object | None,
        query: dict[str, object] | None,
        timeout: float | None,
    ) -> bytes:
        """Send one attempt and return the response body, raising API errors."""
        session = self._get_session()
        url = f"{self._config.api_url}/v1{path}"
        params = (
            {key: str(value) for key, value in query.items() if value not in (None, "")}
            if query
            else None
        )
        # None means the session default; aiohttp treats an explicit None as
        # "no timeout at all", which is never what a caller here wants.
        assert timeout is None or timeout > 0, timeout
        options = (
            {"timeout": aiohttp.ClientTimeout(total=timeout)} if timeout is not None else {}
        )
        headers = {"Authorization": f"Bearer {self._config.api_token}"}
        async with session.request(
            method, url, json=body, params=params, headers=headers, **options
        ) as response:
            payload = await response.read()
            if response.status >= 400:
                code = None
                try:
                    parsed = json.loads(payload)
                    message = (
                        parsed.get("message")
                        or f"Thunder API returned HTTP {response.status}"
                    )
                    code = parsed.get("error")
                except (json.JSONDecodeError, AttributeError):
                    message = f"Thunder API returned HTTP {response.status}"
                raise _api_error(response.status, code, message, response.headers)
        return payload

    @on_bridge
    async def list_workspaces_async(self) -> list[Workspace]:
        """Awaitable form of ``list_workspaces``."""
        response = await self._request_json("GET", "/workspaces")
        if not isinstance(response, list):
            raise ConnectionError("Thunder returned an unexpected response")
        workspaces = [
            Workspace(
                id=str(item.get("id", "")),
                name=str(item.get("name", "")),
                role=str(item["role"]) if item.get("role") else None,
            )
            for item in response
            if isinstance(item, dict) and item.get("id")
        ]
        self._workspace_ids = {item.name.lower(): item.id for item in workspaces}
        self._workspace_ids.update({item.id.lower(): item.id for item in workspaces})
        self._workspace_ids_at = time.monotonic()
        return workspaces

    def list_workspaces(self) -> list[Workspace]:
        """List the workspaces this credential can access, main first."""
        return bridge().run(self.list_workspaces_async())

    async def _resolve_workspace(self, reference: str | None) -> str:
        """Turn a workspace name or ID into its ID.

        The argument wins, then ``TNR_WORKSPACE``, then main. Main and ``ws-`` IDs
        need no request, so a client that never names a workspace makes none. The
        list is shared by the whole organization's rate limit, so it is cached, and
        reread once when a name is missing in case it is new.
        """
        chosen = (reference or os.environ.get(WORKSPACE_ENV_VAR) or "").strip()
        key = chosen.lower()
        if not chosen or key == MAIN_WORKSPACE_ID:
            return MAIN_WORKSPACE_ID
        if key.startswith(WORKSPACE_ID_PREFIX):
            return chosen
        if time.monotonic() - self._workspace_ids_at < WORKSPACE_CACHE_SECONDS:
            cached = self._workspace_ids.get(key)
            if cached is not None:
                return cached
        workspaces = await self.list_workspaces_async()
        resolved = self._workspace_ids.get(key)
        if resolved is None:
            available = ", ".join(item.name for item in workspaces) or "none"
            raise NotFoundError(
                f"no workspace named {chosen!r} is available to this credential; "
                f"available workspaces: {available}"
            )
        return resolved

    def _credentials_for(self, workspace_id: str) -> CredentialStore:
        store = self._workspace_credentials.get(workspace_id)
        if store is None:
            store = CredentialStore(
                self._config.paths, workspace_id=workspace_id, lock=self._credential_lock
            )
            self._workspace_credentials[workspace_id] = store
        return store

    @on_bridge
    async def get_pricing_async(self) -> Pricing:
        """Awaitable form of ``get_pricing``."""
        response = await self._request("GET", "/pricing")
        rates = response.get("pricing")
        if not isinstance(rates, dict):
            raise ThunderError("invalid pricing catalog", code="invalid_pricing")

        def rate(key: str, default: float | None = None) -> float:
            if default is not None and key not in rates:
                return default
            value = rates.get(key)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ThunderError(f"invalid or missing rate: {key}", code="invalid_pricing")
            try:
                result = float(value)
            except OverflowError as exc:
                raise ThunderError(f"invalid rate: {key}", code="invalid_pricing") from exc
            if not math.isfinite(result) or result < 0:
                raise ThunderError(f"invalid rate: {key}", code="invalid_pricing")
            return result

        return Pricing(
            vcpu=rate("sandbox_vcpu"),
            storage_gib=rate("sandbox_storage_gb"),
            memory_gib=rate("sandbox_memory_gb"),
            gpu={
                gpu: rate(f"sandbox_{gpu.value.lower()}")
                for gpu in GPUType
                if gpu not in (GPUType.NONE, GPUType.UNKNOWN)
                and f"sandbox_{gpu.value.lower()}" in rates
            },
            timing_sensitive_multiplier=rate("sandbox_timing_sensitive_multiplier", 1.0),
            eight_gpu_multiplier=rate("sandbox_8x_gpu_multiplier", 1.0),
            broad_region_multiplier=rate("sandbox_broad_region_multiplier", 1.0),
            narrow_region_multiplier=rate("sandbox_narrow_region_multiplier", 1.0),
        )

    def get_pricing(self) -> Pricing:
        """Fetch current USD/hour resource rates, subject to API-side caching.

        Memory and storage rates are per GiB. Unpublished GPU rates are omitted.
        The timing-sensitive, 8-GPU and region multipliers scale a sandbox's whole
        rate (see ``Sandbox.get_price_per_second``); an unpublished one is 1.
        """
        return bridge().run(self.get_pricing_async())

    @on_bridge
    async def get_regions_async(self) -> Regions:
        """Awaitable form of ``get_regions``."""
        response = await self._request("GET", "/sandbox-regions")

        def names(key: str) -> tuple[str, ...]:
            value = response.get(key) or []
            if not isinstance(value, list) or not all(isinstance(one, str) for one in value):
                raise ThunderError(f"invalid region list: {key}", code="invalid_regions")
            return tuple(value)

        return Regions(
            broad=names("broadRegions"),
            narrow_area=names("narrowAreaRegions"),
            narrow_country=names("narrowCountryRegions"),
        )

    def get_regions(self) -> Regions:
        """Fetch the regions a sandbox can ask for now: those with capacity.

        A broad region is billed at the broad-region multiplier, and a
        sandbox that asks only for narrow ones at the narrow-region
        multiplier (see ``get_pricing``).
        """
        return bridge().run(self.get_regions_async())

    async def _sandbox_build(
        self, image: "Image"
    ) -> "tuple[dict[str, object], _CanonicalBuildContext | None]":
        """Describe ``image`` by its source, for a sandbox start's ``build``.

        Thunder builds or imports the image for the sandbox it starts, in the
        form that sandbox boots (the VM image, or with ``timing_sensitive``
        the container image), or starts it at once from the organization's
        earlier build of the same source. A Dockerfile image's build context
        is archived and hashed here; the caller uploads the archive if the
        start asks for it, and then closes it.
        """
        from .image import Image, _create_canonical_build_context

        if not isinstance(image, Image):
            raise InvalidRequestError("image must be created with Image.from_*()")
        build: dict[str, object] = {}
        if image._source == "registry":
            build["registry"] = {
                "reference": image._registry_url,
                **({"username": image._registry_username} if image._registry_username else {}),
                **({"password": image._registry_password} if image._registry_password else {}),
            }
            return build, None
        if image._context_directory is None:
            raise InvalidRequestError("Dockerfile image has no build context")
        context = await asyncio.to_thread(
            _create_canonical_build_context,
            image._context_directory,
            self._config.paths.image_build_contexts,
        )
        dockerfile: dict[str, object] = {
            "recipe_hash": context.recipe_hash,
            "context_hash": context.context_hash,
            "dockerfile_hash": context.dockerfile_hash,
            "build_options_hash": context.build_options_hash,
            "archive_bytes": context.archive_bytes,
        }
        if image._registry_host is not None:
            dockerfile["registry_host"] = image._registry_host
            dockerfile["registry_username"] = image._registry_username
            dockerfile["registry_password"] = image._registry_password
        build["dockerfile"] = dockerfile
        return build, context

    async def _upload_build_context(
        self, context: "_CanonicalBuildContext", upload: Mapping[str, object]
    ) -> None:
        """Send the build context with the presigned request a start returned.

        The request goes straight to object storage, so it carries none of
        this client's headers or credentials. Transient failures retry until
        the upload expires; the build, and its sandbox, fail if the archive
        never arrives.
        """
        url, method, headers, expires_at = (
            upload.get("url"),
            upload.get("method"),
            upload.get("headers") or {},
            upload.get("expires_at"),
        )
        if (
            not isinstance(url, str)
            or not url.startswith("https://")
            or method != "PUT"
            or not isinstance(headers, Mapping)
            or not isinstance(expires_at, str)
        ):
            raise ConnectionError("Thunder returned an invalid build context upload")
        try:
            deadline = parse_time(expires_at).timestamp()
        except ValueError as error:
            raise ConnectionError("Thunder returned an invalid build context upload") from error
        # The length is the archive's, whatever the signed headers spell it as.
        request_headers = {
            str(key): str(value)
            for key, value in headers.items()
            if str(key).lower() != "content-length"
        }
        request_headers["Content-Length"] = str(context.archive_bytes)

        async def archive_chunks(archive: BinaryIO) -> AsyncGenerator[bytes, None]:
            # A plain byte stream: a file object would make aiohttp add a
            # Content-Disposition (and Content-Type) the URL was not signed for.
            while chunk := await asyncio.to_thread(archive.read, 1 << 20):
                yield chunk

        delay = 1.0
        async with aiohttp.ClientSession() as session:
            while True:
                # Opened for each attempt and closed after it, so one cut off
                # mid-stream does not leave the archive open.
                archive = context.archive_path.open("rb")
                try:
                    async with session.put(
                        url,
                        data=archive_chunks(archive),
                        headers=request_headers,
                        skip_auto_headers=["Content-Type"],
                        # A stalled attempt is cut off and retried while the
                        # URL is still valid, rather than holding it to expiry.
                        timeout=aiohttp.ClientTimeout(
                            total=max(60.0, deadline - time.time()),
                            sock_connect=UPLOAD_STALL_SECONDS,
                            sock_read=UPLOAD_STALL_SECONDS,
                        ),
                    ) as response:
                        if response.status < 300:
                            return
                        detail = (await response.text())[:200]
                        if response.status < 500 and response.status != 429:
                            raise ConnectionError(
                                "object storage refused the build context upload "
                                f"(HTTP {response.status}): {detail}"
                            )
                except (aiohttp.ClientError, asyncio.TimeoutError, TimeoutError):
                    pass
                finally:
                    archive.close()
                remaining = deadline - time.time()
                if remaining <= 1.0:
                    raise SandboxTimeoutError(
                        "the build context upload did not finish before it expired"
                    )
                await asyncio.sleep(min(delay, remaining - 1.0))
                delay = min(30.0, delay * 2.0)

    async def _resolve_snapshot(self, snapshot_id: str, workspace_id: str) -> str:
        """Wait for snapshot ``snapshot_id`` to be taken, for a sandbox start
        that restores it, and return its image ID. A snapshot is an image
        already: its ID reads as one, BUILDING while the snapshot is taken.
        Whether it restores as the sandbox asks is the API's to decide, at
        create."""
        query = _image_read_query(workspace_id)
        response = await self._request(
            "GET", f"/sandbox-images/{quote(snapshot_id, safe='')}", query=query
        )
        delay = 1.0
        retry_after = 0.0
        failing_since: float | None = None
        while True:
            state = response.get("state")
            image_id = response.get("id")
            if not isinstance(image_id, str) or not image_id:
                raise ConnectionError("Thunder returned an invalid sandbox image ID")
            if state == "READY":
                return image_id
            if state == "FAILED":
                code = response.get("failure_code")
                detail = response.get("failure") or "the snapshot failed"
                prefix = f"[{code}] " if code else ""
                raise SandboxFailedError(
                    prefix + str(detail), code=str(code) if code else None
                )
            if state != "BUILDING":
                raise ConnectionError(f"Thunder returned an unknown image state: {state!r}")
            await asyncio.sleep(max(delay, retry_after))
            delay = min(IMAGE_POLL_MAX_DELAY_SECONDS, delay * 2)
            try:
                response = await self._request(
                    "GET",
                    f"/sandbox-images/{quote(image_id, safe='')}",
                    query=query,
                )
            except (ConnectionError, RetryableError) as exc:
                # Asked again later: the snapshot is taken whether or not
                # anyone asks. Every create waiting on one polls, against one
                # organization-wide limit, so a 429 is expected here.
                now = time.monotonic()
                failing_since = now if failing_since is None else failing_since
                if now - failing_since >= IMAGE_POLL_OUTAGE_SECONDS:
                    raise
                retry_after = exc.retry_after or 0.0
                continue
            failing_since, retry_after = None, 0.0

    @on_bridge
    async def close_async(self) -> None:
        """Awaitable form of ``close``."""
        await self._close_session()

    async def _close_session(self) -> None:
        # Not on_bridge, so the bridge can run it while it stops (add_cleanup).
        if self._closed:
            return
        self._closed = True
        if self._session is not None:
            await self._session.close()

    def close(self) -> None:
        """Close the client's HTTP session. Sandboxes it made stay running.
        Closing the shared client is allowed: the next call that needs it
        makes it again."""
        bridge().run(self.close_async())

    def __enter__(self) -> "Client":
        if self._closed:
            raise ConnectionError("client is closed")
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    async def __aenter__(self) -> "Client":
        if self._closed:
            raise ConnectionError("client is closed")
        return self

    async def __aexit__(
        self, exc_type: object, exc: object, traceback: object
    ) -> None:
        await self.close_async()


class _SharedClient:
    """The process's shared client (``Client.default``), tied to the bridge
    it was made on: its HTTP session belongs to that bridge's loop, so once
    the bridge is replaced (a forked child, or a shutdown) a new one is made."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._client: Client | None = None
        self._bridge: AsyncBridge | None = None

    def current(self) -> Client | None:
        """The shared client if it can still be used. Call with ``lock`` held."""
        client, owner = self._client, self._bridge
        if client is None or client._closed or owner is None or not owner.alive:
            return None
        return client

    def install(self, client: Client) -> Client:
        """Make ``client`` the shared one. Call with ``lock`` held."""
        owner = bridge()
        owner.add_cleanup(client._close_session)
        self._client, self._bridge = client, owner
        return client

    def forget_after_fork(self) -> None:
        # The parent's client and lock belong to threads the child lacks.
        self.lock = threading.Lock()
        self._client = self._bridge = None


_shared = _SharedClient()
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_shared.forget_after_fork)
