"""Native asynchronous HTTP client for Thunder sandboxes."""

from __future__ import annotations

import asyncio
import json
import math
import os
import threading
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import aiohttp
import asyncssh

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
from ._common.types import MAIN_WORKSPACE_ID, GPUType, Pricing, Workspace, workspace_scope
from ._version import __version__
from ._credentials import CredentialStore
from ._sync import AsyncBridge, bridge, on_bridge

if TYPE_CHECKING:
    from .image import Image, _CanonicalBuildContext, _ResolvedImage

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

# An image is polled after 1 second, then twice as long each time, up to
# this: every create waiting on an image polls, against one rate limit for the
# whole organization.
IMAGE_POLL_MAX_DELAY_SECONDS = 5.0
# How long polling an image may keep failing before its error is raised.
IMAGE_POLL_OUTAGE_SECONDS = 120.0

# The build-context upload's SSH connection, as the sandbox channels connect:
# a connection that stalls fails, and is retried, instead of waiting out the
# upload's window.
UPLOAD_CONNECT_TIMEOUT_SECONDS = 15.0
UPLOAD_KEEPALIVE_INTERVAL_SECONDS = 15
UPLOAD_KEEPALIVE_COUNT_MAX = 4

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

        def rate(key: str) -> float:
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
        )

    def get_pricing(self) -> Pricing:
        """Fetch current USD/hour resource rates, subject to API-side caching.

        Memory and storage rates are per GiB. Unpublished GPU rates are omitted.
        """
        return bridge().run(self.get_pricing_async())

    async def _resolve_image(
        self,
        image: "Image",
        *,
        timeout_sec: float | None = 7200,
        _gated_features: Mapping[str, object] | None = None,
        spec: Mapping[str, object] | None = None,
        queue: bool = False,
        workspace: str | None = None,
        timing_sensitive: bool = False,
    ) -> "_ResolvedImage":
        """Build or import ``image`` and wait until it is ready, for
        ``Sandbox.create``, which calls it on every create. Internal: the
        resolved image may be removed once no sandbox uses it, so it is never
        kept.

        The image is prepared for the sandbox it is for: to boot as the whole
        VM, or, with ``timing_sensitive``, to run as a gVisor container. An
        image prepared for the other kind is refused here; a snapshot keeps
        its own form, and the API refuses a restore it doesn't support.

        READY means the image's configuration (ENTRYPOINT, CMD, WORKDIR) is
        recorded too; until then Thunder reports it BUILDING. ``spec``
        supplies the sandbox's resources for a capacity check that reserves
        nothing; ``queue`` skips it. The image is listed in ``workspace`` (a
        name or ID; default ``TNR_WORKSPACE``, else main), which takes the
        developer role there. ``_gated_features`` is passed as is, without
        ``vm``: the form always follows the sandbox.
        """
        from .image import Image, _create_canonical_build_context

        if not isinstance(image, Image):
            raise InvalidRequestError("image must be created with Image.from_*()")
        if not isinstance(queue, bool):
            raise InvalidRequestError("queue must be a boolean")
        if not isinstance(timing_sensitive, bool):
            raise InvalidRequestError("timing_sensitive must be a boolean")
        if timeout_sec is not None and timeout_sec <= 0:
            raise InvalidRequestError("image timeout_sec must be positive or None")
        workspace_id = await self._resolve_workspace(workspace)
        scope = workspace_scope(workspace_id)
        deadline = None if timeout_sec is None else time.monotonic() + timeout_sec
        # Never "mode": the image's form follows sdkVersion and
        # timing_sensitive.
        mode_fields: dict[str, object] = {"sdkVersion": __version__}
        if timing_sensitive:
            mode_fields["timing_sensitive"] = True
        build_features = None if _gated_features is None else dict(_gated_features)
        gated_vm = build_features is not None and "vm" in build_features
        if build_features is not None:
            build_features.pop("vm", None)
        if build_features is not None and (build_features or not gated_vm):
            mode_fields["gatedFeatures"] = build_features

        context = None
        try:
            if image._source == "snapshot":
                # A snapshot is an image already: its ID reads as one, BUILDING
                # while the snapshot is taken. Whether it restores as the
                # sandbox asks is the API's to decide, at create.
                response = await self._request(
                    "GET",
                    f"/sandbox-images/{quote(image._snapshot_id or '', safe='')}",
                    query=_image_read_query(workspace_id),
                    timeout=self._request_timeout(deadline),
                )
            elif image._source == "registry":
                request_body: dict[str, object] = {
                    "reference": image._registry_url,
                    "username": image._registry_username,
                    "password": image._registry_password,
                    **scope,
                }
                if image._display_name is not None:
                    request_body["display_name"] = image._display_name
                request_body.update(mode_fields)
                if queue:
                    request_body["queue"] = True
                if spec is not None:
                    request_body["spec"] = dict(spec)
                response = await self._start_image(
                    "/sandbox-images/from-registry",
                    request_body,
                    deadline=deadline,
                    workspace_id=workspace_id,
                )
            else:
                if image._context_directory is None:
                    raise InvalidRequestError("Dockerfile image has no build context")
                upload_key = asyncssh.generate_private_key(
                    "ssh-ed25519", comment="thunder-image-upload"
                )
                upload_public_key = (
                    upload_key.export_public_key().decode("utf-8").strip()
                )
                context = await asyncio.to_thread(
                    _create_canonical_build_context,
                    image._context_directory,
                    self._config.paths.image_build_contexts,
                )
                request_body = {
                    "recipe_hash": context.recipe_hash,
                    "context_hash": context.context_hash,
                    "dockerfile_hash": context.dockerfile_hash,
                    "build_options_hash": context.build_options_hash,
                    "archive_bytes": context.archive_bytes,
                    "ssh_public_key": upload_public_key,
                    **scope,
                }
                if image._display_name is not None:
                    request_body["display_name"] = image._display_name
                if image._registry_host is not None:
                    request_body["registry_host"] = image._registry_host
                    request_body["registry_username"] = image._registry_username
                    request_body["registry_password"] = image._registry_password
                request_body.update(mode_fields)
                if queue:
                    request_body["queue"] = True
                if spec is not None:
                    request_body["spec"] = dict(spec)
                response = await self._start_image(
                    "/sandbox-images/from-dockerfile",
                    request_body,
                    deadline=deadline,
                    workspace_id=workspace_id,
                )
                upload = response.get("upload")
                if upload is not None:
                    if not isinstance(upload, dict):
                        raise ConnectionError("Thunder returned an invalid image upload")
                    await self._upload_image_context(
                        context,
                        upload,
                        private_key=upload_key,
                        deadline=deadline,
                    )
                del upload_key
            resolved = await self._wait_for_image(
                response, deadline=deadline, workspace_id=workspace_id
            )
        finally:
            if context is not None:
                await asyncio.to_thread(context.close)
        # The form must be the one the sandbox boots. A container image for a
        # VM sandbox means the API took this SDK for one older than 1.0.0. A
        # snapshot's form is its own, not prepared for this create.
        if image._source == "snapshot":
            return resolved
        if timing_sensitive and resolved.vm:
            raise ConnectionError("Thunder built a VM image for a timing-sensitive sandbox")
        if not timing_sensitive and not resolved.vm:
            raise ConnectionError(
                "Thunder built a container image for a VM sandbox: it took SDK "
                f"version {__version__!r} for one older than 1.0.0"
            )
        return resolved

    async def _start_image(
        self,
        path: str,
        body: dict[str, object],
        *,
        deadline: float | None,
        workspace_id: str,
    ) -> dict[str, Any]:
        try:
            return await self._request(
                "POST", path, body=body, timeout=self._request_timeout(deadline)
            )
        except AuthenticationError as exc:
            # A role that cannot build is not a bad token, which is what this
            # error type otherwise suggests. A request with gatedFeatures can
            # be refused with this code for another reason, so it stays as is.
            if exc.code != "forbidden" or "gatedFeatures" in body:
                raise
            raise AuthenticationError(
                f"developer access to workspace {workspace_id!r} is required "
                "to build or import its images",
                code=exc.code,
                status=exc.status,
            ) from exc

    def _request_timeout(self, deadline: float | None) -> float:
        if deadline is None:
            return 60
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SandboxTimeoutError("image preparation timed out")
        return min(remaining, 60)

    async def _upload_image_context(
        self,
        context: "_CanonicalBuildContext",
        upload: dict[str, Any],
        *,
        private_key: asyncssh.SSHKey,
        deadline: float | None,
    ) -> None:
        try:
            host = upload["host"]
            port = upload["port"]
            username = upload["username"]
            path = upload["path"]
            host_public_key = upload["host_public_key"]
            expires_at = upload["expires_at"]
        except (KeyError, TypeError) as error:
            raise ConnectionError("Thunder returned an incomplete image upload") from error
        if (
            not isinstance(host, str)
            or not host
            or host != host.strip()
            or not isinstance(port, int)
            or isinstance(port, bool)
            or not 1 <= port <= 65535
            or username != "image-upload"
            or path != "/build-context.tar"
            or not isinstance(host_public_key, str)
            or not isinstance(expires_at, str)
        ):
            raise ConnectionError("Thunder returned an invalid image upload")
        try:
            expiry_seconds = parse_time(expires_at).timestamp()
        except ValueError as error:
            raise ConnectionError("Thunder returned an invalid image upload expiry") from error
        try:
            host_key = asyncssh.import_public_key(host_public_key)
            canonical_host_key = host_key.export_public_key().decode("utf-8").strip()
        except (asyncssh.Error, UnicodeError, ValueError) as error:
            raise ConnectionError("Thunder returned an invalid image upload host key") from error
        if canonical_host_key != host_public_key.strip():
            raise ConnectionError("Thunder returned an invalid image upload host key")

        while True:
            remaining = expiry_seconds - datetime.now(timezone.utc).timestamp()
            if deadline is not None:
                remaining = min(remaining, deadline - time.monotonic())
            if remaining <= 0:
                raise SandboxTimeoutError("image upload expired before it completed")
            try:
                await asyncio.wait_for(
                    self._sftp_image_context(
                        context,
                        host=host,
                        port=port,
                        username=username,
                        path=path,
                        private_key=private_key,
                        host_key=host_key,
                    ),
                    timeout=remaining,
                )
                return
            except (
                asyncssh.PermissionDenied,
                asyncssh.HostKeyNotVerifiable,
                asyncssh.SFTPError,
            ) as error:
                raise ConnectionError(
                    f"Thunder rejected the image build-context upload: {error}"
                ) from error
            # A timeout is the upload's window running out, or the connection's
            # own (connect_timeout), which is retried like any other failure.
            except (OSError, asyncssh.Error, asyncio.TimeoutError) as error:
                remaining = expiry_seconds - datetime.now(timezone.utc).timestamp()
                if deadline is not None:
                    remaining = min(remaining, deadline - time.monotonic())
                if remaining <= 1:
                    if isinstance(error, asyncio.TimeoutError):
                        raise SandboxTimeoutError(
                            "image upload expired before it completed"
                        ) from error
                    raise ConnectionError(
                        f"could not upload the image build context over SFTP: {error}"
                    ) from error
                await asyncio.sleep(min(1.0, remaining))

    async def _sftp_image_context(
        self,
        context: "_CanonicalBuildContext",
        *,
        host: str,
        port: int,
        username: str,
        path: str,
        private_key: asyncssh.SSHKey,
        host_key: asyncssh.SSHKey,
    ) -> None:
        connection = await asyncssh.connect(
            host,
            port,
            username=username,
            client_keys=[private_key],
            known_hosts=([host_key], [], []),
            agent_path=None,
            preferred_auth=["publickey"],
            config=None,
            connect_timeout=UPLOAD_CONNECT_TIMEOUT_SECONDS,
            keepalive_interval=UPLOAD_KEEPALIVE_INTERVAL_SECONDS,
            keepalive_count_max=UPLOAD_KEEPALIVE_COUNT_MAX,
        )
        try:
            async with connection.start_sftp_client() as sftp:
                async with sftp.open(path, "wb") as remote:
                    with context.archive_path.open("rb") as archive:
                        while chunk := archive.read(1024 * 1024):
                            await remote.write(chunk)
        finally:
            connection.close()
            await connection.wait_closed()

    async def _wait_for_image(
        self,
        response: dict[str, Any],
        *,
        deadline: float | None,
        workspace_id: str,
    ) -> "_ResolvedImage":
        from .image import _ResolvedImage

        query = _image_read_query(workspace_id)
        delay = 1.0
        retry_after = 0.0
        failing_since: float | None = None
        while True:
            state = response.get("state")
            image_id = response.get("id")
            if not isinstance(image_id, str) or not image_id:
                raise ConnectionError("Thunder returned an invalid sandbox image ID")
            if state == "READY":
                reference = response.get("managed_reference")
                digest = response.get("managed_digest")
                if (
                    not isinstance(reference, str)
                    or not reference
                    or not isinstance(digest, str)
                    or not digest
                ):
                    raise ConnectionError("Thunder returned an incomplete ready image")
                return _ResolvedImage(
                    image_id,
                    reference,
                    digest,
                    str(response.get("workspace_id") or workspace_id),
                    vm=response.get("mode") == "vm",
                )
            if state == "FAILED":
                code = response.get("failure_code")
                detail = response.get("failure") or "image preparation failed"
                prefix = f"[{code}] " if code else ""
                raise SandboxFailedError(
                    prefix + str(detail), code=str(code) if code else None
                )
            if state != "BUILDING":
                raise ConnectionError(f"Thunder returned an unknown image state: {state!r}")
            wait = max(delay, retry_after)
            if deadline is not None:
                wait = min(wait, max(0, deadline - time.monotonic()))
            await asyncio.sleep(wait)
            delay = min(IMAGE_POLL_MAX_DELAY_SECONDS, delay * 2)
            try:
                response = await self._request(
                    "GET",
                    f"/sandbox-images/{quote(image_id, safe='')}",
                    query=query,
                    timeout=self._request_timeout(deadline),
                )
            except (ConnectionError, RetryableError) as exc:
                # Asked again later: the image builds whether or not anyone
                # asks. Every create waiting on an image polls, against one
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
