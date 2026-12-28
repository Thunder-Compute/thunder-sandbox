"""A Thunder sandbox: lifecycle, processes, and the ``filesystem`` and
``network`` namespaces.

Lifecycle goes through the REST API. Processes and files go through the
sandbox's execution channel, chosen on first use and kept.

Every method that does I/O comes in two forms: ``x()`` blocks, and
``await x_async()`` doesn't. Both run on the SDK's bridge (``_sync``), so a
sandbox can be used through either, from any thread, in any mix.
"""

from __future__ import annotations

import asyncio
import ipaddress
import random
import re
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, cast, overload
from urllib.parse import quote

import asyncssh

from ._common.exceptions import (
    ConflictError,
    ConnectionError,
    ImageBuildError,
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
from ._common.types import (
    MAIN_WORKSPACE_ID,
    BuildFailure,
    GPUType,
    InternetAccess,
    NetworkPolicy,
    Resources,
    RestartPolicy,
    SandboxInfo,
    SandboxMetrics,
    SandboxStatus,
    _SSHEndpoint,
    _SSHJump,
    workspace_scope,
)
from ._sync import BlockingIterator, bridge, on_bridge, on_bridge_iterator
from .channels import ExecutionChannel
from .channels._jobs import new_job_id
from .channels._remote import _remember_host_key
from .channels.ssh_channel import SSHChannel
from .channels.ssh_docker_channel import SSHDockerChannel
from .channels.ssh_host_channel import SSHHostChannel
from .channels.spec import (
    DEFAULT_GRACE_PERIOD_SEC,
    DEFAULT_PTY_COLS,
    DEFAULT_PTY_ROWS,
    DEFAULT_PTY_TERM,
    DEFAULT_UMASK,
    IMAGE_COMMAND_ID,
    ExecRequest,
    _check_id,
    check_seconds,
)
from .client import Client
from .filesystem import Filesystem
from .image import Image
from .network import Network
from .process import ImageCommand, Process

if TYPE_CHECKING:
    from .channels.grpc_channel import GRPCChannel


class Sandbox:
    """A handle on one Thunder sandbox.

    Get one from ``create``, ``from_id``, ``from_name`` or ``list``; building
    one directly isn't supported. A handle holds the sandbox's state as last
    read from the API (``info`` and the properties drawn from it), which
    ``refresh``, the waits and ``network.update_policy`` read again. Any
    number of handles, in any number of processes, can address the same
    sandbox.

    ``exec``, ``get_process`` and ``get_command`` run and read processes;
    ``filesystem`` copies files in and out; ``network`` reads and replaces
    the outbound policy. ``terminate`` stops the sandbox; otherwise it stops
    when its lifetime (``create``'s ``timeout_sec``) ends.
    """

    def __init__(self, client: Client, info: SandboxInfo) -> None:
        self._client = client
        self._info = info
        self._channel: ExecutionChannel | None = None
        # The kind chosen first, which a replacement after _close_connection
        # keeps: by then _gateway_enabled may be false (a finished sandbox).
        self._channel_kind: _ChannelType | None = None
        # Whether a startup wait is preparing a gRPC channel (one at a time).
        self._preparing_channel = False
        # Whether this handle created the sandbox, which then uses gRPC: a
        # call on it while it starts is sent at once (see _send_early).
        self._created_here = False
        # A wait for startup that calls sent early share, and the read of
        # the sandbox once one was served.
        self._startup: asyncio.Future[None] | None = None
        self._catching_up: asyncio.Task[None] | None = None
        # Added to wait_until_ready's timeout for a sandbox this handle
        # created from a snapshot: its disk is restored before it boots.
        self._restore_budget_sec = 0.0
        self._filesystem = Filesystem(self)
        self._network = Network(self)

    # ------------------------------------------------------------ lifecycle

    @staticmethod
    @on_bridge
    async def create_async(
        *,
        image: Image | None = None,
        entrypoint: Sequence[str] | None = None,
        cmd: Sequence[str] | None = None,
        workdir: str | None = None,
        restart: RestartPolicy = RestartPolicy.NO,
        name: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout_sec: int | None = 300,
        cpu: int = 4,
        memory_gib: int = 32,
        storage_gib: int = 50,
        gpu_type: GPUType = GPUType.NONE,
        gpu_count: int = 0,
        timing_sensitive: bool = False,
        queue: bool = False,
        region: str | Sequence[str] | None = None,
        cohort: str | None = None,
        block_network: bool = False,
        outbound_cidr_allowlist: Sequence[str] | None = None,
        outbound_domain_allowlist: Sequence[str] | None = None,
        workspace: str | None = None,
        client: Client | None = None,
        _gated_features: Mapping[str, object] | None = None,
    ) -> Sandbox:
        """Awaitable form of ``create``."""
        # The start names the image by its source (``build``): Thunder builds
        # or imports it in the form this sandbox boots while the sandbox holds
        # its place, or starts at once from the organization's earlier build.
        # The command overrides go as given (see ``_command_fields``); the API
        # merges them into the image's config once it is known. A snapshot
        # is an image already: the start names it by ``image_id`` once it is
        # taken. ``Sandbox.vm`` reads what the API reports actually started.
        restart = _validate_create(
            image=image, entrypoint=entrypoint, cmd=cmd, workdir=workdir,
            restart=restart, name=name, env=env, timeout_sec=timeout_sec,
            cpu=cpu, memory_gib=memory_gib, storage_gib=storage_gib,
            gpu_type=gpu_type, gpu_count=gpu_count,
            timing_sensitive=timing_sensitive, queue=queue, region=region,
            cohort=cohort, block_network=block_network,
            outbound_cidr_allowlist=outbound_cidr_allowlist,
            outbound_domain_allowlist=outbound_domain_allowlist,
        )
        resolved_client = client or Client.default()
        workspace_id = await resolved_client._resolve_workspace(workspace)
        spec: dict[str, object] = {
            "cpu_count": cpu,
            "memory_gib": memory_gib,
            "storage_gib": storage_gib,
            **(
                {"gpu_type": gpu_type.value, "gpu_count": gpu_count}
                if gpu_type is not GPUType.NONE
                else {}
            ),
        }
        build, context, snapshot_image_id = None, None, None
        if image is not None and image._source == "snapshot":
            snapshot_image_id = await resolved_client._resolve_snapshot(
                image._snapshot_id or "", workspace_id
            )
        elif image is not None:
            build, context = await resolved_client._sandbox_build(image)
        internet_access, cidrs, domains = _network_policy_request(
            block_network, outbound_cidr_allowlist, outbound_domain_allowlist
        )
        request: dict[str, object] = {
            "client_capabilities": {"proxy_jump": True},
            **resolved_client._start_attribution(),
            **({"queue": True} if queue else {}),
            **(
                {"region": region if isinstance(region, str) else list(region)}
                if region is not None
                else {}
            ),
            **workspace_scope(workspace_id),
            "spec": spec,
            "env": dict(env or {}),
            "lifetime": {
                "enforce_ttl": timeout_sec is not None,
                **({"max_ttl_seconds": timeout_sec} if timeout_sec is not None else {}),
            },
            "network_policy": {
                "internet_access": internet_access,
                "cidr_allowlist": cidrs,
                "domain_allowlist": domains,
            },
            **({"timing_sensitive": True} if timing_sensitive else {}),
            **({"cohort": cohort} if cohort is not None else {}),
            **({"gatedFeatures": dict(_gated_features)} if _gated_features is not None else {}),
            **({"name": name} if name is not None else {}),
            **({"build": build} if build is not None else {}),
            **({"image_id": snapshot_image_id} if snapshot_image_id is not None else {}),
            **_command_fields(entrypoint, cmd, workdir, restart),
        }
        sandbox_id: str | None = None
        try:
            response = await _start_sandbox(resolved_client, request)
            sandbox_id = str(response.get("id") or "")
            if not sandbox_id:
                raise SandboxFailedError("Thunder did not return a sandbox ID")
            if build is not None:
                started_build = response.get("build")
                if not isinstance(started_build, dict):
                    # An API from before builds ignores the field and starts a
                    # sandbox without the image; it is stopped below.
                    raise SandboxFailedError(
                        "this Thunder API cannot start a sandbox from an image yet"
                    )
                upload = started_build.get("upload")
                if upload is not None:
                    if not isinstance(upload, dict) or context is None:
                        raise ConnectionError("Thunder returned an invalid build context upload")
                    await resolved_client._upload_build_context(context, upload)
            sandbox = _started_sandbox(resolved_client, sandbox_id, response)
            if sandbox is None:
                # An API that answers the start with only the ID and name:
                # read the rest of ``info`` (the status, the resources) back.
                sandbox = await Sandbox.from_id_async(sandbox_id, client=resolved_client)
            # An API from before workspaces ignores the selector and starts the
            # sandbox in main. Stop it (below) rather than leave it where the
            # caller did not ask for it.
            if workspace_id != MAIN_WORKSPACE_ID and sandbox.workspace_id != workspace_id:
                raise SandboxFailedError(
                    f"this Thunder API did not start the sandbox in workspace "
                    f"{workspace_id!r}; it may not support workspaces"
                )
            if image is not None and image._source == "snapshot":
                sandbox._restore_budget_sec = _restore_budget_sec(
                    sandbox._info.resources.storage_gib
                )
            sandbox._created_here = True
            return sandbox
        except BaseException:
            if sandbox_id:
                with suppress(BaseException):
                    await _stop_unwanted_sandbox(resolved_client, sandbox_id)
            raise
        finally:
            if context is not None:
                await asyncio.to_thread(context.close)

    @staticmethod
    def create(
        *,
        image: Image | None = None,
        entrypoint: Sequence[str] | None = None,
        cmd: Sequence[str] | None = None,
        workdir: str | None = None,
        restart: RestartPolicy = RestartPolicy.NO,
        name: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout_sec: int | None = 300,
        cpu: int = 4,
        memory_gib: int = 32,
        storage_gib: int = 50,
        gpu_type: GPUType = GPUType.NONE,
        gpu_count: int = 0,
        timing_sensitive: bool = False,
        queue: bool = False,
        region: str | Sequence[str] | None = None,
        cohort: str | None = None,
        block_network: bool = False,
        outbound_cidr_allowlist: Sequence[str] | None = None,
        outbound_domain_allowlist: Sequence[str] | None = None,
        workspace: str | None = None,
        client: Client | None = None,
        _gated_features: Mapping[str, object] | None = None,
    ) -> Sandbox:
        """Create a sandbox and return once Thunder has accepted it.

        It may still be starting, or queued: ``wait_until_ready`` waits.
        Every sandbox boots its image as a VM, unless ``timing_sensitive``.

        - ``image``: an ``Image`` recipe. The sandbox starts at once and, with
          status ``BUILDING``, counts against the sandbox limit while Thunder
          builds or imports the image for it, unless the organization already
          has it; then it is queued for capacity and boots. A start that would
          not fit Thunder's current capacity is refused, unless ``queue``.
          Sandboxes started from the same source share one build, and a
          Dockerfile's context is uploaded only when Thunder doesn't have that
          exact context yet. A failed build fails the sandbox, and
          ``wait_until_ready`` (or any call that needs it ready) raises
          ``ImageBuildError`` saying why. The image is listed in
          ``workspace``.
          Default: Thunder's base Ubuntu image. To boot as a VM, the image
          runs its own systemd as PID 1, so it must be Debian, Ubuntu,
          Fedora, CentOS Stream, Rocky Linux, AlmaLinux, Arch Linux or
          openSUSE; ``timing_sensitive`` runs any image.
        - ``entrypoint``, ``cmd``, ``workdir``: the image's command, overridden
          for this sandbox as ``docker run`` overrides it; Thunder merges
          them, and the image itself is unchanged. None (the default) keeps the
          image's own value; an empty list clears it. Overriding
          ``entrypoint`` also clears the image's CMD unless ``cmd`` is given.
          With neither left, nothing runs and the sandbox just stays up.
          ``workdir`` is absolute; default, the image's WORKDIR, else ``/``.
          It is also where ``exec`` starts when given no ``workdir``. The
          command runs as root, with the image's ENV overlaid by ``env``.
        - ``restart``: whether the command runs again after it ends; see
          ``RestartPolicy``. Default ``NO``: at most once. The sandbox stays
          up after the command exits, whichever the policy. ``get_command``
          reads the command's output, state and last exit.
        - ``name``: an optional label, unique among the organization's live
          sandboxes and released when the sandbox finishes, so it can later
          belong to another sandbox: store ``id``, not the name.
          ``from_name`` finds a live sandbox by it, which makes a create
          safe to retry. Printable, with no ``/`` and no
          whitespace at either end; not ``.`` or ``..``, nor wrapped in
          ``__``. Default: the sandbox's ID.
        - ``env``: set on top of the image's ``ENV``, for the image's command
          and every ``exec``. Values are strings; ``None`` is refused.
        - ``timeout_sec``: the sandbox's lifetime in whole seconds, 1 to
          4294967295, counted from when it becomes ready (time spent starting
          or queued doesn't count). None: no limit. Default 300.
        - ``cpu``, ``memory_gib``, ``storage_gib``: whole vCPUs, GiB of
          memory, GiB of storage, each within the API's resource catalog,
          which refuses anything outside it. Default 4, 32 and 50.
        - ``gpu_type`` and ``gpu_count``: ``GPUType.NONE`` with a count of 0
          (the default) is CPU-only; any other type needs a count of 1, 2, 4
          or 8, given explicitly.
        - ``timing_sensitive``: run the image as a gVisor container instead
          of as a VM, with physical GPUs passed through to it rather than
          virtualized, so GPU timing matches bare metal. Requires ``image``.
          Where Thunder doesn't offer it, the API refuses it.
        - ``queue``: wait for capacity without a scheduling timeout. It also
          starts a sandbox whose image must be built without a capacity check.
        - ``region``: where the sandbox may run: one region, or a list of
          regions, any of which may host it. A region is broad (``"na"`` for
          North America, ``"eu"`` for Europe) or narrow (an area or a
          country). ``Client.get_regions`` lists the regions with capacity
          now. A location, not a data-residency guarantee. Default None: any
          region. The API refuses a region that is unknown or has no
          capacity, and raises ``CapacityError`` when none of the regions has
          room.
        - ``cohort``: a name grouping sandboxes whose performance will be
          compared. Every sandbox of an organization's cohort runs on
          comparable hardware, whether or not it is ``timing_sensitive``:
          the first one binds the cohort to a hardware group (the same CPU
          and GPU models, configured alike), and the
          binding holds while any of its sandboxes is live and for 10 minutes
          after the last one ends; then the name is free to bind anew. A
          cohort never moves to other hardware while bound: when its group has
          no room, create raises ``CapacityError``, or with ``queue`` waits.
          1 to 63 letters, digits, ``.``, ``_`` or ``-``, starting and ending
          with a letter or digit. ``hardware_group`` reads the group. Default
          None: any hardware. Where Thunder doesn't group hardware yet, the
          name is ignored: the sandbox may run on any hardware, and
          ``hardware_group`` stays None.
        - ``block_network``, ``outbound_cidr_allowlist``,
          ``outbound_domain_allowlist``: the outbound policy, exactly as
          ``network.update_policy`` takes it.
        - ``workspace``: a workspace name or ``ws-`` ID. Default:
          ``TNR_WORKSPACE``, else main.
        - ``client``: default, ``Client.default()``, the process's shared
          client, made from the Thunder CLI's configuration. The sandbox
          never closes the client it is given. Its ``source`` is sent with the
          request, with the SDK's version.

        If anything fails after Thunder has accepted the sandbox (including
        cancellation), the sandbox is stopped before the error is raised,
        waiting up to five minutes for it to start if it must.
        """
        return bridge().run(Sandbox.create_async(
            image=image,
            entrypoint=entrypoint,
            cmd=cmd,
            workdir=workdir,
            restart=restart,
            name=name,
            env=env,
            timeout_sec=timeout_sec,
            cpu=cpu,
            memory_gib=memory_gib,
            storage_gib=storage_gib,
            gpu_type=gpu_type,
            gpu_count=gpu_count,
            timing_sensitive=timing_sensitive,
            queue=queue,
            region=region,
            cohort=cohort,
            block_network=block_network,
            outbound_cidr_allowlist=outbound_cidr_allowlist,
            outbound_domain_allowlist=outbound_domain_allowlist,
            workspace=workspace,
            client=client,
            _gated_features=_gated_features,
        ))

    @staticmethod
    @on_bridge
    async def from_id_async(sandbox_id: str, *, client: Client | None = None) -> Sandbox:
        """Awaitable form of ``from_id``."""
        resolved_client = client or Client.default()
        response = await resolved_client._request("GET", f"/sandboxes/{_path_segment(sandbox_id)}")
        return Sandbox(resolved_client, _info_from_response(response))

    @staticmethod
    def from_id(sandbox_id: str, *, client: Client | None = None) -> Sandbox:
        """The sandbox with this ID."""
        return bridge().run(Sandbox.from_id_async(sandbox_id, client=client))

    @staticmethod
    @on_bridge
    async def from_name_async(
        name: str, *, workspace: str | None = None, client: Client | None = None
    ) -> Sandbox:
        """Awaitable form of ``from_name``."""
        if not isinstance(name, str) or not name:
            raise InvalidRequestError("sandbox name must be a non-empty string")
        resolved_client = client or Client.default()
        matches = [
            info
            async for info in _list_infos(resolved_client, status="active", workspace=workspace)
            if info.name == name
        ]
        if not matches:
            raise NotFoundError(f"no live sandbox is named {name!r}")
        if len(matches) > 1:
            raise ConflictError(
                f"{len(matches)} live sandboxes are named {name!r}; address one by ID"
            )
        return Sandbox(resolved_client, matches[0])

    @staticmethod
    def from_name(
        name: str, *, workspace: str | None = None, client: Client | None = None
    ) -> Sandbox:
        """The one live sandbox named ``name``. Prefer ``from_id``: names are
        released when a sandbox finishes."""
        return bridge().run(
            Sandbox.from_name_async(name, workspace=workspace, client=client)
        )

    @staticmethod
    @on_bridge_iterator
    async def list_async(
        *,
        status: str | SandboxStatus = "active",
        workspace: str | None = None,
        client: Client | None = None,
    ) -> AsyncIterator[Sandbox]:
        """Awaitable form of ``list``: ``async for sandbox in Sandbox.list_async()``."""
        resolved_client = client or Client.default()
        async for info in _list_infos(resolved_client, status=status, workspace=workspace):
            yield Sandbox(resolved_client, info)

    @staticmethod
    def list(
        *,
        status: str | SandboxStatus = "active",
        workspace: str | None = None,
        client: Client | None = None,
    ) -> Iterator[Sandbox]:
        """One workspace's sandboxes (``workspace``, ``TNR_WORKSPACE``, or
        main), newest first.

        ``status``: ``"active"`` (the default: created or ready), ``"all"``,
        or one ``SandboxStatus``. Fetched a page of 100 at a time as the
        loop reaches it, so stopping early fetches no more; for a list, use
        ``list(Sandbox.list())``.
        """
        return BlockingIterator(
            Sandbox.list_async(status=status, workspace=workspace, client=client)
        )

    @on_bridge
    async def refresh_async(self) -> Sandbox:
        """Awaitable form of ``refresh``."""
        response = await self._client._request(
            "GET", f"/sandboxes/{_path_segment(self.id)}"
        )
        self._info = _info_from_response(response)
        return self

    def refresh(self) -> Sandbox:
        """Re-read the sandbox's state from the API."""
        return bridge().run(self.refresh_async())

    @on_bridge
    async def wait_until_ready_async(self, *, timeout_sec: float | None = 300) -> Sandbox:
        """Awaitable form of ``wait_until_ready``."""
        check_seconds(timeout_sec, "timeout_sec")
        if self.status == SandboxStatus.BUILDING:
            await self._wait_until_built()
        limit = None if timeout_sec is None else timeout_sec + self._restore_budget_sec
        deadline = None if limit is None else time.monotonic() + limit
        if not await self._wait_for_startup_preparing(deadline):
            raise SandboxTimeoutError(
                f"sandbox {self.id} did not become ready within {limit:g} seconds"
            )
        self._raise_unless_ready()
        self._early_channel_started()
        return self

    def wait_until_ready(self, *, timeout_sec: float | None = 300) -> Sandbox:
        """Wait for the sandbox to start, without checking application health.

        A sandbox still building its image waits for the build first, which
        Thunder bounds; ``timeout_sec`` then applies to waiting for capacity
        and booting. If the build fails, this raises ``ImageBuildError`` (a
        ``SandboxFailedError``): its ``cause`` says whether the image is at
        fault (``"user"``), Thunder is (``"platform"``) or Thunder cannot
        tell (``"unknown"``); ``error`` is the build's error text, and for a
        failed Dockerfile step ``step``, ``exit_code`` and ``log`` (the
        step's last output lines) say how.

        A sandbox created from a snapshot (by this handle) first has its disk
        restored, which may take minutes: its wait gets that restore's budget
        on top of ``timeout_sec``, ten minutes plus six seconds per GiB of
        storage.
        """
        return bridge().run(self.wait_until_ready_async(timeout_sec=timeout_sec))

    @on_bridge
    async def poll_async(self) -> int | None:
        """Awaitable form of ``poll``."""
        await self.refresh_async()
        return _exit_code(self.status)

    def poll(self) -> int | None:
        """Refresh the sandbox's status from the API: None while it is live,
        0 once it has finished, 1 if it failed."""
        return bridge().run(self.poll_async())

    @on_bridge
    async def wait_async(self, *, timeout_sec: float | None = None) -> int:
        """Awaitable form of ``wait``."""
        check_seconds(timeout_sec, "timeout_sec")
        deadline = None if timeout_sec is None else time.monotonic() + timeout_sec
        failing_since: float | None = None
        delay = 1.0
        while True:
            ok, failing_since, retry_after = await self._refresh_while_waiting(
                deadline, failing_since
            )
            if ok and (code := _exit_code(self.status)) is not None:
                return code
            if deadline is not None and time.monotonic() >= deadline:
                raise SandboxTimeoutError(
                    f"sandbox {self.id} did not stop within {timeout_sec} seconds"
                )
            await _sleep_until_next_poll(deadline, delay, retry_after)
            delay = min(5.0, delay * 2.0)

    def wait(self, *, timeout_sec: float | None = None) -> int:
        """Wait until the API reports the sandbox stopped: 0 once it has
        finished, 1 if it failed. ``timeout_sec`` bounds the wait (None:
        none); on expiry it raises ``SandboxTimeoutError``."""
        return bridge().run(self.wait_async(timeout_sec=timeout_sec))

    @on_bridge
    async def terminate_async(self, *, timeout_sec: float | None = 300) -> None:
        """Awaitable form of ``terminate``."""
        check_seconds(timeout_sec, "timeout_sec")
        stopped = False
        try:
            deadline = None if timeout_sec is None else time.monotonic() + timeout_sec
            if self.status.terminal:
                stopped = True
                return
            try:
                await _stop_sandbox(self._client, self.id, deadline=deadline)
            except ConflictError as exc:
                # A queued sandbox can be stopped before it is ready. Wait for
                # startup only when the API says the stop needs it.
                if exc.code != "sandbox_not_ready" or self.status not in (
                    SandboxStatus.CREATED, SandboxStatus.BUILDING
                ):
                    raise
                if not await self._wait_for_startup(deadline):
                    raise SandboxTimeoutError(
                        f"sandbox {self.id} did not become ready to stop within "
                        f"{timeout_sec} seconds"
                    ) from exc
                if self.status.terminal:
                    stopped = True
                    return
                await _stop_sandbox(self._client, self.id, deadline=deadline)
            stopped = True
            self._stopped_reads()
            await self.refresh_async()
        finally:
            if stopped:
                self._stopped_reads()
                # The channel is this sandbox's own; the client may be
                # shared. Left open if the stop failed: calls waiting for the
                # sandbox to start still use it.
                await self._close_connection()

    def terminate(self, *, timeout_sec: float | None = 300) -> None:
        """Stop the sandbox; cancels it while queued."""
        bridge().run(self.terminate_async(timeout_sec=timeout_sec))

    @on_bridge
    async def get_price_per_second_async(self) -> float:
        """Awaitable form of ``get_price_per_second``."""
        # A rate for the resources as recorded, whatever the status: not the
        # charges accrued. Prices are read afresh every call.
        pricing = await self._client.get_pricing_async()
        resources = self._info.resources
        total = (
            resources.cpu * pricing.vcpu
            + resources.memory_gib * pricing.memory_gib
            + resources.storage_gib * pricing.storage_gib
        )
        if resources.gpu_count:
            if resources.gpu_type is None or resources.gpu_type not in pricing.gpu:
                raise ThunderError(
                    f"no published rate for GPU type: {resources.gpu_type}",
                    code="pricing_unavailable",
                )
            total += resources.gpu_count * pricing.gpu[resources.gpu_type]
        if self._info.timing_sensitive:
            total *= pricing.timing_sensitive_multiplier
        if resources.gpu_count == 8:
            total *= pricing.eight_gpu_multiplier
        # Independent of timing sensitivity: one broad region among the
        # regions asked for makes the sandbox broad; only narrow ones, narrow.
        if self._info.region:
            broad_regions = (await self._client.get_regions_async()).broad
            broad = any(region.strip().lower() in broad_regions for region in self._info.region)
            total *= pricing.broad_region_multiplier if broad else pricing.narrow_region_multiplier
        # Published rates are per hour.
        return total / 3600

    def get_price_per_second(self) -> float:
        """The sandbox's resources' aggregate USD/second at current rates.

        A timing-sensitive sandbox's rate is multiplied by the timing-sensitive
        multiplier, and an 8-GPU sandbox's by the 8-GPU multiplier.
        Independently, a sandbox that asked for regions has its rate
        multiplied by the broad-region multiplier if any of them is broad (one
        of ``Client.get_regions``' ``broad``), else by the narrow-region
        multiplier. A sandbox with no region has no region multiplier."""
        return bridge().run(self.get_price_per_second_async())

    # ------------------------------------------------------------ metrics

    @on_bridge
    async def get_metrics_async(self) -> SandboxMetrics:
        """Awaitable form of ``get_metrics``."""
        channel = await self._get_channel()
        return await channel.metrics()

    def get_metrics(self) -> SandboxMetrics:
        """Read one immutable snapshot of the sandbox's resource use.

        An unavailable section is None, and ``gpus`` is empty when no GPU
        readings are available. GPU readings may be older than the other
        sections.

        Counters are cumulative since boot. Calculate rates from two samples
        with the same ``boot_id``, dividing the counter's change by the change
        in ``sampled_at_sec``. That clock is seconds since boot, not wall time.

        Waits for startup as ``exec`` does. Sandboxes reached over SSH, and
        servers without metrics support, raise ``UnsupportedFeatureError``.
        """
        return bridge().run(self.get_metrics_async())

    # ------------------------------------------------------------ state

    @property
    def id(self) -> str:
        """The sandbox's ID, which addresses it in every request."""
        return self._info.id

    @property
    def name(self) -> str:
        """Its label: ``create``'s ``name``, else its ID. Not an address."""
        return self._info.name

    @property
    def status(self) -> SandboxStatus:
        """The status last read from the API; ``refresh`` reads it again."""
        return self._info.status

    @property
    def image_id(self) -> str | None:
        """The ID of the image it runs, as the API reports it; None if it
        reports none."""
        return self._info.image_id

    @property
    def build_failure(self) -> BuildFailure | None:
        """Why its image failed to build, if that is why it failed, as of the
        last read (``refresh`` reads again); None otherwise. Calls that need
        a ready sandbox raise it as ``ImageBuildError``."""
        return self._info.build_failure

    @property
    def workspace_id(self) -> str:
        """The workspace it belongs to: ``main`` or a ``ws-`` ID."""
        return self._info.workspace_id

    @property
    def region(self) -> tuple[str, ...] | None:
        """The regions it was asked to run in, any of which may host it:
        lowercase, sorted, without repeats. None for any region."""
        return self._info.region

    @property
    def cohort(self) -> str | None:
        """The cohort it was created in, or None."""
        return self._info.cohort

    @property
    def hardware_group(self) -> str | None:
        """The hardware group its cohort is bound to, as last read: an opaque
        name, the same for every sandbox of the cohort while the binding
        holds. None outside a cohort, and until Thunder has placed it."""
        return self._info.hardware_group

    @property
    def queued(self) -> bool:
        """Whether it is waiting in Thunder's queue for capacity, as last
        read."""
        return self._info.queued

    @property
    def filesystem(self) -> Filesystem:
        """Copies files in and out of the sandbox."""
        return self._filesystem

    @property
    def network(self) -> Network:
        """Reads and replaces the sandbox's outbound network policy, and
        opens tunnels and SSH credentials."""
        return self._network

    @property
    def info(self) -> SandboxInfo:
        """Everything the API reported about the sandbox when last read."""
        return self._info

    # ------------------------------------------------------------ processes

    @overload
    async def exec_async(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: Literal[True] = True,
    ) -> Process[str]: ...

    @overload
    async def exec_async(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: Literal[False],
    ) -> Process[bytes]: ...

    @overload
    async def exec_async(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: bool,
    ) -> Process[str] | Process[bytes]: ...

    @on_bridge
    async def exec_async(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: bool = True,
    ) -> Process[str] | Process[bytes]:
        """Awaitable form of ``exec``."""
        channel = await self._get_channel()
        if isinstance(workdir, str) and workdir:
            # Requests take absolute paths; the channel resolves a relative one.
            workdir = await channel.absolute(workdir)
        # Validated before anything is sent; the client picks the exec ID, so
        # a retried start finds the process it already started.
        request = ExecRequest(
            exec_id=new_job_id(),
            args=args,
            workdir=workdir,
            env={} if env is None else env,
            user=user,
            group=group,
            umask=umask,
            pty=pty,
            pty_rows=pty_rows,
            pty_cols=pty_cols,
            pty_term=pty_term,
            stdin=stdin,
            capture_stdout=capture_stdout,
            capture_stderr=capture_stderr,
            retain=retain,
            timeout_sec=timeout_sec,
            grace_period_sec=grace_period_sec,
        )
        handle = await channel.exec(request)
        return Process(handle, text=text)

    @overload
    def exec(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: Literal[True] = True,
    ) -> Process[str]: ...

    @overload
    def exec(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: Literal[False],
    ) -> Process[bytes]: ...

    @overload
    def exec(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: bool,
    ) -> Process[str] | Process[bytes]: ...

    def exec(
        self,
        *args: str,
        workdir: str | None = None,
        env: Mapping[str, str] | None = None,
        user: int | str | None = None,
        group: int | str | None = None,
        umask: int = DEFAULT_UMASK,
        pty: bool = False,
        pty_rows: int = DEFAULT_PTY_ROWS,
        pty_cols: int = DEFAULT_PTY_COLS,
        pty_term: str = DEFAULT_PTY_TERM,
        stdin: bool = False,
        capture_stdout: bool = True,
        capture_stderr: bool = True,
        retain: bool = False,
        timeout_sec: float | None = None,
        grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC,
        text: bool = True,
    ) -> Process[str] | Process[bytes]:
        """Run ``args`` as argv, with no shell, and return once it has started.

        - ``args[0]`` is the executable; a bare name is looked up in ``PATH``.
          To use a shell, run one: ``exec("sh", "-c", "...")``.
        - ``workdir``: the directory to start in. A relative path starts
          from ``/``, as transfer paths do. Default: the sandbox's working
          directory (``create``'s ``workdir``, else the image's WORKDIR, else
          ``/``).
        - ``env``: set on top of the sandbox's environment. Values are
          strings; to remove a variable, run the command through
          ``env -u NAME``.
        - ``user`` and ``group``: a name or an ID to run as. Default root.
          Privilege follows the uid alone, and ``sudo`` and setuid programs in
          the image still work.
        - ``umask``: the process's umask. Default ``0o022``.
        - ``pty``: run in a terminal. Its stdin is the terminal, stdout carries
          all output, and stderr is empty. Needs both streams captured and no
          ``retain``. It survives lost connections like any process.
        - ``pty_rows``, ``pty_cols``: the terminal's size, 1 to 65535; it can
          change later with ``Process.resize``. Default 24 by 80.
          ``pty_term``: ``TERM``, unless ``env`` sets it. Default
          ``xterm-256color``. All three apply only with ``pty``.
        - ``stdin``: give a process without a PTY a stdin to write to, through
          ``Process.stdin``. Without it, stdin is ``/dev/null``. Default False.
        - ``capture_stdout``, ``capture_stderr``: keep the stream to be read
          from ``Process.stdout`` and ``stderr``; otherwise it's discarded.
          Default: both kept. Stdin is never kept, so it can carry secrets.
          A sandbox created with SDK 1.0 or later keeps the newest 192 to
          256 MiB of each stream, on its own disk: reading further behind
          skips what it no longer has, with a warning logged, and
          ``Process.stdout.bytes_dropped`` (or ``stderr``) says how much. A
          long-running process whose output nobody reads is best started
          with neither kept.
        - ``retain``: keep the process's output after it has ended, until
          ``Process.cleanup``, so it can still be read through
          ``get_process``. Without a PTY only. Default False: the output is
          removed once the process has ended and every captured stream has
          been read to the end. On a sandbox created with SDK 1.0 or later
          that happens 4 minutes later, and output never read to the end is
          removed an hour after the process ended. On one from before SDK
          1.0 it happens at once, and output never read to the end is
          removed when the ``Process`` is garbage-collected after the process
          ended, while the SDK is still running.
        - ``timeout_sec``: once it has run this long, the process is
          terminated as by ``Process.terminate`` and ends ``TIMED_OUT``.
          Enforced in the sandbox, so it holds without a client. Default: no
          limit.
        - ``grace_period_sec``: on termination, SIGTERM goes to the process
          group, then SIGKILL once this has passed. Zero kills at once.
          Default 5.
        - ``text``: decode the output as UTF-8 into ``str``; otherwise
          ``bytes``. Default True.
        """
        return bridge().run(self.exec_async(
            *args,
            workdir=workdir,
            env=env,
            user=user,
            group=group,
            umask=umask,
            pty=pty,
            pty_rows=pty_rows,
            pty_cols=pty_cols,
            pty_term=pty_term,
            stdin=stdin,
            capture_stdout=capture_stdout,
            capture_stderr=capture_stderr,
            retain=retain,
            timeout_sec=timeout_sec,
            grace_period_sec=grace_period_sec,
            text=text,
        ))

    @overload
    async def get_process_async(
        self, process_id: str, *, text: Literal[True] = True
    ) -> Process[str]: ...

    @overload
    async def get_process_async(
        self, process_id: str, *, text: Literal[False]
    ) -> Process[bytes]: ...

    @overload
    async def get_process_async(
        self, process_id: str, *, text: bool
    ) -> Process[str] | Process[bytes]: ...

    @on_bridge
    async def get_process_async(
        self, process_id: str, *, text: bool = True
    ) -> Process[str] | Process[bytes]:
        """Awaitable form of ``get_process``."""
        _check_id(process_id, "process_id")
        if process_id == IMAGE_COMMAND_ID:
            # Read-only, with no stdin, terminate or cleanup: not a Process.
            raise InvalidRequestError("that ID is the image's command: use get_command()")
        handle = await (await self._get_channel()).attach(process_id)
        return Process(handle, text=text)

    @overload
    def get_process(self, process_id: str, *, text: Literal[True] = True) -> Process[str]: ...

    @overload
    def get_process(self, process_id: str, *, text: Literal[False]) -> Process[bytes]: ...

    @overload
    def get_process(self, process_id: str, *, text: bool) -> Process[str] | Process[bytes]: ...

    def get_process(
        self, process_id: str, *, text: bool = True
    ) -> Process[str] | Process[bytes]:
        """Reattach to a process by its ID, possibly from another client."""
        return bridge().run(self.get_process_async(process_id, text=text))

    @overload
    async def get_command_async(
        self, *, text: Literal[True] = True
    ) -> ImageCommand[str] | None: ...

    @overload
    async def get_command_async(
        self, *, text: Literal[False]
    ) -> ImageCommand[bytes] | None: ...

    @overload
    async def get_command_async(
        self, *, text: bool
    ) -> ImageCommand[str] | ImageCommand[bytes] | None: ...

    @on_bridge
    async def get_command_async(
        self, *, text: bool = True
    ) -> ImageCommand[str] | ImageCommand[bytes] | None:
        """Awaitable form of ``get_command``."""
        # Fixed at create, so the info already read says whether there is one,
        # except while the image builds: the command is worked out from the
        # image's configuration once it is built.
        if self.status == SandboxStatus.BUILDING:
            await self._wait_until_built()
        if self.status.terminal and self._info.ready_at is None:
            # A sandbox that failed or stopped before it was ever ready (its
            # build failed, or it was stopped while building) never ran a
            # command: say why, as the other calls do, rather than report an
            # image without one.
            self._raise_unless_ready()
        info = self._info
        if info.restart is None or not (info.entrypoint or info.cmd):
            return None
        channel = await self._get_channel()
        handle = await channel.attach(IMAGE_COMMAND_ID)
        return ImageCommand(
            handle,
            text=text,
            entrypoint=info.entrypoint,
            cmd=info.cmd,
            workdir=info.workdir or "/",
            restart=info.restart,
        )

    @overload
    def get_command(self, *, text: Literal[True] = True) -> ImageCommand[str] | None: ...

    @overload
    def get_command(self, *, text: Literal[False]) -> ImageCommand[bytes] | None: ...

    @overload
    def get_command(
        self, *, text: bool
    ) -> ImageCommand[str] | ImageCommand[bytes] | None: ...

    def get_command(
        self, *, text: bool = True
    ) -> ImageCommand[str] | ImageCommand[bytes] | None:
        """The image's command (ENTRYPOINT + CMD, as overridden at create):
        its output, state and last exit, read-only. None if the image has
        no command. See ``ImageCommand``."""
        return bridge().run(self.get_command_async(text=text))

    # ------------------------------------------------------------ internals

    async def _get_channel(self) -> ExecutionChannel:
        """The sandbox's channel, chosen once, when the sandbox is ready, and
        kept.

        A call on a sandbox this handle created, while it is still starting,
        is sent at once through the gRPC channel, whose gateway holds it
        until the sandbox can serve it (``_send_early``). Otherwise, a call
        made before the sandbox is ready first waits for its startup to end,
        and so does an early call the sandbox didn't serve: for up to
        ``CHANNEL_STARTUP_TIMEOUT_SECONDS``, plus the restore's budget for a
        sandbox this handle restored from a snapshot (the same as
        ``wait_until_ready``'s default): a queued sandbox has no scheduling
        timeout of its own. It raises ``SandboxTimeoutError`` if the sandbox
        is still starting then, and ``SandboxFailedError`` if it isn't ready
        (startup failed, or it has stopped). Neither chooses a channel, so a
        later call chooses again. Once ready, the channel is:

        - gRPC, through Thunder's gateways, for a sandbox the API reports
          reachable through them: every sandbox created with SDK 1.0 or later.
        - Of sandboxes from before SDK 1.0: SSH as root in its environment for
          a timing-sensitive one (SSH), SSH and ``docker exec`` into the
          container for one with an image (SSH-Docker), and SSH on the VM
          itself for one without (SSH-Host).
        """
        # A channel a startup wait kept is used only once the sandbox is
        # checked ready here, as any other.
        if self._channel is None or self._channel_kind is None:
            if self._channel_kind is None:
                if self._info.status is SandboxStatus.BUILDING:
                    # The build is Thunder's to bound, as in wait_until_ready.
                    await self._wait_until_built()
                if self._info.status is SandboxStatus.CREATED:
                    # A sandbox restored from a snapshot gets the restore's
                    # budget too.
                    timeout_sec = CHANNEL_STARTUP_TIMEOUT_SECONDS + self._restore_budget_sec
                    deadline = time.monotonic() + timeout_sec
                    early = self._send_early(deadline, timeout_sec)
                    if early is not None:
                        return early
                    if not await self._wait_for_startup_preparing(deadline):
                        raise _startup_timeout(self.id, timeout_sec)
                try:
                    self._raise_unless_ready()
                except Exception:
                    await self._close_connection()
                    raise
                self._early_channel_started()
                self._channel_kind = _channel_type(self._info)
            if self._channel is not None and type(self._channel) is not self._channel_kind:
                await self._close_connection()
            if self._channel is None:  # else the wait's prepared channel
                # A callable, so the channel sees the info a refresh replaces.
                self._channel = self._channel_kind(self._client, lambda: self._info)
        return self._channel

    def _send_early(self, deadline: float, timeout_sec: float) -> ExecutionChannel | None:
        """The gRPC channel, sending calls at once while the sandbox starts
        (``GRPCChannel.send_early``), for a sandbox this handle created; else
        None, and the call waits for the sandbox to start."""
        if not self._created_here or self._channel is not None:
            return None
        try:
            channel = _grpc_channel()(self._client, lambda: self._info)
        except Exception:  # noqa: BLE001 - the call waits for the sandbox to start instead
            return None

        def served() -> None:
            # The API reports the sandbox ready a moment later: read it then,
            # so ``status`` and ``info`` catch up. Nothing waits on it.
            if self._catching_up is None:
                self._catching_up = asyncio.ensure_future(self._catch_up(deadline))

        channel.send_early(lambda: self._until_started(deadline, timeout_sec), served)
        self._channel, self._channel_kind = channel, type(channel)
        return channel

    async def _until_started(self, deadline: float, timeout_sec: float) -> None:
        """For a call sent early that the sandbox didn't serve: wait for the
        sandbox to start, once for all such calls, and raise as a call on a
        sandbox still starting does if it didn't. Then calls are no longer
        sent early. A failed wait is made again by the next call."""
        if self._startup is None:
            self._startup = asyncio.ensure_future(self._wait_started(deadline, timeout_sec))
            # Retrieved even if every call waiting on it was cancelled.
            self._startup.add_done_callback(lambda done: done.cancelled() or done.exception())
        startup = self._startup
        try:
            await asyncio.shield(startup)
        except asyncio.CancelledError:
            if not startup.cancelled():
                raise  # this call was cancelled
            raise SandboxFailedError(f"sandbox {self.id} was stopped while it started") from None

    async def _wait_started(self, deadline: float, timeout_sec: float) -> None:
        try:
            if not await self._wait_for_startup(deadline):
                raise _startup_timeout(self.id, timeout_sec)
            self._raise_unless_ready()
            if _channel_type(self._info) is not _grpc_channel():
                # Ready, but reached over SSH (an API without gateways): the
                # call can't go on here, and the next one takes that channel.
                raise ConnectionError(
                    f"sandbox {self.id} is not reached through the gateways; call again"
                )
        except BaseException:
            # The next call chooses a channel again, from the sandbox's state,
            # unless one already has (SSH, for a sandbox reached over it).
            self._startup = None
            if self._channel_kind is _grpc_channel():
                self._channel_kind = None
            raise

    def _stopped_reads(self) -> None:
        """The sandbox stopped: a read of it still out could land after the
        stop's and report it live, so it is stopped too. Calls waiting on the
        startup fail as stopped."""
        for reading in (self._catching_up, self._startup):
            if reading is not None:
                reading.cancel()

    async def _catch_up(self, deadline: float) -> None:
        with suppress(Exception):
            await self._wait_for_startup(deadline)

    def _early_channel_started(self) -> None:
        """The sandbox was seen ready: a channel sending calls early stops,
        if the sandbox uses it. One reached over SSH instead (an API without
        gateways) has the next call choose its channel again, and an early
        call waiting for the start fail (see ``_wait_started``)."""
        channel = self._channel
        if channel is None or channel.name != "grpc" or not cast("GRPCChannel", channel).early:
            return
        if _channel_type(self._info) is type(channel):
            cast("GRPCChannel", channel).sandbox_ready()
        else:
            self._channel_kind = None

    def _raise_unless_ready(self) -> None:
        """``SandboxFailedError``, with the sandbox's failure, unless the
        sandbox is ready: after a startup wait, or before choosing a
        channel."""
        if self.status != SandboxStatus.READY:
            self._raise_if_build_failed()
            # Any other failure says why here.
            code, failure = self._info.failure_code, self._info.failure
            raise SandboxFailedError(
                f"sandbox {self.id} is not ready (status: {self.status.value})"
                + (f": [{code}] {failure}" if code and failure else f": {failure}" if failure else ""),
                code=code or None,
            )

    def _raise_if_build_failed(self) -> None:
        """``ImageBuildError`` if the sandbox failed because its image failed
        to build."""
        build_failure = self._info.build_failure
        if self.status == SandboxStatus.FAILED and build_failure is not None:
            summary = self._info.failure or f"the image build failed ({build_failure.code or 'unknown error'})"
            raise ImageBuildError(self.id, summary, build_failure, code=self._info.failure_code)

    async def _close_connection(self) -> None:
        # Dropped once closed, so a later call (on a stopped sandbox, or after
        # a stop that failed) gets a new channel and its answer, not a closed
        # connection's. The new one is of the same kind, kept in
        # _channel_kind: a sandbox that is no longer ready can't be chosen
        # for again.
        channel, self._channel = self._channel, None
        if channel is not None:
            await channel.close()

    async def _refresh_while_waiting(
        self, deadline: float | None, failing_since: float | None
    ) -> tuple[bool, float | None, float | None]:
        """Refresh once, riding out an outage up to ``OUTAGE_GRACE_SECONDS``:
        whether it worked, since when it has been failing, and the server's
        Retry-After hint."""
        try:
            await self.refresh_async()
        except (ConnectionError, RetryableError) as exc:
            now = time.monotonic()
            started = now if failing_since is None else failing_since
            if now - started >= OUTAGE_GRACE_SECONDS:
                raise
            if deadline is not None and now >= deadline:
                raise
            return False, started, exc.retry_after
        return True, None, None

    async def _wait_until_built(self) -> None:
        """Read the sandbox until the image it was started on is built.

        Thunder bounds the build (its upload window and the build's own
        deadline) and fails the sandbox when the build fails, so this has no
        deadline of its own; an API outage is ridden out as the other waits
        do."""
        failing_since: float | None = None
        delay = 1.0
        while True:
            refreshed, failing_since, retry_after = await self._refresh_while_waiting(
                None, failing_since
            )
            if refreshed and self.status != SandboxStatus.BUILDING:
                return
            await _sleep_until_next_poll(None, delay, retry_after)
            delay = min(5.0, delay * 2.0)

    async def _wait_for_startup_preparing(self, deadline: float | None) -> bool:
        """``_wait_for_startup``, preparing the gRPC channel meanwhile so the
        first call after it finds the gateways connected and, where the API
        issues it early, the token fetched (``GRPCChannel.prepare``); once
        the sandbox is ready, the token and a gateway are asked for at once
        (``GRPCChannel.sandbox_ready``). The
        channel is kept if the sandbox is ready and uses gRPC, and closed
        otherwise: when the wait fails, times out or is cancelled, or the
        sandbox stopped. Nothing prepared delays or fails the wait."""
        channel = self._prepare_channel()
        if channel is None:
            return await self._wait_for_startup(deadline)
        self._preparing_channel = True
        try:
            started = await self._wait_for_startup(deadline)
            if (
                self._channel is None
                and self.status is SandboxStatus.READY
                and _channel_type(self._info) is type(channel)
            ):
                channel.sandbox_ready()
                self._channel, channel = channel, None
            return started
        finally:
            self._preparing_channel = False
            if channel is not None:
                await channel.close()

    def _prepare_channel(self) -> GRPCChannel | None:
        """A gRPC channel preparing itself, for a startup wait about to begin,
        or None. Before it is ready, a sandbox doesn't say which channel it
        will use; every sandbox created with SDK 1.0 or later uses gRPC."""
        if (
            self._channel is not None
            or self._channel_kind is not None
            or self._preparing_channel
            or self.status is not SandboxStatus.CREATED
        ):
            return None
        try:
            channel = _grpc_channel()(self._client, lambda: self._info)
            channel.prepare()
        except Exception:  # noqa: BLE001 - preparing is never what fails a wait
            return None
        return channel

    async def _wait_for_startup(self, deadline: float | None) -> bool:
        """Read the sandbox until it has left ``created``.

        Uses the API's blocking wait, which answers the moment the sandbox is
        ready, and polls when the API predates it. Each wait request carries
        its own window and HTTP timeout, faults are retried with backoff
        within the outage grace, and ``deadline`` caps the whole. False when
        the deadline passes with the sandbox still starting.
        """

        def expired() -> bool:
            return deadline is not None and time.monotonic() >= deadline

        failing_since: float | None = None
        delay = 1.0
        use_wait_endpoint = True
        while True:
            try:
                await self._read_startup_state(deadline, use_wait_endpoint=use_wait_endpoint)
            except RateLimitError as exc:
                # The API is up and asking for fewer requests, which isn't an
                # outage. The blocking wait has a lower rate limit than a
                # plain read, and each wait holds its request open, so many
                # sandboxes waiting at once run out of it first: poll with
                # plain reads for the rest of this wait instead.
                use_wait_endpoint = False
                failing_since = None
                if expired():
                    return False
                await _sleep_until_next_poll(deadline, delay, exc.retry_after)
                delay = min(5.0, delay * 2.0)
            except _WaitWindowElapsedError:
                # A full server-side window passed with the sandbox still
                # starting: the wait's ordinary answer. Open the next window at
                # once, so readiness can't arrive unnoticed during a pause.
                failing_since = None
                delay = 1.0
                if expired():
                    return False
            except (ConnectionError, RetryableError) as exc:
                now = time.monotonic()
                failing_since = now if failing_since is None else failing_since
                if now - failing_since >= OUTAGE_GRACE_SECONDS:
                    raise
                if deadline is not None and now >= deadline:
                    raise
                await _sleep_until_next_poll(deadline, delay, exc.retry_after)
                delay = min(5.0, delay * 2.0)
            else:
                failing_since = None
                if self.status not in (SandboxStatus.CREATED, SandboxStatus.BUILDING):
                    return True
                if expired():
                    return False
                # Only a poll answers while it is still starting, so pace the
                # next one. The sleep stops at the deadline and one last read
                # follows, so readiness during the pause is still seen.
                await _sleep_until_next_poll(deadline, delay)
                delay = min(5.0, delay * 2.0)

    async def _read_startup_state(
        self, deadline: float | None, *, use_wait_endpoint: bool = True
    ) -> None:
        """Refresh once, holding the request open server-side where the API
        allows and ``use_wait_endpoint``. Raises ``_WaitWindowElapsedError``
        if it is still starting when the window ends."""
        client = self._client
        if not use_wait_endpoint or not client._wait_endpoint_available:
            await self.refresh_async()
            return
        window = _wait_window(deadline)
        try:
            response = await client._request(
                "GET",
                f"/sandboxes/{_path_segment(self.id)}/wait",
                query={"timeout_seconds": window},
                timeout=window + WAIT_REPLY_GRACE_SECONDS,
            )
        except NotFoundError:
            # An API without the endpoint answers 404, as for a missing
            # sandbox. A plain read settles which: it raises the same error if
            # the sandbox is gone, and otherwise is the fallback's first poll.
            await self.refresh_async()
            client._wait_endpoint_available = False
            return
        self._info = _info_from_response(response)

    async def _update_network_policy_async(
        self,
        *,
        block_network: bool,
        outbound_cidr_allowlist: Sequence[str] | None,
        outbound_domain_allowlist: Sequence[str] | None,
        timeout_sec: float | None,
    ) -> None:
        """``Network.update_policy``'s body, which reads and replaces the
        sandbox's state."""
        _validate_network_policy_options(
            block_network=block_network,
            outbound_cidr_allowlist=outbound_cidr_allowlist,
            outbound_domain_allowlist=outbound_domain_allowlist,
        )
        check_seconds(timeout_sec, "timeout_sec")
        internet_access, cidrs, domains = _network_policy_request(
            block_network, outbound_cidr_allowlist, outbound_domain_allowlist
        )
        request: dict[str, object] = {
            "network_policy": {
                "internet_access": internet_access,
                "cidr_allowlist": cidrs,
                "domain_allowlist": domains,
            }
        }
        try:
            await asyncio.wait_for(self._apply_network_policy(request), timeout=timeout_sec)
        except asyncio.TimeoutError as exc:
            raise SandboxTimeoutError(
                f"network policy update for sandbox {self.id} did not complete within "
                f"{timeout_sec} seconds; an accepted update may still be applied"
            ) from exc

    async def _apply_network_policy(self, request: dict[str, object]) -> None:
        # Concurrent updates don't conflict: the API applies them in turn, and
        # the later one supersedes this one (seen while waiting, below). A 409
        # here is final: sandbox_not_ready, or sandbox_update_conflict when the
        # policy's generation can't advance any further. Neither clears by
        # sending the update again.
        response = await self._client._request(
            "PATCH", f"/sandboxes/{_path_segment(self.id)}/network-policy", request
        )
        policy = response.get("network_policy")
        if not isinstance(policy, dict) or not policy.get("internet_access"):
            raise SandboxFailedError("Thunder did not return the accepted sandbox network policy")
        accepted = _network_policy_from_response(policy)
        generation = _network_policy_generation(response.get("generation"))
        if generation is None:
            # An API that doesn't number policies: accepted is all it reports.
            self._info = replace(
                self._info,
                network_policy=accepted,
                _network_policy_generation=None,
                _desired_network_policy_generation=None,
            )
        else:
            await self._wait_for_network_policy(accepted, generation)
        await (await self._get_channel()).after_network_policy_change()

    async def _wait_for_network_policy(self, policy: NetworkPolicy, generation: int) -> None:
        """Poll until the API reports ``generation`` enforced, as ``policy``."""
        failing_since: float | None = None
        delay = 1.0
        while True:
            try:
                response = await self._client._request(
                    "GET", f"/sandboxes/{_path_segment(self.id)}"
                )
            except (ConnectionError, RetryableError) as exc:
                now = time.monotonic()
                failing_since = now if failing_since is None else failing_since
                if now - failing_since >= OUTAGE_GRACE_SECONDS:
                    raise
                await _sleep_until_next_poll(None, delay, exc.retry_after)
                delay = min(5.0, delay * 2.0)
                continue
            failing_since = None
            delay = 1.0
            if response.get("id") != self.id:
                raise ConnectionError("Thunder returned a different sandbox during policy enforcement")
            self._info = _info_from_response(response)
            if self.status.terminal:
                self._raise_if_build_failed()
                raise SandboxFailedError(
                    f"sandbox {self.id} stopped before policy enforcement was confirmed "
                    f"(status: {self.status.value}): "
                    f"{self._info.failure or 'sandbox is no longer running'}"
                )
            desired = self._info._desired_network_policy_generation
            enforced = self._info._network_policy_generation
            if any(value is not None and value > generation for value in (desired, enforced)):
                raise ConflictError(
                    f"network policy generation {generation} was superseded",
                    code="sandbox_update_conflict",
                )
            if desired == enforced == generation and self.status == SandboxStatus.READY:
                if self._info.network_policy != policy:
                    raise ConflictError(
                        "enforced network policy differs from the accepted policy",
                        code="sandbox_update_conflict",
                    )
                return
            await _sleep_until_next_poll(None, delay)


# ---------------------------------------------------------------- the API

# How long a failing request to the API is retried before its error is raised.
OUTAGE_GRACE_SECONDS = 30.0
# The API refuses a readiness wait held open longer than this per request.
WAIT_WINDOW_MAX_SECONDS = 30.0
# How much longer than its window one wait request may take to answer before
# the client gives up on it, covering transit and a server that has stalled.
WAIT_REPLY_GRACE_SECONDS = 15.0
# How long create retries a start the API answers while the image it needs is
# still being prepared: as long as an image build may take.
START_PREPARING_TIMEOUT_SEC = 7200.0
_START_PREPARING_CODES = frozenset({
    "sandbox_image_preparing",
    "sandbox_default_vm_image_preparing",
})
# Starts the API turns away before it records anything, so sending the same
# request again can't create a second sandbox: a burst of creates contending
# for the organization's quota, or a check the API couldn't make just then.
# Retried for this long from the first. (Not sandbox_scheduler_unavailable,
# which comes after the sandbox is recorded, nor sandbox_capacity_unavailable,
# which ``queue`` is for.)
START_REFUSED_RETRY_SECONDS = 60.0
_START_NOT_RECORDED_CODES = frozenset({
    "sandbox_create_contended",
    "quota_unavailable",
    "sandbox_billing_unavailable",
    "sandbox_access_unavailable",
    "sandbox_control_plane_unavailable",
})
# How long a create that failed after its start waits for the sandbox to
# start, so that it can be stopped: the API stops a sandbox that is still
# starting only once it has started, unless it was queued.
CREATE_CLEANUP_TIMEOUT_SECONDS = 300.0
# How long a call to a timing-sensitive sandbox that is still starting waits
# for it to become ready before choosing its channel.
CHANNEL_STARTUP_TIMEOUT_SECONDS = 300.0
# The longest lifetime the API accepts, in seconds (about 136 years).
MAX_TIMEOUT_SEC = 0xFFFFFFFF
# GPUs a sandbox can have, for any GPU type.
GPU_COUNTS = (1, 2, 4, 8)


def _validate_create(
    *,
    image: Image | None,
    entrypoint: Sequence[str] | None,
    cmd: Sequence[str] | None,
    workdir: str | None,
    restart: RestartPolicy,
    name: str | None,
    env: Mapping[str, str] | None,
    timeout_sec: int | None,
    cpu: int,
    memory_gib: int,
    storage_gib: int,
    gpu_type: GPUType,
    gpu_count: int,
    timing_sensitive: bool,
    queue: bool,
    region: str | Sequence[str] | None,
    cohort: str | None,
    block_network: bool,
    outbound_cidr_allowlist: Sequence[str] | None,
    outbound_domain_allowlist: Sequence[str] | None,
) -> RestartPolicy:
    """Refuse what the API would refuse, before an image is built for it.
    Returns ``restart`` as a ``RestartPolicy``."""
    if image is not None and not isinstance(image, Image):
        raise InvalidRequestError("image must be an Image, from Image.from_*()")
    for label, arguments in (("entrypoint", entrypoint), ("cmd", cmd)):
        if arguments is None:
            continue
        if isinstance(arguments, (str, bytes)) or not all(
            isinstance(argument, str) for argument in arguments
        ):
            raise InvalidRequestError(f"{label} must be a list of strings")
        if any("\0" in argument for argument in arguments):
            raise InvalidRequestError(f"{label} arguments cannot contain NUL")
    if workdir is not None and (
        not isinstance(workdir, str)
        or not workdir.startswith("/")
        or any(character in workdir for character in "\0\n")
    ):
        raise InvalidRequestError("workdir must be an absolute path")
    try:
        restart = RestartPolicy(restart)
    except ValueError:
        raise InvalidRequestError(
            "restart must be a RestartPolicy: NO, TO_EXIT or ALWAYS"
        ) from None
    if name is not None:
        _validate_name(name)
    if env is not None:
        for key, value in env.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise InvalidRequestError("env names and values must be strings")
    if timeout_sec is not None and (
        isinstance(timeout_sec, bool)
        or not isinstance(timeout_sec, int)
        or not 1 <= timeout_sec <= MAX_TIMEOUT_SEC
    ):
        # 0 isn't "stop at once": the API enforces no lifetime at all for it.
        raise InvalidRequestError(
            f"timeout_sec must be whole seconds from 1 to {MAX_TIMEOUT_SEC}, or None for no limit"
        )
    for label, amount in (("cpu", cpu), ("memory_gib", memory_gib), ("storage_gib", storage_gib)):
        if isinstance(amount, bool) or not isinstance(amount, int) or amount < 1:
            raise InvalidRequestError(f"{label} must be a whole number, at least 1")
    if not isinstance(gpu_type, GPUType) or gpu_type is GPUType.UNKNOWN:
        raise InvalidRequestError("gpu_type must be a GPUType: NONE, A6000, L40, A100, A100XL or H100")
    if isinstance(gpu_count, bool) or not isinstance(gpu_count, int):
        raise InvalidRequestError("gpu_count must be a whole number")
    if gpu_type is GPUType.NONE and gpu_count != 0:
        raise InvalidRequestError("a CPU-only sandbox (GPUType.NONE) needs gpu_count=0")
    if gpu_type is not GPUType.NONE and gpu_count not in GPU_COUNTS:
        raise InvalidRequestError(f"gpu_type {gpu_type.value} needs gpu_count of 1, 2, 4 or 8")
    for label, flag in (
        ("timing_sensitive", timing_sensitive), ("queue", queue), ("block_network", block_network)
    ):
        if not isinstance(flag, bool):
            raise InvalidRequestError(f"{label} must be a boolean")
    if timing_sensitive and image is None:
        raise InvalidRequestError("timing_sensitive requires an image")
    if region is not None:
        regions = [region] if isinstance(region, str) else region
        if (
            isinstance(regions, bytes)
            or not isinstance(regions, Sequence)
            or not regions
            or not all(isinstance(one, str) for one in regions)
        ):
            # Only the type: the API decides which regions exist and have
            # capacity.
            raise InvalidRequestError(
                f"region must be a region name or a non-empty list of them, not {region!r}"
            )
    if cohort is not None and (not isinstance(cohort, str) or not _COHORT.fullmatch(cohort)):
        raise InvalidRequestError(
            "cohort must be 1 to 63 letters, digits, '.', '_' or '-', starting "
            f"and ending with a letter or digit, not {cohort!r}"
        )
    _validate_network_policy_options(
        block_network=block_network,
        outbound_cidr_allowlist=outbound_cidr_allowlist,
        outbound_domain_allowlist=outbound_domain_allowlist,
    )
    return restart


_COHORT = re.compile(r"[A-Za-z0-9]([A-Za-z0-9._-]{0,61}[A-Za-z0-9])?")


def _regions(value: object) -> tuple[str, ...] | None:
    """The API's ``region``: a list, or one name from an API before lists."""
    names = [value] if isinstance(value, str) else value if isinstance(value, list) else []
    regions = tuple(str(name) for name in names if name)
    return regions or None


def _command_fields(
    entrypoint: Sequence[str] | None,
    cmd: Sequence[str] | None,
    workdir: str | None,
    restart: RestartPolicy,
) -> dict[str, object]:
    """The start request's image command overrides, as given: an omitted
    ``entrypoint``, ``cmd`` or ``workdir`` keeps the image's value, an empty
    list clears it. The API merges them as ``docker run`` does."""
    fields: dict[str, object] = {"restart": restart.value}
    if entrypoint is not None:
        fields["entrypoint"] = list(entrypoint)
    if cmd is not None:
        fields["cmd"] = list(cmd)
    if workdir is not None:
        fields["workdir"] = workdir
    return fields


def _validate_network_policy_options(
    *,
    block_network: bool,
    outbound_cidr_allowlist: Sequence[str] | None,
    outbound_domain_allowlist: Sequence[str] | None,
) -> None:
    if block_network and (
        outbound_cidr_allowlist is not None or outbound_domain_allowlist is not None
    ):
        raise InvalidRequestError("network allowlists cannot be combined with block_network")
    for label, allowlist in (
        ("outbound_cidr_allowlist", outbound_cidr_allowlist),
        ("outbound_domain_allowlist", outbound_domain_allowlist),
    ):
        if allowlist is not None and (
            isinstance(allowlist, str) or not all(isinstance(entry, str) for entry in allowlist)
        ):
            raise InvalidRequestError(f"{label} must be a list of strings")
    for entry in outbound_cidr_allowlist or ():
        _validate_cidr(entry)
    for entry in outbound_domain_allowlist or ():
        _validate_domain(entry)


def _validate_cidr(entry: str) -> None:
    """An IPv4 CIDR as the API reads one: an address and a prefix length,
    with surrounding spaces ignored and host bits allowed (the API masks
    them). IPv6 isn't supported."""
    text = entry.strip()
    _, _, length = text.partition("/")
    try:
        # A prefix length in plain decimal: not a netmask, which Python takes
        # and the API doesn't, nor with a leading zero; and no zone.
        if (
            not length.isascii() or not length.isdigit()
            or (len(length) > 1 and length.startswith("0"))
            or "%" in text
        ):
            raise ValueError
        ipaddress.IPv4Network(text, strict=False)
    except ValueError:
        raise InvalidRequestError(
            f"invalid outbound_cidr_allowlist entry {entry!r}: expected an IPv4 CIDR such as 10.0.0.0/8"
        ) from None


def _validate_domain(entry: str) -> None:
    """A domain as the API reads one: ``*``, a name, or ``*.`` and a name;
    case, surrounding spaces and one trailing dot ignored. A name is labels
    of 1 to 63 bytes, at most 253 bytes in all."""
    value = entry.strip()
    if value.endswith("."):
        value = value[:-1]
    if value == "*":
        return
    if value.startswith("*."):
        value = value[2:]
    labels = value.split(".")
    if (
        not value
        or "*" in value
        or len(value.encode("utf-8")) > 253
        or any(not 1 <= len(label.encode("utf-8")) <= 63 for label in labels)
    ):
        raise InvalidRequestError(
            f"invalid outbound_domain_allowlist entry {entry!r}: expected example.com, "
            "*.example.com or *"
        )


def _validate_name(name: object) -> None:
    """A sandbox name as the API accepts one: a printable label."""
    if not isinstance(name, str) or not name:
        raise InvalidRequestError("name must be a non-empty string or None")
    if name != name.strip():
        raise InvalidRequestError("name cannot begin or end with whitespace")
    if "/" in name:
        raise InvalidRequestError("name cannot contain '/'")
    if name in (".", ".."):
        raise InvalidRequestError("name cannot be '.' or '..'")
    if name.startswith("__") and name.endswith("__"):
        raise InvalidRequestError("name cannot both begin and end with '__'")
    if not name.isprintable():
        raise InvalidRequestError("name cannot contain control characters")


def _network_policy_request(
    block_network: bool,
    outbound_cidr_allowlist: Sequence[str] | None,
    outbound_domain_allowlist: Sequence[str] | None,
) -> tuple[str, list[str], list[str]]:
    if block_network:
        return "closed", [], []
    if outbound_cidr_allowlist is None and outbound_domain_allowlist is None:
        return "open", [], []
    # Naming one allowlist restricts egress to it. Leaving the other open would
    # silently undo the restriction the caller asked for.
    return (
        "restricted",
        list(outbound_cidr_allowlist or ()),
        list(outbound_domain_allowlist or ()),
    )


def _started_sandbox(client: Client, sandbox_id: str, response: dict[str, Any]) -> Sandbox | None:
    """The sandbox as the start's answer describes it, where the API answers
    with the sandbox as a read would return it; None where it doesn't, and
    the sandbox is read back instead."""
    described = response.get("sandbox")
    if not isinstance(described, dict) or described.get("id") != sandbox_id:
        return None
    try:
        info = _info_from_response(described)
    except (ThunderError, ValueError, TypeError, KeyError):
        # One this SDK can't read (a status it doesn't know, say) is read
        # back instead, so the read raises what it would have.
        return None
    return Sandbox(client, info)


async def _start_sandbox(client: Client, request: dict[str, object]) -> dict[str, Any]:
    """POST the start, retrying what the API refused before recording
    anything: while the image it needs is still being prepared (the same
    request succeeds once it is ready), and the brief refusals in
    ``_START_NOT_RECORDED_CODES``. Nothing else is retried: a start is not
    idempotent."""
    preparing_deadline = time.monotonic() + START_PREPARING_TIMEOUT_SEC
    preparing_delay = 2.0
    refused_deadline: float | None = None
    refused_delay = 1.0
    while True:
        try:
            return await client._request("POST", "/sandboxes/start", request)
        except ServiceUnavailableError as exc:
            if exc.code in _START_PREPARING_CODES:
                if time.monotonic() >= preparing_deadline:
                    raise
                await _sleep_until_next_poll(preparing_deadline, preparing_delay, exc.retry_after)
                preparing_delay = min(15.0, preparing_delay * 2.0)
            elif exc.code in _START_NOT_RECORDED_CODES:
                if refused_deadline is None:
                    refused_deadline = time.monotonic() + START_REFUSED_RETRY_SECONDS
                elif time.monotonic() >= refused_deadline:
                    raise
                await _sleep_until_next_poll(refused_deadline, refused_delay, exc.retry_after)
                refused_delay = min(5.0, refused_delay * 2.0)
            else:
                raise


async def _stop_sandbox(client: Client, sandbox_id: str, *, deadline: float | None) -> None:
    failing_since: float | None = None
    delay = 1.0
    while True:
        try:
            await client._request("POST", f"/sandboxes/{_path_segment(sandbox_id)}/stop")
            return
        except (ConnectionError, RetryableError) as exc:
            now = time.monotonic()
            failing_since = now if failing_since is None else failing_since
            if now - failing_since >= OUTAGE_GRACE_SECONDS:
                raise
            if deadline is not None and now >= deadline:
                raise
            await _sleep_until_next_poll(deadline, delay, exc.retry_after)
            delay = min(5.0, delay * 2.0)


async def _stop_unwanted_sandbox(client: Client, sandbox_id: str) -> None:
    """Stop a sandbox that ``create`` started but won't return.

    The API refuses to stop a sandbox still starting (409
    ``sandbox_not_ready``) unless it was queued, so wait, within
    ``CREATE_CLEANUP_TIMEOUT_SECONDS``, for it to leave ``created`` (or
    ``building``) and stop it then. Otherwise it would run until its
    lifetime ends, or forever without one."""
    deadline = time.monotonic() + CREATE_CLEANUP_TIMEOUT_SECONDS
    delay = 1.0
    while True:
        try:
            await _stop_sandbox(client, sandbox_id, deadline=deadline)
            return
        except ConflictError as exc:
            if exc.code != "sandbox_not_ready":
                raise
        # Starting: read it (not the stop route, whose limit is shared with
        # every create) until it has started or ended.
        while True:
            if time.monotonic() >= deadline:
                raise SandboxTimeoutError(
                    f"sandbox {sandbox_id} did not start within "
                    f"{CREATE_CLEANUP_TIMEOUT_SECONDS:g} seconds, so it couldn't be stopped"
                )
            await _sleep_until_next_poll(deadline, delay)
            delay = min(5.0, delay * 2.0)
            try:
                response = await client._request(
                    "GET", f"/sandboxes/{_path_segment(sandbox_id)}"
                )
            except (ConnectionError, RetryableError):
                continue
            status = SandboxStatus(str(response.get("status", "created")))
            if status.terminal:
                return
            if status not in (SandboxStatus.CREATED, SandboxStatus.BUILDING):
                break


# How a channel is made: from the client and the sandbox's current info.
_ChannelType = Callable[[Client, Callable[[], SandboxInfo]], ExecutionChannel]


def _channel_type(info: SandboxInfo) -> _ChannelType:
    """The channel ``_get_channel`` uses for a ready sandbox described by
    ``info``."""
    if info._gateway_enabled:
        return _grpc_channel()
    if info.timing_sensitive:
        return SSHChannel
    if info.image_id:
        return SSHDockerChannel
    return SSHHostChannel


def _startup_timeout(sandbox_id: str, timeout_sec: float) -> SandboxTimeoutError:
    return SandboxTimeoutError(
        f"sandbox {sandbox_id} did not become ready within {timeout_sec:g} "
        "seconds; to wait longer, call wait_until_ready with a longer "
        "timeout_sec (or None) first"
    )


def _grpc_channel() -> type[GRPCChannel]:
    # Imported here: gRPC takes a while to load, and only these use it.
    from .channels.grpc_channel import GRPCChannel

    return GRPCChannel


def _restore_budget_sec(storage_gib: int) -> float:
    """How much longer the SDK waits for a sandbox restored from a snapshot to
    start: ten minutes plus six seconds per GiB of storage."""
    return 600.0 + 6.0 * max(storage_gib, 0)


def _exit_code(status: SandboxStatus) -> int | None:
    """``poll`` and ``wait``'s answer: 0 finished, 1 failed, None while live."""
    if status == SandboxStatus.FINISHED:
        return 0
    if status == SandboxStatus.FAILED:
        return 1
    return None


async def _list_infos(
    client: Client, *, status: str | SandboxStatus, workspace: str | None
) -> AsyncIterator[SandboxInfo]:
    """Every sandbox of one workspace with ``status``, page by page."""
    wanted = status.value if isinstance(status, SandboxStatus) else str(status)
    workspace_id = await client._resolve_workspace(workspace)
    scope = workspace_scope(workspace_id)
    page_token = ""
    while True:
        response = await client._request(
            "GET",
            "/sandboxes",
            query={"limit": 100, "status": wanted, "page_token": page_token, **scope},
        )
        for item in response.get("sandboxes") or []:
            if isinstance(item, dict):
                yield _info_from_response(item)
        page_token = str(response.get("next_page_token") or "")
        if not page_token:
            return


def _wait_window(deadline: float | None) -> float:
    """Seconds to ask the API to hold one readiness wait open: its maximum,
    or less when the client's deadline is nearer. Rounded to the millisecond
    for a plain query string, and never zero, which the API refuses: a
    deadline just passed is the caller's to report."""
    window = WAIT_WINDOW_MAX_SECONDS
    if deadline is not None:
        window = min(window, deadline - time.monotonic())
    return max(0.001, round(window, 3))


async def _sleep_until_next_poll(
    deadline: float | None, delay: float, retry_after: float | None = None
) -> None:
    delay = max(delay, retry_after or 0.0)
    delay += random.uniform(0.0, min(delay * 0.2, 1.0))
    if deadline is not None:
        delay = max(0.0, min(delay, deadline - time.monotonic()))
    await asyncio.sleep(delay)


def _path_segment(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise InvalidRequestError("sandbox ID must be a non-empty string")
    return quote(value, safe="")


@overload
def _datetime(value: object, optional: Literal[False] = False) -> datetime: ...


@overload
def _datetime(value: object, optional: Literal[True]) -> datetime | None: ...


def _datetime(value: object, optional: bool = False) -> datetime | None:
    if value in (None, ""):
        return None if optional else datetime.fromtimestamp(0).astimezone()
    return parse_time(str(value))


def _info_from_response(response: dict[str, Any]) -> SandboxInfo:
    sandbox_id = str(response.get("id", ""))
    if not sandbox_id:
        raise SandboxFailedError("Thunder did not return a sandbox ID")
    spec_value = response.get("spec")
    spec: dict[str, Any] = spec_value if isinstance(spec_value, dict) else {}
    gpu_type = GPUType(str(spec["gpu_type"])) if spec.get("gpu_type") else None
    if gpu_type is GPUType.NONE:
        gpu_type = None
    workspace_id = str(response.get("workspace_id") or MAIN_WORKSPACE_ID)
    return SandboxInfo(
        id=sandbox_id,
        name=str(response.get("name", "")),
        status=SandboxStatus(str(response.get("status", "created"))),
        resources=Resources(
            cpu=int(str(spec.get("cpu_count", 0))),
            memory_gib=int(str(spec.get("memory_gib", 0))),
            storage_gib=int(str(spec.get("storage_gib", 0))),
            gpu_type=gpu_type,
            gpu_count=int(str(spec.get("gpu_count", 0))),
        ),
        network_policy=_network_policy_from_response(response.get("network_policy")),
        _network_policy_generation=_network_policy_generation(
            response.get("network_policy_generation")
        ),
        _desired_network_policy_generation=_network_policy_generation(
            response.get("desired_network_policy_generation")
        ),
        queued=response.get("queued") is True,
        region=_regions(response.get("region")),
        cohort=str(response["cohort"]) if response.get("cohort") else None,
        hardware_group=(
            str(response["hardware_group"]) if response.get("hardware_group") else None
        ),
        workspace_id=workspace_id,
        created_at=_datetime(response.get("created_at")),
        expires_at=_datetime(response.get("expires_at"), optional=True),
        failure_code=str(response["failure_code"]) if response.get("failure_code") else None,
        failure=str(response["failure"]) if response.get("failure") else None,
        image_id=str(response["image_id"]) if response.get("image_id") else None,
        stopped_at=_datetime(response.get("stopped_at"), optional=True),
        ready_at=_datetime(response.get("ready_at"), optional=True),
        timing_sensitive=response.get("timing_sensitive") is True,
        entrypoint=_string_tuple(response.get("entrypoint")),
        cmd=_string_tuple(response.get("cmd")),
        workdir=str(response["workdir"]) if response.get("workdir") else None,
        restart=_restart_policy(response.get("restart")),
        build_failure=_build_failure(response.get("build_failure")),
        _gateway_enabled=response.get("gatewayEnabled") is True,
        _ssh=_ssh_from_response(sandbox_id, response.get("ssh")),
    )


def _build_failure(value: object) -> BuildFailure | None:
    """Why the sandbox's image failed to build, or None. Read tolerantly: a
    field that is missing or of the wrong type reads as empty, and an API
    without ``build_failure`` (or one that sends something else) reads as
    None, so a failed sandbox is still reported, as a plain failure. A
    missing or unrecognized cause reads as ``"unknown"``: without evidence
    the image is neither blamed nor cleared."""
    if not isinstance(value, dict):
        return None

    def text(key: str) -> str:
        field_value = value.get(key)
        return field_value if isinstance(field_value, str) else ""

    exit_code = value.get("exit_code")
    cause = text("cause")
    return BuildFailure(
        cause=cause if cause in ("user", "platform") else "unknown",
        code=text("code"),
        step=text("step"),
        exit_code=exit_code if isinstance(exit_code, int) and not isinstance(exit_code, bool) else None,
        log=text("log"),
        image_id=text("image_id"),
        error=text("error"),
    )


def _restart_policy(value: object) -> RestartPolicy | None:
    """The recorded command's restart policy, None for no recorded command.
    A policy this SDK doesn't know reads as no command, so a newer API never
    breaks reading a sandbox."""
    if not value:
        return None
    try:
        return RestartPolicy(str(value))
    except ValueError:
        return None


def _ssh_from_response(sandbox_id: str, value: object) -> _SSHEndpoint | None:
    """Where the sandbox's SSH server is, for the SSH channels; and its host
    key, remembered for them to check."""
    if not isinstance(value, dict) or not value.get("host"):
        return None
    proxy_jump = None
    proxy = value.get("proxy_jump")
    if proxy is not None:
        try:
            if not isinstance(proxy, dict):
                raise ValueError("expected an object")
            host, user, host_key = (proxy[key] for key in ("host", "user", "host_key"))
            port = int(proxy["port"])
            if any(
                not isinstance(item, str) or not item or any(c.isspace() for c in item)
                or item.startswith("-")
                for item in (host, user)
            ):
                raise ValueError("invalid jump host or user")
            if not 1 <= port <= 65535 or not isinstance(host_key, str):
                raise ValueError("invalid jump port or host key")
            key = asyncssh.import_public_key(host_key)
            proxy_jump = _SSHJump(
                host, port, user, key.export_public_key().decode("ascii").strip()
            )
        except (KeyError, TypeError, ValueError, asyncssh.Error) as exc:
            raise SandboxFailedError("Thunder returned invalid connection details") from exc
    connection = _SSHEndpoint(
        host=str(value["host"]),
        port=int(value.get("port", 22)),
        user=str(value.get("user", "ubuntu")),
        jump=proxy_jump,
    )
    host_key = value.get("host_key")
    if host_key:
        _remember_host_key(sandbox_id, str(host_key))
    return connection


def _string_tuple(value: object) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)):
        return ()
    return tuple(str(item) for item in value)


def _network_policy_generation(value: object) -> int | None:
    if value is None:
        return None
    if type(value) is not int or not 0 <= value <= 0xFFFFFFFF:
        raise ConnectionError("Thunder returned an invalid network policy generation")
    return value


def _network_policy_from_response(value: object) -> NetworkPolicy:
    policy: dict[str, Any] = value if isinstance(value, dict) else {}
    return NetworkPolicy(
        internet_access=InternetAccess(policy.get("internet_access", "closed")),
        outbound_cidr_allowlist=_string_tuple(policy.get("cidr_allowlist")),
        outbound_domain_allowlist=_string_tuple(policy.get("domain_allowlist")),
    )
