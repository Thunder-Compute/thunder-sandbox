"""Value types exposed by the Thunder sandbox client."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from pathlib import Path


class SandboxStatus(str, Enum):
    CREATED = "created"
    # Created and waiting for the image it was started on to build; it is
    # queued for capacity and boots once the image is ready.
    BUILDING = "building"
    READY = "ready"
    FINISHED = "finished"
    FAILED = "failed"
    UNKNOWN = "unknown"

    @classmethod
    def _missing_(cls, value: object) -> "SandboxStatus":
        # A status this client does not know is reported as UNKNOWN rather than
        # raising: a newer API must not break an older client mid-call.
        return cls.UNKNOWN

    @property
    def live(self) -> bool:
        """Whether the sandbox still exists and holds its name."""
        return self in (SandboxStatus.CREATED, SandboxStatus.BUILDING, SandboxStatus.READY)

    @property
    def terminal(self) -> bool:
        return self in (SandboxStatus.FINISHED, SandboxStatus.FAILED)


class RestartPolicy(str, Enum):
    """Whether the image's command runs again after it ends.

    The sandbox stays up after the command exits, whichever the policy.
    """

    #: Run at most once: not again after it exits or is interrupted, nor
    #: after the sandbox restarts.
    NO = "no"
    #: Run to completion: again after a run is interrupted or killed by a
    #: signal (the sandbox restarting, the OOM killer), until one exits on
    #: its own, whatever its code, or fails to start; then not again. Reruns
    #: wait as for ``ALWAYS``.
    TO_EXIT = "to_exit"
    #: Run again after every exit or interruption, and after the sandbox
    #: restarts. Reruns wait 1 second, doubling to 60, and the wait starts
    #: over after a run that lasted a minute. The command never ends, so
    #: waiting for it, or reading its output to the end, doesn't return.
    ALWAYS = "always"


class GPUType(str, Enum):
    NONE = "none"
    A6000 = "A6000"
    L40 = "L40"
    A100 = "A100"       # NVIDIA A100 40 GiB
    A100XL = "A100XL"   # NVIDIA A100 80 GiB
    H100 = "H100"
    UNKNOWN = "unknown"

    @classmethod
    def _missing_(cls, value: object) -> "GPUType | None":
        if not isinstance(value, str):
            return None
        wanted = value.strip().upper()
        for member in cls:
            if member.value.upper() == wanted:
                return member
        return cls.UNKNOWN


@dataclass(frozen=True)
class Pricing:
    """USD per resource-hour: per vCPU, per GiB of storage, per GiB of memory,
    and per GPU of each type; and the multipliers that scale a sandbox's
    whole rate. ``timing_sensitive_multiplier`` applies to a timing-sensitive
    sandbox, and ``eight_gpu_multiplier`` to one with 8 GPUs. ``broad_region_multiplier`` applies to a sandbox whose regions
    include a broad one (see ``Client.get_regions``), and
    ``narrow_region_multiplier`` to one whose regions are all narrow. A
    sandbox with no region has no region multiplier. A multiplier the API
    doesn't publish is 1."""

    vcpu: float
    storage_gib: float
    memory_gib: float
    gpu: dict[GPUType, float]
    timing_sensitive_multiplier: float = 1.0
    eight_gpu_multiplier: float = 1.0
    broad_region_multiplier: float = 1.0
    narrow_region_multiplier: float = 1.0


@dataclass(frozen=True)
class Regions:
    """The regions a sandbox can ask for now, each with capacity: the broad
    regions (``na``, ``eu``), and the narrow ones, areas and countries. They
    change as capacity does."""

    broad: tuple[str, ...]
    narrow_area: tuple[str, ...]
    narrow_country: tuple[str, ...]


@dataclass(frozen=True)
class Resources:
    """What a sandbox has: whole vCPUs, GiB of memory and of storage, and GPUs."""

    cpu: int
    memory_gib: int
    storage_gib: int
    gpu_type: GPUType | None = None
    gpu_count: int = 0


class InternetAccess(str, Enum):
    """How much of the internet a sandbox can reach."""

    #: Any public destination.
    OPEN = "open"
    #: None.
    CLOSED = "closed"
    #: Only the policy's outbound CIDR and domain allowlists.
    RESTRICTED = "restricted"
    UNKNOWN = "unknown"

    @classmethod
    def _missing_(cls, value: object) -> "InternetAccess":
        # As for SandboxStatus: a newer API's value must not break this client.
        return cls.UNKNOWN


@dataclass(frozen=True)
class NetworkPolicy:
    internet_access: InternetAccess
    outbound_cidr_allowlist: tuple[str, ...] = ()
    outbound_domain_allowlist: tuple[str, ...] = ()

    @property
    def block_network(self) -> bool:
        return self.internet_access == InternetAccess.CLOSED


MAIN_WORKSPACE_ID = "main"


def workspace_scope(workspace_id: str) -> dict[str, object]:
    """The query or body fields that select a workspace: none for main."""
    return {} if workspace_id == MAIN_WORKSPACE_ID else {"workspace_id": workspace_id}


@dataclass(frozen=True)
class Workspace:
    """A workspace the caller can access.

    ``id`` is permanent, and ``name`` is unique within the organization but can
    be changed, so anything long-lived should hold the ID.
    """

    id: str
    name: str
    # The caller's own role, "viewer" or "developer". Older APIs do not report it.
    role: str | None = None


@dataclass(frozen=True)
class SSHCredential:
    """Files that let OpenSSH log in to a sandbox, from
    ``sandbox.network.ssh_credential``: a key, and a certificate that
    authorises it for the sandbox's workspace until ``expires_at``.

    ``identity_file`` is the same on every call; ``certificate_file`` differs
    by workspace, so pass both (``-i`` and ``-o CertificateFile=``)."""

    identity_file: Path
    certificate_file: Path
    user: str
    expires_at: datetime


@dataclass(frozen=True)
class _SSHJump:
    """A jump host on the way to a sandbox's SSH server. Internal."""

    host: str
    port: int
    user: str
    host_key: str


@dataclass(frozen=True)
class _SSHEndpoint:
    """Where a sandbox's SSH server is, as the API reports it. Internal: only
    the SSH channels connect to it."""

    host: str
    port: int
    user: str
    jump: _SSHJump | None = None


@dataclass(frozen=True)
class BuildFailure:
    """Why the image a sandbox was created from failed to build.

    ``cause`` is one of:

    - ``"user"``: the image itself is at fault (a Dockerfile step that
      failed, an image that cannot boot). Fix it and create the sandbox
      again.
    - ``"platform"``: Thunder failed to build it. The image is not at fault,
      and creating the sandbox again may succeed.
    - ``"unknown"``: Thunder cannot tell whose fault it is, for example a
      base image that could not be pulled (a typo, or the registry being
      down) or a ``COPY`` source that is missing. ``error`` says which.

    ``code`` is Thunder's code for the failure (for example
    ``BUILD_FAILED``) and ``error`` the build's error text. For a failed
    Dockerfile step, ``step`` is the step as Docker shows it (``[4/7] RUN pip
    install foo``), ``exit_code`` its exit code and ``log`` the last lines of
    its output. Each is empty (``""`` or None) when Thunder has none.
    """

    cause: str
    code: str
    step: str = ""
    exit_code: int | None = None
    log: str = ""
    image_id: str = ""
    error: str = ""

    @property
    def user_error(self) -> bool:
        """Whether the image is at fault, so it must change before a new
        sandbox can be created from it."""
        return self.cause == "user"

    @property
    def platform_error(self) -> bool:
        """Whether Thunder is at fault, so creating the sandbox again may
        succeed with the image unchanged."""
        return self.cause == "platform"


@dataclass(frozen=True)
class SandboxInfo:
    id: str
    name: str
    status: SandboxStatus
    resources: Resources
    network_policy: NetworkPolicy
    created_at: datetime
    expires_at: datetime | None = None
    failure_code: str | None = None
    failure: str | None = None
    image_id: str | None = None
    queued: bool = False
    # The regions create asked for, any of which may host it; None for any.
    region: tuple[str, ...] | None = None
    # The cohort create named, and the hardware group Thunder bound it to once
    # placed; None outside a cohort.
    cohort: str | None = None
    hardware_group: str | None = None
    workspace_id: str = MAIN_WORKSPACE_ID
    stopped_at: datetime | None = None
    ready_at: datetime | None = None
    # True for a sandbox created with ``timing_sensitive=True``.
    timing_sensitive: bool = False
    # The image's command as the sandbox runs it, after create's overrides.
    # ``restart`` is None when Thunder recorded no command: container and
    # image-less sandboxes, and sandboxes from before SDK 1.0.0. With a
    # restart policy but neither ``entrypoint`` nor ``cmd``, nothing runs.
    entrypoint: tuple[str, ...] = ()
    cmd: tuple[str, ...] = ()
    workdir: str | None = None
    restart: RestartPolicy | None = None
    # Set when the sandbox failed because its image failed to build.
    build_failure: BuildFailure | None = None
    # The fields below are internal.
    # Where its SSH server is, for the channels that use it.
    _ssh: _SSHEndpoint | None = field(default=None, repr=False, compare=False)
    # Whether the sandbox can be reached through Thunder's gateways: one
    # created with SDK 1.0 or later, while it is ready.
    _gateway_enabled: bool = field(default=False, repr=False, compare=False)
    # The network policy generation last enforced, and the one last accepted.
    _network_policy_generation: int | None = field(default=None, repr=False, compare=False)
    _desired_network_policy_generation: int | None = field(
        default=None, repr=False, compare=False
    )


# ============================================================ transfers


class TransferPhase(str, Enum):
    """Where an upload or download is."""

    #: Packing what is copied, or waiting for the sandbox to start sending it.
    PREPARING = "preparing"
    #: Bytes are moving.
    TRANSFERRING = "transferring"
    #: Everything has arrived; it is being unpacked and put in place.
    FINISHING = "finishing"
    #: In place.
    DONE = "done"
    #: It failed, and nothing was put in place; ``Transfer.wait`` raises why.
    FAILED = "failed"


@dataclass(frozen=True)
class TransferProgress:
    """How far an upload or download has got, from ``Transfer.progress``.

    The byte counts are of the transfer as sent, which packs what is copied
    with a little overhead, so they come out somewhat above the files' own
    sizes.
    """

    phase: TransferPhase
    #: Bytes sent (upload) or received (download) so far. It never goes
    #: backwards across a resume: after a connection is lost, it holds until
    #: the transfer passes where it had got to. If the sandbox has to start a
    #: download over, the counts start over with it.
    bytes_done: int | None = None
    #: The transfer's total; None until known. An upload knows it once
    #: packed; a download learns it partway through.
    bytes_total: int | None = None


# ============================================================ metrics
#
# A sandbox's resource use, from Sandbox.get_metrics.
# Counters are cumulative since the sandbox booted and start over when
# ``boot_id`` changes; a rate is the change in a counter divided by the change
# in ``sampled_at_sec`` between two samples with the same ``boot_id``. Gauges
# are the value when sampled.


@dataclass(frozen=True)
class CpuMetrics:
    """Cumulative CPU time and the number of available cores."""

    # CPU time used since boot, summed over cores (user, nice, system, irq
    # and softirq). Counter.
    usage_sec: float
    # The cores the sandbox has: the most usage_sec can grow per second.
    limit_cores: float


@dataclass(frozen=True)
class MemoryMetrics:
    """Memory use in bytes, and the cumulative number of OOM kills."""

    # In use and not reclaimable. Gauge.
    used_bytes: int
    # Page cache the kernel can reclaim. Gauge.
    cache_bytes: int
    # The memory the sandbox's kernel manages: slightly less than its memory
    # size, of which the kernel keeps some for itself.
    limit_bytes: int
    # Processes killed for lack of memory since boot. Counter.
    oom_kills: int


@dataclass(frozen=True)
class DiskMetrics:
    """Writable storage use and cumulative disk I/O in bytes."""

    # The sandbox's writable storage. Gauges.
    used_bytes: int
    limit_bytes: int
    # Read from and written to the sandbox's disks since boot. Counters.
    read_bytes: int
    write_bytes: int
    # Files, directories and links on the writable storage. Gauges.
    inodes_used: int
    inodes_limit: int


@dataclass(frozen=True)
class NetworkMetrics:
    """Cumulative network traffic in bytes and packets."""

    # The sandbox's network traffic since boot, not counting loopback or
    # traffic between its own containers. Counters.
    rx_bytes: int
    tx_bytes: int
    rx_packets: int
    tx_packets: int


@dataclass(frozen=True)
class GpuMetrics:
    """One GPU's latest reading. A value the driver can't report is zero."""

    index: int
    # Percent of the driver's sample period with a kernel running, 0 to 100.
    utilization_percent: float
    memory_used_bytes: int
    memory_total_bytes: int
    # Percent of the sample period with device memory being read or written,
    # 0 to 100: time active, not a percentage of capacity or bandwidth.
    memory_utilization_percent: float


@dataclass(frozen=True)
class SandboxMetrics:
    """An immutable snapshot from ``Sandbox.get_metrics``.

    A section is None when unavailable. GPU readings may be older than the
    other sections. Counters start over when ``boot_id`` changes.
    """

    # Changes when the sandbox boots again; the counters then start over.
    boot_id: str
    # When the sample was taken: seconds since the sandbox booted, on its own
    # clock, which stands still while the sandbox is paused.
    sampled_at_sec: float
    cpu: CpuMetrics | None
    memory: MemoryMetrics | None
    disk: DiskMetrics | None
    network: NetworkMetrics | None
    # One per GPU, in index order. Empty without GPUs or available readings.
    gpus: tuple[GpuMetrics, ...] = ()
