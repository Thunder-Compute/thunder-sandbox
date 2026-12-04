"""Value types exposed by the Thunder sandbox client."""

from __future__ import annotations

import hashlib
import os
import shlex
import subprocess

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from pathlib import Path

from .exceptions import InvalidRequestError


class SandboxStatus(str, Enum):
    CREATED = "created"
    # Created and holding its capacity while the image it was started on
    # builds; it boots once the image is ready.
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
    #: its own, whatever its code; then not again. Reruns wait as for
    #: ``ALWAYS``.
    TO_EXIT = "to_exit"
    #: Run again after every exit or interruption, and after the sandbox
    #: restarts. Reruns wait 1 second, doubling to 60, and the wait starts
    #: over after a run that lasted a minute.
    ALWAYS = "always"


class GPUType(str, Enum):
    NONE = "none"
    A6000 = "A6000"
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
    and per GPU of each type."""

    vcpu: float
    storage_gib: float
    memory_gib: float
    gpu: dict[GPUType, float]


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
class SSHProxyJump:
    host: str
    port: int
    user: str
    host_key: str


@dataclass(frozen=True)
class SSHConnection:
    host: str
    port: int
    user: str
    # Where the workspace's credential is cached, for callers that shell out
    # to ssh. The SDK's own connections do not read these: it holds the key and
    # certificate as values, so a client whose cache is unwritable still works.
    private_key_path: Path | None = None
    certificate_path: Path | None = None
    proxy_jump: SSHProxyJump | None = None

    @property
    def command(self) -> tuple[str, ...]:
        if self.private_key_path is None or self.certificate_path is None:
            raise InvalidRequestError(
                "no SSH credential is cached on this machine; connect through "
                "the SDK, which does not require one on disk"
            )
        command = [
            "ssh", "-i", str(self.private_key_path),
            "-o", f'CertificateFile="{self.certificate_path.as_posix()}"',
            "-p", str(self.port),
            "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
        ]
        # Sandboxes are short-lived and their SSH ports are reused, so a
        # known-hosts entry outlives the sandbox that created it and makes ssh
        # refuse the next one. Nothing verifies the first connection anyway, so
        # keep no file rather than one guaranteed to go stale.
        command.extend((
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", "UserKnownHostsFile=/dev/null",
            "-o", "LogLevel=ERROR",
        ))
        if self.proxy_jump is not None:
            jump = self.proxy_jump
            # OpenSSH does not pass the destination's -i/CertificateFile to -J.
            # Supply both explicitly to the proxy and pin its API-provided key.
            digest = hashlib.sha256(jump.host_key.encode()).hexdigest()
            known_hosts = self.private_key_path.parent / f"jump-{digest}.known_hosts"
            try:
                known_hosts.write_text(
                    f"thunder-jump {jump.host_key}\n", encoding="utf-8"
                )
            except OSError as exc:
                raise InvalidRequestError(
                    "cannot cache the jump host key for ssh_command; use the SDK connection"
                ) from exc
            proxy = [
                "ssh", "-F", "none", "-i", str(self.private_key_path),
                "-o", f'CertificateFile="{self.certificate_path.as_posix()}"',
                "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
                "-o", "StrictHostKeyChecking=yes", "-o", "HostKeyAlias=thunder-jump",
                "-o", f'UserKnownHostsFile="{known_hosts.as_posix()}"',
                "-p", str(jump.port), "-l", jump.user, jump.host,
            ]
            # ProxyCommand expands percent tokens even in quoted arguments.
            proxy = [arg.replace("%", "%%") for arg in proxy]
            proxy[1:1] = ["-W", "[%h]:%p"]
            proxy_command = (
                subprocess.list2cmdline(proxy) if os.name == "nt" else shlex.join(proxy)
            )
            command.extend(("-o", "ProxyCommand=" + proxy_command))
        command.append(f"{self.user}@{self.host}")
        return tuple(command)


@dataclass(frozen=True)
class SandboxInfo:
    id: str
    name: str
    status: SandboxStatus
    resources: Resources
    network_policy: NetworkPolicy
    created_at: datetime
    expires_at: datetime | None = None
    ssh: SSHConnection | None = None
    failure_code: str | None = None
    failure: str | None = None
    image_id: str | None = None
    network_policy_generation: int | None = None
    desired_network_policy_generation: int | None = None
    queued: bool = False
    workspace_id: str = MAIN_WORKSPACE_ID
    stopped_at: datetime | None = None
    ready_at: datetime | None = None
    # True when SSH lands as root in the sandbox's own environment, with no
    # container to exec into: a sandbox that boots its image as the whole VM,
    # or a timing-sensitive one.
    vm: bool = False
    # True for a sandbox created with timing_sensitive, which runs its image
    # as a gVisor container with its GPUs passed through rather than
    # virtualized.
    timing_sensitive: bool = False
    # The image's command as the sandbox runs it, after create's overrides.
    # ``restart`` is None when Thunder recorded no command: container and
    # image-less sandboxes, and sandboxes from before SDK 1.0.0. With a
    # restart policy but neither ``entrypoint`` nor ``cmd``, nothing runs.
    entrypoint: tuple[str, ...] = ()
    cmd: tuple[str, ...] = ()
    workdir: str | None = None
    restart: RestartPolicy | None = None
    # Whether the sandbox can be reached over gRPC, through Thunder's
    # gateways, instead of SSH. Only while it is ready.
    gateway_enabled: bool = False


# ============================================================ metrics
#
# A sandbox's resource use as its own kernel reports it, from the gRPC
# Metrics call. Not public yet: nothing in the SDK calls it or exports these.
# Counters are cumulative since the sandbox booted and start over when
# ``boot_id`` changes; a rate is the change in a counter divided by the change
# in ``sampled_at_sec`` between two samples with the same ``boot_id``. Gauges
# are the value when sampled.


@dataclass(frozen=True)
class CpuMetrics:
    # CPU time used since boot, summed over cores (user, nice, system, irq
    # and softirq). Counter.
    usage_sec: float
    # The cores the sandbox has: the most usage_sec can grow per second.
    limit_cores: float


@dataclass(frozen=True)
class MemoryMetrics:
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
    # The sandbox's network traffic since boot, not counting loopback or
    # traffic between its own containers. Counters.
    rx_bytes: int
    tx_bytes: int
    rx_packets: int
    tx_packets: int


@dataclass(frozen=True)
class GpuMetrics:
    """Reserved: GPUs are not reported yet."""

    index: int
    utilization_percent: float
    memory_used_bytes: int
    memory_total_bytes: int


@dataclass(frozen=True)
class SandboxMetrics:
    """One sample of a sandbox's resource use. A section is None when the
    sandbox couldn't report it."""

    # Changes when the sandbox boots again; the counters then start over.
    boot_id: str
    # When the sample was taken: seconds since the sandbox booted, on its own
    # clock, which stands still while the sandbox is paused.
    sampled_at_sec: float
    cpu: CpuMetrics | None
    memory: MemoryMetrics | None
    disk: DiskMetrics | None
    network: NetworkMetrics | None
    # One per GPU, in index order. Not reported yet: always empty.
    gpus: tuple[GpuMetrics, ...] = ()
