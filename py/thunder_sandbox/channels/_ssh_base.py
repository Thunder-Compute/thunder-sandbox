"""What the execution channels that reach a sandbox over SSH share.

They serve only sandboxes created before SDK 1.0, each kind with its own
channel; every sandbox created with SDK 1.0 or later uses the gRPC channel.

- ``SSHChannel`` (``ssh_channel``): a timing-sensitive sandbox, its image as a
  gVisor container. The SDK logs in as root and runs commands directly in it.
- ``SSHDockerChannel`` (``ssh_docker_channel``): a sandbox with an image, which
  runs as a container in its VM. Commands and files go through
  ``docker exec`` into the ``thunder-sandbox`` container.
- ``SSHHostChannel`` (``ssh_host_channel``): a sandbox with no image. Commands
  run on its VM as the SSH user.

All three are deprecated in favour of the gRPC channel. They keep the
behaviour of thunder-sandbox 0.9.0, with three exceptions:

- Every command runs with umask 0o022 (image-less sandboxes had 0o002).
- Terminating a PTY process sends SIGKILL if it hasn't exited 5 seconds after
  SIGTERM (0.9.0 sent SIGTERM alone).
- A durable container process ended by SIGKILL reports 137 (0.9.0 reported
  143). The job's ``kill.request`` marker carries this, so a job started by
  0.9.0, or killed by it, still reports 143.

They enforce no exec deadline in the sandbox, and terminating always allows 5
seconds' grace. A sandbox handle runs at most 8 PTY processes at once (each
holds one of the connection's 9 SSH sessions for its life); a ninth is
refused with ``UnsupportedFeatureError``. Processes without a PTY have no such
limit, and get ``/dev/null`` as stdin: ``stdin=True`` is unsupported.

They share one transport: a single SSH connection, reused and reopened after
a loss, carrying at most ``SESSION_SLOTS`` sessions at a time. A command
without a PTY runs as a durable job whose state lives in files in the
sandbox, so it outlives the connection that started it.
"""

from __future__ import annotations

import abc
import asyncio
import collections
import io
import os
import shlex
import shutil
import tempfile
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Container
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, TypeVar, cast

import asyncssh

from .._common.exceptions import (
    ConnectionError,
    InvalidRequestError,
    NotFoundError,
    SandboxFailedError,
    SandboxTimeoutError,
    UnsupportedFeatureError,
)
from .. import _credentials as credentials
from .._common.types import SandboxInfo, TransferPhase, _SSHEndpoint
from ._jobs import (
    JobSpec,
    JobState,
    JobStatus,
    RemoteJobPaths,
    can_transition,
    cleanup_command,
    signal_command,
    status_command,
    submission_command,
    validate_job_id,
)
from ._remote import (
    _CONTAINER_BUSYBOX,
    _UPLOAD_PREPARE_SCRIPT,
    _UPLOAD_PUBLISH_SCRIPT,
    _download_archive_command,
    _pinned_host_key,
    _remember_host_key,
    _stream_download_archive,
    _stream_upload_archive,
)
from ._ssh import (
    SSH_CONNECT_TIMEOUT_SECONDS,
    JumpSSHClient,
    RetryableSSHOperationError,
    SSHConnectionManager,
    _session_failure,
)
from ._transfer import (
    STAGE_PREFIX,
    check_upload_source,
    local_download_target,
    nearest_existing_directory,
    publish_local,
)
from .channel import ExecHandle, ExecutionChannel, Unsupported
from .spec import (
    DEFAULT_GRACE_PERIOD_SEC,
    DEFAULT_UMASK,
    DownloadRequest,
    ExecRequest,
    ExecState,
    ExecStatus,
    ExitReason,
    TransferResult,
    UploadRequest,
    check_window,
)

if TYPE_CHECKING:
    from ..client import Client

_T = TypeVar("_T")

SSH_KEEPALIVE_INTERVAL_SECONDS = 15
SSH_KEEPALIVE_COUNT_MAX = 4
# How long staging cleanup may take before it is abandoned.
TRANSFER_CLEANUP_GRACE_SECONDS = 5.0
# Bytes asked for in one read of a job's captured output. Each read is an SSH
# round trip, so this sets throughput: 64 KiB read 256 MiB in ten minutes,
# 4 MiB in under one. A read returns at once with whatever is there.
OUTPUT_READ_BYTES = 4 * 1024 * 1024
STATUS_INITIAL_DELAY_SECONDS = 0.1
STATUS_MAX_DELAY_SECONDS = 1.0
# The one grace period these channels allow, as 0.9.0 did.
TERMINATION_GRACE_SECONDS = DEFAULT_GRACE_PERIOD_SEC
# How long a PTY process may take to exit after SIGKILL before terminate fails.
KILL_WAIT_SECONDS = 5.0
# How long one poll keeps retrying a lost status read before it gives up.
POLL_RETRY_SECONDS = 5.0
# sshd serves at most MaxSessions (10 by default) sessions on one connection
# and refuses each one opened past that, so operations would fail whenever
# enough ran at once. Each session takes a slot instead.
SESSION_SLOTS = 9
# A PTY process holds a slot for its whole life. Leaving one slot free keeps
# status reads, output reads, signals and transfers moving: past this many,
# a PTY process is refused rather than left to block everything else.
MAX_PTY_PROCESSES = SESSION_SLOTS - 1

STDIN_UNSUPPORTED = Unsupported(
    "a process without a PTY gets /dev/null as stdin on this sandbox; use "
    "pty=True, or pass input as files, arguments or environment variables"
)

TIMEOUT_UNSUPPORTED = Unsupported(
    "this sandbox enforces no deadline; bound a wait with "
    "Process.wait(timeout_sec=...) and end the process with terminate()"
)

# Set before anything else a command runs, inside a durable job's launcher or
# a PTY session alike, so the process gets this umask whatever the SSH login's.
UMASK_PREFIX = f"umask {DEFAULT_UMASK:04o}; "


def _identity_text(request: ExecRequest) -> str | None:
    """``user`` and ``group`` as ``docker exec --user`` takes them."""
    if request.user is None:
        return None
    user = str(request.user)
    return user if request.group is None else f"{user}:{request.group}"


def _environment(request: ExecRequest) -> dict[str, str | None] | None:
    return dict(request.env) or None


def _exec_status(exec_id: str, status: JobStatus) -> ExecStatus:
    if status.state in (JobState.PREPARED, JobState.STARTING):
        return ExecStatus(exec_id, ExecState.STARTING)
    if status.state is JobState.RUNNING:
        return ExecStatus(exec_id, ExecState.RUNNING)
    if status.interrupted:
        return ExecStatus(exec_id, ExecState.ENDED, reason=ExitReason.INTERRUPTED)
    reason = (
        ExitReason.TERMINATED if status.state is JobState.TERMINATED else ExitReason.EXITED
    )
    return ExecStatus(
        exec_id, ExecState.ENDED, reason=reason, returncode=status.returncode
    )


def _decode_status(value: str, *, context: str) -> JobStatus:
    try:
        return JobStatus.from_json(value.strip())
    except ValueError as exc:
        raise SandboxFailedError(context) from exc


class _SSHChannelBase(ExecutionChannel):
    """The SSH transport, durable-job protocol and transfers the channels share.

    A subclass says how a command is wrapped (``_command``), whether durable
    jobs run in the container (``_container``), and how uploads land.
    """

    #: The container that durable jobs run in, if any.
    _container: ClassVar[str | None] = None

    def __init__(self, client: "Client", info: Callable[[], SandboxInfo]) -> None:
        self._client = client
        self._info = info
        self._manager = SSHConnectionManager(self._open_connection)
        self._slots = asyncio.Semaphore(SESSION_SLOTS)
        self._pty_processes = 0

    @abc.abstractmethod
    def _command(self, request: ExecRequest) -> str:
        """The shell command, run in an SSH session, that runs ``request``."""


    @property
    def _sandbox_id(self) -> str:
        return self._info().id

    def _deadline(self) -> float | None:
        """When the sandbox's TTL ends, on the monotonic clock: SSH retries stop there."""
        expires_at = self._info().expires_at
        if expires_at is None:
            return None
        remaining = (expires_at - datetime.now(expires_at.tzinfo)).total_seconds()
        return time.monotonic() + max(0.0, remaining)

    # ------------------------------------------------------------ connection

    def _ssh(self) -> _SSHEndpoint:
        ssh = self._info()._ssh
        if ssh is None:
            raise SandboxFailedError("the sandbox's connection details are not available")
        return ssh

    async def _open_connection(self) -> asyncssh.SSHClientConnection:
        ssh = self._ssh()
        sandbox_id = self._sandbox_id
        # SSH ports are reused across sandboxes, so a pin keyed by host and
        # port would reject the next sandbox that lands on a finished one's
        # port. Pin per sandbox instead.
        pinned = _pinned_host_key(sandbox_id)
        known_hosts = ([pinned], [], []) if pinned is not None else None
        store = self._client._credentials_for(self._info().workspace_id)
        credential = await store.ensure(self._client)
        try:
            connection = await self._open(ssh, credential, known_hosts)
        except (asyncssh.PermissionDenied, asyncssh.ChannelOpenError) as exc:
            if isinstance(exc, asyncssh.ChannelOpenError) and (
                ssh.jump is None or exc.code != asyncssh.OPEN_ADMINISTRATIVELY_PROHIBITED
            ):
                raise
            # A cached certificate can authenticate and still be refused, by a
            # rotated authority, say. Renew it once.
            credential = await store.renew(self._client, rejected=credential)
            connection = await self._open(ssh, credential, known_hosts)
        if pinned is None:
            try:
                _remember_host_key(sandbox_id, connection.get_server_host_key())
            except BaseException:
                connection.close()
                await connection.wait_closed()
                raise
        return connection

    async def _open(
        self,
        ssh: _SSHEndpoint,
        credential: credentials.Credential,
        known_hosts: object,
    ) -> asyncssh.SSHClientConnection:
        options = dict(
            client_keys=[(credential.key, credential.certificate)],
            agent_path=None,
            preferred_auth=["publickey"],
            config=None,
            connect_timeout=SSH_CONNECT_TIMEOUT_SECONDS,
            keepalive_interval=SSH_KEEPALIVE_INTERVAL_SECONDS,
            keepalive_count_max=SSH_KEEPALIVE_COUNT_MAX,
        )
        jump = None
        if ssh.jump is not None:
            proxy = ssh.jump
            pinned = asyncssh.import_public_key(proxy.host_key)
            jump = await asyncssh.connect(
                proxy.host, proxy.port, username=proxy.user,
                known_hosts=([pinned], [], []), **options,
            )
        try:
            return await asyncssh.connect(
                ssh.host, ssh.port, username=ssh.user, known_hosts=known_hosts,
                **options,
                **({"tunnel": jump, "client_factory": lambda: JumpSSHClient(jump)}
                   if jump is not None else {}),
            )
        except BaseException:
            if jump is not None:
                jump.close()
                await jump.wait_closed()
            raise

    async def close(self) -> None:
        await self._manager.close()

    async def _connect(self) -> asyncssh.SSHClientConnection:
        try:
            return await self._manager.connect(
                name=f"sandbox {self._sandbox_id} SSH connection"
            )
        except (OSError, asyncssh.Error) as exc:
            raise ConnectionError(f"could not connect to the sandbox: {exc}") from exc

    async def _session(
        self,
        operation: Callable[[asyncssh.SSHClientConnection], Awaitable[_T]],
        *,
        name: str,
        deadline: float | None,
    ) -> _T:
        """Run one SSH session's work in a free slot, reconnecting after a loss."""
        async with self._slots:
            return await self._manager.run(operation, name=name, deadline=deadline)

    async def _run(
        self,
        command: str,
        *,
        name: str,
        deadline: float | None = None,
        retry_exit_codes: Container[int] = (),
        check: bool = True,
    ) -> asyncssh.SSHCompletedProcess[str]:
        """Run an idempotent command, reconnecting and resending it after a loss."""

        async def run(
            connection: asyncssh.SSHClientConnection,
        ) -> asyncssh.SSHCompletedProcess[str]:
            result = await connection.run(command, check=False, encoding="utf-8")
            if result.returncode is None or result.returncode in retry_exit_codes:
                raise RetryableSSHOperationError(f"{name} acknowledgement was lost")
            return result

        result = await self._session(
            run, name=name, deadline=self._deadline() if deadline is None else deadline
        )
        if check and result.returncode != 0:
            detail = str(result.stderr or "").strip()
            raise SandboxFailedError(
                f"{name} failed with exit code {result.returncode}"
                + (f": {detail}" if detail else "")
            )
        return result

    # ------------------------------------------------------------ commands

    async def _exec(self, request: ExecRequest) -> ExecHandle:
        if request.pty:
            return await self._start_attached(request)
        return await self._start_job(request)

    async def _start_attached(self, request: ExecRequest) -> ExecHandle:
        # A PTY process holds its session, and so its slot, for its whole life.
        if self._pty_processes >= MAX_PTY_PROCESSES:
            raise UnsupportedFeatureError(
                f"{self.kind} runs at most {MAX_PTY_PROCESSES} PTY processes "
                "at once per sandbox handle; wait for one to end, or use another handle"
            )
        self._pty_processes += 1  # reserved before any await, so none can overshoot
        try:
            await self._slots.acquire()
        except BaseException:
            self._pty_processes -= 1
            raise
        try:
            connection = await self._connect()
            try:
                process = await connection.create_process(
                    self._command(request),
                    encoding=None,
                    term_type=request.pty_term,
                    term_size=(request.pty_cols, request.pty_rows),
                )
            except (OSError, asyncssh.Error) as exc:
                # The connection is shared: a refused session leaves it fit for
                # the processes and transfers already on it.
                if connection.is_closed() or not _session_failure(exc):
                    await self._manager.discard(connection)
                raise ConnectionError(f"could not open a session in the sandbox: {exc}") from exc
        except BaseException:
            self._slots.release()
            self._pty_processes -= 1
            raise

        def ended(_: object) -> None:
            self._slots.release()
            self._pty_processes -= 1

        closed = asyncio.ensure_future(process.wait_closed())
        closed.add_done_callback(ended)
        return _AttachedHandle(self, request.exec_id, process)

    async def _start_job(self, request: ExecRequest) -> ExecHandle:
        job_id = request.exec_id
        paths = RemoteJobPaths(job_id)
        env = _environment(request) or {}
        spec = JobSpec(
            job_id,
            request.args,
            workdir=request.workdir,
            user=_identity_text(request),
            env=env,
            container=self._container,
            stdout="capture" if request.capture_stdout else "discard",
            stderr="capture" if request.capture_stderr else "discard",
            retain=request.retain,
        )
        command = self._command(request)

        async def submit(
            connection: asyncssh.SSHClientConnection,
        ) -> asyncssh.SSHCompletedProcess[str]:
            # Each attempt stages under a fresh name, so a resend never collides
            # with an earlier attempt still unwinding after its connection was
            # lost; the job ID and its contents stay the same, and admit one
            # launch. Sent over stdin: as an exec request the script would
            # carry the command inside one shell argument, which Linux caps at
            # 128 KiB.
            result = await connection.run(
                "sh -s",
                input=submission_command(spec, command, paths),
                check=False,
                encoding="utf-8",
            )
            if result.returncode is None or result.returncode == 75:
                raise RetryableSSHOperationError(
                    "durable job submission acknowledgement was lost"
                )
            return result

        try:
            result = await self._session(
                submit,
                name=f"durable sandbox job {job_id} submission",
                deadline=self._deadline(),
            )
        except (OSError, asyncssh.Error) as exc:
            raise ConnectionError(f"could not submit a durable sandbox job: {exc}") from exc
        if result.returncode != 0:
            detail = str(result.stderr or "").strip()
            raise SandboxFailedError(
                f"could not submit durable sandbox job (exit code {result.returncode})"
                + (f": {detail}" if detail else "")
            )
        status = _decode_status(
            str(result.stdout or ""),
            context="durable sandbox job returned an invalid launch acknowledgement",
        )
        return _JobHandle(self, spec, status)

    async def _attach(self, exec_id: str) -> ExecHandle:
        try:
            validate_job_id(exec_id)
        except ValueError as exc:
            raise InvalidRequestError(str(exc)) from exc
        spec = await self._read_spec(exec_id, deadline=self._deadline())
        status = await self._read_status(exec_id, deadline=self._deadline())
        return _JobHandle(self, spec, status)

    async def _read_spec(self, job_id: str, *, deadline: float | None) -> JobSpec:
        paths = RemoteJobPaths(job_id)
        result = await self._run(
            f"cat -- {shlex.quote(str(paths.specification))}",
            name=f"durable sandbox job {job_id} specification",
            deadline=deadline,
            check=False,
        )
        if result.returncode != 0:
            raise NotFoundError(f"durable sandbox job {job_id} was not found")
        try:
            spec = JobSpec.from_json(str(result.stdout or "").strip())
        except ValueError as exc:
            raise SandboxFailedError(
                f"durable sandbox job {job_id} has an invalid specification"
            ) from exc
        if spec.job_id != job_id:
            raise SandboxFailedError(f"durable sandbox job {job_id} has a mismatched specification")
        return spec

    async def _read_status(self, job_id: str, *, deadline: float | None) -> JobStatus:
        result = await self._run(
            status_command(RemoteJobPaths(job_id)),
            name=f"durable sandbox job {job_id} status",
            deadline=deadline,
            check=False,
        )
        if result.returncode != 0:
            detail = str(result.stderr or "").strip()
            raise NotFoundError(
                f"durable sandbox job {job_id} was not found" + (f": {detail}" if detail else "")
            )
        return _decode_status(
            str(result.stdout or ""),
            context=f"durable sandbox job {job_id} has an invalid status",
        )

    async def _read_output(self, job_id: str, stream: str, offset: int) -> bytes:
        paths = RemoteJobPaths(job_id)
        path = paths.stdout if stream == "stdout" else paths.stderr
        return await self._read_file(str(path), offset, name=f"durable sandbox job {job_id} {stream}")

    async def _read_file(
        self, path: str, offset: int, *, name: str, missing_ok: bool = False
    ) -> bytes:
        """Up to ``OUTPUT_READ_BYTES`` of the file at ``path`` from ``offset``;
        empty at its end, or, with ``missing_ok``, if it doesn't exist yet."""
        # dd in the sandbox, not SFTP: opening an SFTP session per read costs
        # over a second, while this is one exec round trip like every status read.
        quoted = shlex.quote(path)
        command = (
            f"dd if={quoted} bs=64K status=none "
            f"iflag=skip_bytes,count_bytes,fullblock skip={offset} count={OUTPUT_READ_BYTES}"
        )
        if missing_ok:
            command = f"[ -e {quoted} ] || exit 0; {command}"

        async def read(connection: asyncssh.SSHClientConnection) -> bytes:
            result = await connection.run(command, check=False, encoding=None)
            if result.returncode is None:
                raise RetryableSSHOperationError(f"{name} read was lost")
            if result.returncode != 0:
                raise SandboxFailedError(f"{name} is unavailable")
            return bytes(result.stdout or b"")

        return await self._session(read, name=f"{name} read", deadline=self._deadline())

    async def _signal(
        self, job_id: str, signal: str, pid: int, container: str | None = None
    ) -> JobStatus:
        result = await self._run(
            signal_command(
                RemoteJobPaths(job_id), signal=signal, pid=pid, container=container,
                container_busybox=_CONTAINER_BUSYBOX,
            ),
            name=f"durable sandbox job {job_id} SIG{signal}",
            retry_exit_codes={75},
            check=False,
        )
        if result.returncode != 0:
            detail = str(result.stderr or "").strip()
            raise SandboxFailedError(
                f"could not send SIG{signal} to durable sandbox job {job_id}"
                + (f": {detail}" if detail else "")
            )
        return _decode_status(
            str(result.stdout or ""),
            context=f"durable sandbox job {job_id} returned invalid status after SIG{signal}",
        )

    async def _cleanup(self, job_id: str, container: str | None = None) -> None:
        result = await self._run(
            cleanup_command(
                RemoteJobPaths(job_id), container=container,
                container_busybox=_CONTAINER_BUSYBOX,
            ),
            name=f"durable sandbox job {job_id} cleanup",
            check=False,
        )
        if result.returncode != 0:
            detail = str(result.stderr or "").strip()
            raise SandboxFailedError(
                f"could not clean up durable sandbox job {job_id}" + (f": {detail}" if detail else "")
            )

    # ------------------------------------------------------------ files

    async def _within(self, operation: Awaitable[TransferResult], timeout_sec: float | None,
                      name: str) -> TransferResult:
        if timeout_sec is None:
            return await operation
        try:
            return await asyncio.wait_for(operation, timeout_sec)
        except asyncio.TimeoutError as exc:
            raise SandboxTimeoutError(f"{name} did not finish within {timeout_sec:g} seconds") from exc

    async def _upload(self, request: UploadRequest) -> TransferResult:
        # These channels report only the phase: no byte counts.
        if request.meter is not None:
            request.meter.phase(TransferPhase.TRANSFERRING)
        return await self._within(
            self._upload_now(request),
            request.options.timeout_sec,
            f"upload to sandbox {self._sandbox_id}",
        )

    def _sandbox_shell(self, script: str, *args: str) -> str:
        """Runs ``script`` where transfers land, with the BusyBox to use (none
        here) as its first argument."""
        return shlex.join(("sh", "-c", script, "sh", "", *args))

    #: Whether ``_unpack_command`` leaves directory times unset.
    _unpacks_without_directory_times: ClassVar[bool] = False

    def _unpack_command(self, stage: str) -> str:
        """Unpacks a tar stream from stdin into ``stage``, as the SSH user: as
        root, files keep the archive's owner (0:0) and their whole mode."""
        return shlex.join(("tar", "-x", "-p", "-f", "-", "-C", stage))

    async def _remove_stage(self, stage: str) -> None:
        await self._cleanup_remote_paths(stage)

    async def _upload_now(self, request: UploadRequest) -> TransferResult:
        source = request.local_path
        contents_only = request.options.contents_only
        check_upload_source(source, contents_only=contents_only)
        name = f"upload to sandbox {self._sandbox_id}"
        stage_name = STAGE_PREFIX + uuid.uuid4().hex
        staged: dict[str, str] = {}

        async def transfer(connection: asyncssh.SSHClientConnection) -> None:
            prepared = await connection.run(
                self._sandbox_shell(
                    _UPLOAD_PREPARE_SCRIPT,
                    request.destination,
                    source.name or "contents",
                    "1" if contents_only else "0",
                    stage_name,
                ),
                check=False,
                encoding=None,
            )
            if prepared.returncode is None:
                raise RetryableSSHOperationError(f"{name} preparation was lost")
            if prepared.returncode != 0:
                detail = cast(bytes, prepared.stderr or b"").decode("utf-8", "replace").strip()
                raise SandboxFailedError(f"could not prepare {name}: {detail}")
            fields = cast(bytes, prepared.stdout or b"").split(b"\0")
            if len(fields) != 3 or fields[2]:
                raise SandboxFailedError(f"could not prepare {name}: unexpected reply")
            staged["target"] = os.fsdecode(fields[0])
            staged["stage"] = os.fsdecode(fields[1])
            await _stream_upload_archive(
                connection, self._unpack_command(staged["stage"]), source, name=name
            )

        try:
            await self._session(transfer, name=name, deadline=self._deadline())
            await self._run(
                self._sandbox_shell(
                    _UPLOAD_PUBLISH_SCRIPT,
                    staged["target"],
                    staged["stage"],
                    "1" if contents_only else "0",
                    "1" if self._unpacks_without_directory_times else "0",
                ),
                name=f"publish {name}",
            )
        except ConnectionError:
            raise
        except (OSError, asyncssh.Error) as exc:
            raise SandboxFailedError(f"could not complete {name}: {exc}") from exc
        finally:
            if "stage" in staged:
                await self._remove_stage(staged["stage"])
        return TransferResult(staged["target"])

    async def _cleanup_remote_paths(self, *paths: str) -> None:
        deadline = time.monotonic() + TRANSFER_CLEANUP_GRACE_SECONDS
        expires = self._deadline()
        if expires is not None:
            deadline = min(deadline, expires)
        command = "rm -rf -- " + " ".join(shlex.quote(path) for path in paths)
        with suppress(Exception):
            await self._run(
                command,
                name=f"clean up transfer staging in sandbox {self._sandbox_id}",
                deadline=deadline,
            )

    async def _download(self, request: DownloadRequest) -> TransferResult:
        if request.meter is not None:
            request.meter.phase(TransferPhase.TRANSFERRING)
        return await self._within(
            self._download_now(request),
            request.options.timeout_sec,
            f"download from sandbox {self._sandbox_id}",
        )

    async def _download_now(self, request: DownloadRequest) -> TransferResult:
        """Stream the source as one tar archive, unpack it beside the target,
        then publish it.

        A tar stream costs one session whatever the file count, and nothing
        is staged in the sandbox.
        """
        contents_only = request.options.contents_only
        source = request.source
        target = local_download_target(source, request.local_path, contents_only=contents_only)
        transfer_root = Path(
            tempfile.mkdtemp(prefix=STAGE_PREFIX, dir=os.fspath(nearest_existing_directory(target)))
        )
        extracted = transfer_root / "archive"
        command = _download_archive_command(
            source, contents_only=contents_only, container=self._container is not None
        )
        name = f"download {source} from sandbox {self._sandbox_id}"
        try:
            async def transfer(connection: asyncssh.SSHClientConnection) -> str | None:
                def reset() -> None:
                    shutil.rmtree(extracted, ignore_errors=True)
                    extracted.mkdir()

                try:
                    await asyncio.to_thread(reset)
                except OSError as exc:
                    # A local disk error: final, not an SSH loss to retry.
                    raise SandboxFailedError(f"could not prepare local staging for {name}: {exc}") from exc
                return await _stream_download_archive(
                    connection, command, extracted, single_root=not contents_only, name=name
                )

            root = await self._session(transfer, name=name, deadline=self._deadline())
            payload = extracted if contents_only else extracted / cast(str, root)
            await asyncio.to_thread(publish_local, payload, target, contents_only=contents_only)
        except ConnectionError:
            raise
        except (OSError, asyncssh.Error) as exc:
            raise SandboxFailedError(f"could not complete {name}: {exc}") from exc
        finally:
            await asyncio.to_thread(shutil.rmtree, transfer_root, True)
        return TransferResult(os.fspath(target))

    # ------------------------------------------------------------ network

    async def after_network_policy_change(self) -> None:
        # The sandbox's resolver may still hold answers from before the
        # policy; flush it so new lookups see the new policy.
        await self._flush_dns()

    async def _flush_dns(self) -> None:
        # Best effort: a resolver without resolvectl keeps its cache.
        await self._run(
            "sudo --non-interactive resolvectl flush-caches",
            name=f"sandbox {self._sandbox_id} DNS cache flush",
            check=False,
        )


# ============================================================ handles


class _JobHandle(ExecHandle):
    """A process launched as a durable job: it outlives the connection that started it.

    Its status and output live in files in the sandbox, so every read is a
    short command that reconnects and resends after a loss.
    """

    def __init__(self, channel: "_SSHChannelBase", spec: JobSpec, status: JobStatus) -> None:
        self._channel = channel
        self._spec = spec
        self._status = status
        self._status_lock = asyncio.Lock()
        self._termination_lock = asyncio.Lock()
        self._cleanup_lock = asyncio.Lock()
        self._cleanup_task: asyncio.Task[None] | None = None
        self._cleaned = False
        self._retain = spec.retain
        captured = {"stdout": spec.stdout == "capture", "stderr": spec.stderr == "capture"}
        self._eof = {name: not captured[name] for name in captured}
        self._streamed: set[str] = set()

    @property
    def exec_id(self) -> str:
        return self._spec.job_id

    def last_status(self) -> ExecStatus:
        return _exec_status(self.exec_id, self._status)

    # ------------------------------------------------------------ status

    async def _refresh(self, *, deadline: float | None = None) -> JobStatus:
        async with self._status_lock:
            current = self._status
            if current.state.terminal:
                return current
            following = await self._channel._read_status(self.exec_id, deadline=deadline)
            self._record(current, following)
            return following

    def _record(self, current: JobStatus, following: JobStatus) -> None:
        if following.state != current.state and not can_transition(current.state, following.state):
            raise SandboxFailedError(
                f"durable sandbox job {self.exec_id} moved backward from "
                f"{current.state.value} to {following.state.value}"
            )
        self._status = following

    async def _accept(self, following: JobStatus) -> JobStatus:
        async with self._status_lock:
            if self._status.state.terminal:
                return self._status
            self._record(self._status, following)
            return following

    async def poll(self) -> ExecStatus:
        deadline = time.monotonic() + POLL_RETRY_SECONDS
        return _exec_status(self.exec_id, await self._refresh(deadline=deadline))

    async def wait(self) -> ExecStatus:
        delay = STATUS_INITIAL_DELAY_SECONDS
        while True:
            status = await self._refresh()
            if status.state.terminal:
                self._maybe_cleanup()
                return _exec_status(self.exec_id, status)
            await asyncio.sleep(delay)
            delay = min(STATUS_MAX_DELAY_SECONDS, delay * 2.0)

    # ------------------------------------------------------------ streams

    def stdout(self) -> AsyncIterator[bytes]:
        return self._stream("stdout")

    def stderr(self) -> AsyncIterator[bytes]:
        return self._stream("stderr")

    def _stream(self, name: str) -> AsyncIterator[bytes]:
        if name in self._streamed:
            raise RuntimeError(f"{name} of process {self.exec_id} is already being read")
        self._streamed.add(name)
        return _JobStream(self, name)

    async def write_stdin(self, data: bytes) -> None:
        raise _no_stdin()

    async def close_stdin(self) -> None:
        raise _no_stdin()

    async def resize(self, rows: int, cols: int) -> None:
        raise io.UnsupportedOperation("only a PTY process has a terminal to resize")

    # ------------------------------------------------------------ termination

    async def terminate(self, grace_period_sec: float | None = None) -> ExecStatus:
        self._channel.check_grace_period(grace_period_sec)
        async with self._termination_lock:
            status = self._status
            while not status.state.terminal and status.pid is None:
                await asyncio.sleep(STATUS_INITIAL_DELAY_SECONDS)
                status = await self._refresh()
            if status.state.terminal:
                self._maybe_cleanup()
                return _exec_status(self.exec_id, status)
            assert status.pid is not None
            status = await self._accept(await self._channel._signal(
                self.exec_id, "TERM", status.pid, self._spec.container
            ))
            if not status.state.terminal:
                deadline = time.monotonic() + TERMINATION_GRACE_SECONDS
                delay = STATUS_INITIAL_DELAY_SECONDS
                while time.monotonic() < deadline:
                    try:
                        status = await self._refresh(deadline=deadline)
                    except ConnectionError:
                        break
                    if status.state.terminal:
                        break
                    await asyncio.sleep(min(delay, max(0.0, deadline - time.monotonic())))
                    delay = min(STATUS_MAX_DELAY_SECONDS, delay * 2.0)
            if not status.state.terminal:
                assert status.pid is not None
                status = await self._accept(
                    await self._channel._signal(
                        self.exec_id, "KILL", status.pid, self._spec.container
                    )
                )
                if not status.state.terminal:
                    raise SandboxFailedError(
                        f"durable sandbox job {self.exec_id} did not stop after SIGKILL"
                    )
            self._maybe_cleanup()
            return _exec_status(self.exec_id, status)

    # ------------------------------------------------------------ cleanup

    async def cleanup(self) -> None:
        await self.wait()
        await self._cleanup_now()

    async def _cleanup_now(self) -> None:
        async with self._cleanup_lock:
            if self._cleaned:
                return
            await self._channel._cleanup(self.exec_id, self._spec.container)
            self._cleaned = True

    def _maybe_cleanup(self) -> None:
        """Remove the job once it has ended and its captured output is all read."""
        if self._retain or self._cleaned or not self._status.state.terminal:
            return
        if not all(self._eof.values()):
            return
        task = self._cleanup_task
        if task is None or task.done():
            task = asyncio.ensure_future(self._cleanup_now())
            task.add_done_callback(_consume)
            self._cleanup_task = task

    def __del__(self) -> None:
        # Finalizers cannot make cleanup reliable, but a handle dropped while
        # its event loop runs schedules the same idempotent cleanup that
        # ``cleanup`` performs; ``cleanup`` stays the deterministic way.
        if getattr(self, "_retain", True) or getattr(self, "_cleaned", True):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self.cleanup())
        task.add_done_callback(_consume)


class _JobStream:
    """One captured stream of a durable job, read by byte offset.

    An iterator object rather than a generator: a read that fails leaves the
    offset where it was, so the next ``__anext__`` retries the same bytes
    instead of ending the stream.
    """

    def __init__(self, handle: _JobHandle, name: str) -> None:
        self._handle = handle
        self._name = name
        self._offset = 0

    def __aiter__(self) -> "_JobStream":
        return self

    async def __anext__(self) -> bytes:
        handle = self._handle
        delay = STATUS_INITIAL_DELAY_SECONDS
        while not handle._eof[self._name]:
            # End of file is conclusive only when the job had already ended
            # before the read began: a job exiting during the read may flush
            # more, which the next read collects.
            ended = (await handle._refresh()).state.terminal
            chunk = await handle._channel._read_output(handle.exec_id, self._name, self._offset)
            if chunk:
                # The offset moves only once the whole chunk is here, so a
                # retried read starts at the same place.
                self._offset += len(chunk)
                return chunk
            if ended:
                handle._eof[self._name] = True
            else:
                # Back off while there is nothing new: each round is two SSH
                # sessions, and a long-running process may stay quiet for
                # hours while others need the connection's session slots.
                await asyncio.sleep(delay)
                delay = min(STATUS_MAX_DELAY_SECONDS, delay * 2.0)
        handle._maybe_cleanup()
        raise StopAsyncIteration


class _AttachedHandle(ExecHandle):
    """A PTY process, attached to the SSH session that started it.

    Its output is drained as it arrives, so an unread stream never stalls the
    session; losing the connection loses the process.
    """

    def __init__(
        self, channel: "_SSHChannelBase", exec_id: str, process: asyncssh.SSHClientProcess[bytes]
    ) -> None:
        self._channel = channel
        self._exec_id = exec_id
        self._process = process
        self._terminated = False
        self._streams = {
            "stdout": _Drain(process.stdout),
            "stderr": _Drain(process.stderr),
        }
        self._streamed: set[str] = set()

    @property
    def exec_id(self) -> str:
        return self._exec_id

    def last_status(self) -> ExecStatus:
        return self._status()

    def _status(self) -> ExecStatus:
        process = self._process
        if process.exit_status is None and process.exit_signal is None:
            return ExecStatus(self._exec_id, ExecState.RUNNING)
        reason = ExitReason.TERMINATED if self._terminated else ExitReason.EXITED
        signal = process.exit_signal
        if signal is not None:
            number = _SIGNAL_NUMBERS.get(str(signal[0]), 1)
            return ExecStatus(self._exec_id, ExecState.ENDED, reason=reason, returncode=128 + number)
        return ExecStatus(
            self._exec_id, ExecState.ENDED, reason=reason, returncode=int(process.exit_status or 0)
        )

    async def poll(self) -> ExecStatus:
        return self._status()

    async def wait(self) -> ExecStatus:
        try:
            await self._process.wait_closed()
            await asyncio.gather(*(drain.finished() for drain in self._streams.values()))
        except (OSError, asyncssh.Error) as exc:
            raise _attached_error(exc) from exc
        for drain in self._streams.values():
            if drain.error is not None:
                raise drain.error
        status = self._status()
        if status.state is not ExecState.ENDED:
            raise ConnectionError("a process in the sandbox ended without reporting an exit status")
        return status

    def stdout(self) -> AsyncIterator[bytes]:
        return self._stream("stdout")

    def stderr(self) -> AsyncIterator[bytes]:
        return self._stream("stderr")

    def _stream(self, name: str) -> AsyncIterator[bytes]:
        if name in self._streamed:
            raise RuntimeError(f"{name} of process {self._exec_id} is already being read")
        self._streamed.add(name)
        return self._streams[name].chunks()

    async def write_stdin(self, data: bytes) -> None:
        try:
            self._process.stdin.write(data)
            await self._process.stdin.drain()
        except (OSError, asyncssh.Error) as exc:
            raise _attached_error(exc) from exc

    async def close_stdin(self) -> None:
        try:
            self._process.stdin.write_eof()
            await self._process.stdin.drain()
        except (OSError, asyncssh.Error) as exc:
            raise _attached_error(exc) from exc

    async def resize(self, rows: int, cols: int) -> None:
        check_window(rows, cols)
        try:
            self._process.change_terminal_size(cols, rows)
        except (OSError, asyncssh.Error) as exc:
            raise _attached_error(exc) from exc

    async def terminate(self, grace_period_sec: float | None = None) -> ExecStatus:
        """SIGTERM through the SSH session, then SIGKILL once the grace period
        has passed. The SSH server signals the session's process: unlike a
        durable job, the rest of its process group isn't signalled."""
        self._channel.check_grace_period(grace_period_sec)
        if self._status().state is ExecState.ENDED:
            return self._status()
        self._terminated = True
        try:
            self._process.terminate()
            try:
                await asyncio.wait_for(self._process.wait_closed(), TERMINATION_GRACE_SECONDS)
            except asyncio.TimeoutError:
                self._process.kill()
                try:
                    await asyncio.wait_for(self._process.wait_closed(), KILL_WAIT_SECONDS)
                except asyncio.TimeoutError:
                    raise SandboxFailedError(
                        f"PTY process {self._exec_id} did not stop after SIGKILL"
                    ) from None
        except (OSError, asyncssh.Error) as exc:
            raise _attached_error(exc) from exc
        status = self._status()
        if status.state is not ExecState.ENDED:
            raise ConnectionError("a process in the sandbox ended without reporting an exit status")
        return status

    async def cleanup(self) -> None:
        raise io.UnsupportedOperation("a PTY process keeps no state to clean up")


class _Drain:
    """Reads an SSH stream as it arrives and hands chunks to one consumer."""

    def __init__(self, stream: asyncssh.SSHReader[bytes]) -> None:
        self._stream = stream
        self._chunks: collections.deque[bytes] = collections.deque()
        self._condition = asyncio.Condition()
        self._done = False
        self._error: BaseException | None = None
        self._task = asyncio.ensure_future(self._pump())

    async def _pump(self) -> None:
        try:
            while chunk := await self._stream.read(OUTPUT_READ_BYTES):
                async with self._condition:
                    self._chunks.append(chunk)
                    self._condition.notify_all()
        except (OSError, asyncssh.Error) as exc:
            self._error = _attached_error(exc)
        finally:
            async with self._condition:
                self._done = True
                self._condition.notify_all()

    @property
    def error(self) -> BaseException | None:
        """Why the stream ended early, if the connection was lost."""
        return self._error

    async def finished(self) -> None:
        await asyncio.wait({self._task})

    def chunks(self) -> AsyncIterator[bytes]:
        return self

    def __aiter__(self) -> "_Drain":
        return self

    async def __anext__(self) -> bytes:
        # The chunks stay here, not in the reader, so a read cancelled while it
        # waits loses nothing and the next read carries on.
        async with self._condition:
            await self._condition.wait_for(lambda: bool(self._chunks) or self._done)
            if self._chunks:
                return self._chunks.popleft()
        if self._error is not None:
            raise self._error
        raise StopAsyncIteration


_SIGNAL_NUMBERS = {
    "HUP": 1, "INT": 2, "QUIT": 3, "ILL": 4, "ABRT": 6, "FPE": 8, "KILL": 9,
    "USR1": 10, "SEGV": 11, "USR2": 12, "PIPE": 13, "ALRM": 14, "TERM": 15,
}


def _no_stdin() -> io.UnsupportedOperation:
    return io.UnsupportedOperation(
        "this process has no stdin: start it with pty=True (stdin=True needs a "
        "channel that supports it); or pass input as files, arguments or "
        "environment variables"
    )


def _attached_error(error: BaseException) -> ConnectionError:
    return ConnectionError(
        "the connection of a process with a PTY was lost; its state is unknown. "
        "Use pty=False for reconnectable unattended commands"
        + (f": {error}" if str(error) else "")
    )


def _consume(task: "asyncio.Future[None]") -> None:
    with suppress(asyncio.CancelledError, Exception):
        task.result()


