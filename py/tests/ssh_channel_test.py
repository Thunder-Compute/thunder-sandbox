from __future__ import annotations

import asyncio
import contextlib
import io
import os
import shlex
import shutil
import subprocess
import tempfile
import unittest
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from unittest import mock

import asyncssh

from thunder_sandbox._common.exceptions import (
    ConnectionError,
    InvalidRequestError,
    NotFoundError,
    UnsupportedFeatureError,
)
from thunder_sandbox._common.types import (
    NetworkPolicy,
    Resources,
    SandboxInfo,
    SandboxStatus,
    _SSHEndpoint,
)
from thunder_sandbox.channels import _jobs, _ssh_base
from thunder_sandbox.channels._jobs import JobSpec, JobState, JobStatus, RemoteJobPaths
from thunder_sandbox.channels._ssh import SSHConnectionManager
from thunder_sandbox.channels._ssh_base import _AttachedHandle, _exec_status, _JobHandle
from thunder_sandbox.channels.spec import (
    ExecRequest,
    ExecState,
    ExitReason,
    UploadRequest,
)
from thunder_sandbox.channels.ssh_channel import SSHChannel
from thunder_sandbox.channels.ssh_docker_channel import SSHDockerChannel
from thunder_sandbox.channels.ssh_host_channel import SSHHostChannel

KINDS = (SSHChannel, SSHDockerChannel, SSHHostChannel)

EXEC_ID = "a" * 32


def info(**changes: object) -> SandboxInfo:
    fields: dict[str, object] = dict(
        id="sbx-test",
        name="test",
        status=SandboxStatus.READY,
        resources=Resources(cpu=4, memory_gib=32, storage_gib=50),
        network_policy=NetworkPolicy("open"),
        created_at=datetime.now(timezone.utc),
        _ssh=_SSHEndpoint("sandbox.example", 22, "root"),
        image_id="image",
    )
    fields.update(changes)
    return SandboxInfo(**fields)  # type: ignore[arg-type]


def channel() -> SSHChannel:
    return SSHChannel(mock.Mock(), info)


class SupportTest(unittest.IsolatedAsyncioTestCase):
    async def test_every_channel_accepts_an_all_default_request(self) -> None:
        for kind in KINDS:
            ssh = kind(mock.Mock(), info)
            ssh._start_job = mock.AsyncMock(return_value="started")  # type: ignore[method-assign]
            with self.subTest(kind=kind.__name__):
                self.assertEqual(await ssh.exec(ExecRequest(EXEC_ID, ("true",))), "started")
                # The defaults, spelled out, are the same request.
                explicit = ExecRequest(
                    EXEC_ID, ("true",), umask=0o022, grace_period_sec=5.0, timeout_sec=None
                )
                self.assertEqual(await ssh.exec(explicit), "started")

    async def test_refuses_what_the_ssh_channels_cannot_honour(self) -> None:
        refused = [
            (ExecRequest(EXEC_ID, ("true",), umask=0o077), "only supports umask=18"),
            (ExecRequest(EXEC_ID, ("true",), umask=0o002), "only supports umask=18"),
            (ExecRequest(EXEC_ID, ("true",), timeout_sec=30), "no deadline"),
            (ExecRequest(EXEC_ID, ("true",), grace_period_sec=1), "grace_period_sec=5.0"),
            (ExecRequest(EXEC_ID, ("cat",), stdin=True), "/dev/null as stdin"),
        ]
        for kind in KINDS:
            ssh = kind(mock.Mock(), info)
            ssh._start_job = mock.AsyncMock()  # type: ignore[method-assign]
            for request, message in refused:
                with self.subTest(kind=kind.__name__, request=request):
                    with self.assertRaisesRegex(UnsupportedFeatureError, message):
                        await ssh.exec(request)
            ssh._start_job.assert_not_awaited()  # type: ignore[attr-defined]
            with self.assertRaises(UnsupportedFeatureError):
                await ssh.upload(UploadRequest(Path("x"), "/x", user=0))
            with self.assertRaises(UnsupportedFeatureError):
                await ssh.upload(UploadRequest(Path("x"), "/x", user="ubuntu", group="ubuntu"))

    async def test_only_the_host_channel_refuses_a_user(self) -> None:
        for kind in (SSHChannel, SSHDockerChannel):
            ssh = kind(mock.Mock(), info)
            ssh._start_job = mock.AsyncMock(return_value="started")  # type: ignore[method-assign]
            await ssh.exec(ExecRequest(EXEC_ID, ("id",), user="agent", group=1000))
        host = SSHHostChannel(mock.Mock(), info)
        with self.assertRaisesRegex(UnsupportedFeatureError, "runs commands as its default user"):
            await host.exec(ExecRequest(EXEC_ID, ("id",), user="agent"))

    def test_terminate_grace_period_is_checked_like_exec(self) -> None:
        for kind in KINDS:
            ssh = kind(mock.Mock(), info)
            with self.subTest(kind=kind.__name__):
                ssh.check_grace_period(None)
                ssh.check_grace_period(5)
                with self.assertRaisesRegex(UnsupportedFeatureError, "grace_period_sec"):
                    ssh.check_grace_period(0)
                with self.assertRaises(InvalidRequestError):
                    ssh.check_grace_period(-1)


class CommandTest(unittest.TestCase):
    def test_command_sets_umask_workdir_env_and_user(self) -> None:
        command = channel()._command(ExecRequest(
            EXEC_ID, ("python", "train.py", "a b"),
            workdir="/work dir",
            env={"MODEL": "x y"},
            user="agent",
            group=1000,
        ))
        self.assertTrue(command.startswith("umask 0022; cd '/work dir' && "))
        argv = shlex.split(command.split(" && ", 1)[1])
        self.assertEqual(argv[:2], ["sh", "-c"])
        self.assertEqual(argv[3:5], ["sh", "agent:1000"])
        self.assertEqual(argv[5:], ["env", "MODEL=x y", "python", "train.py", "a b"])

    def test_command_without_workdir_starts_in_the_image_workdir(self) -> None:
        command = channel()._command(ExecRequest(EXEC_ID, ("pwd",)))
        self.assertTrue(command.startswith(
            "umask 0022; __thunder_workdir=$(cat /run/thunder_seed/vmroot/workdir"
        ))
        self.assertTrue(command.endswith("cd /; pwd"))

    def test_host_commands_set_the_umask_too(self) -> None:
        command = SSHHostChannel(mock.Mock(), info)._command(ExecRequest(EXEC_ID, ("touch", "f")))
        self.assertEqual(command, "umask 0022; touch f")

    def test_container_commands_leave_it_to_docker_exec(self) -> None:
        command = SSHDockerChannel(mock.Mock(), info)._command(ExecRequest(EXEC_ID, ("true",)))
        self.assertFalse(command.startswith(_ssh_base.UMASK_PREFIX))
        self.assertTrue(command.startswith("sudo --non-interactive docker exec"))


class KillRequestTest(unittest.TestCase):
    def test_sigkill_is_announced_before_it_is_sent(self) -> None:
        paths = RemoteJobPaths(EXEC_ID)
        for container in (None, "thunder-sandbox"):
            with self.subTest(container=container):
                kill = _jobs.signal_command(paths, signal="KILL", pid=7, container=container)
                marker = kill.index(f"touch -- {paths.kill_request}")
                self.assertLess(marker, kill.index("kill -KILL"))
                term = _jobs.signal_command(paths, signal="TERM", pid=7, container=container)
                self.assertNotIn("kill.request", term)

    def test_the_launcher_does_not_inherit_the_submission_lock(self) -> None:
        command = _jobs.submission_command(spec(), "true", RemoteJobPaths(EXEC_ID))
        self.assertRegex(command, r'nohup setsid sh "\$job/launch.sh" [^\n]* 9>&- &')

    @unittest.skipUnless(os.name == "posix", "needs POSIX process groups and sh")
    def test_the_kill_forms_reach_a_process_group_in_every_sh(self) -> None:
        # dash refuses "kill -TERM -- -PID" ("Illegal number"), so the forms
        # carry no "--".
        shells = [shell for shell in ("dash", "bash", "sh") if shutil.which(shell)]
        for shell in shells:
            with self.subTest(shell=shell):
                group = subprocess.Popen(["sleep", "30"], start_new_session=True)
                self.addCleanup(group.kill)
                alive = _jobs._direct_process_group("TERM").is_alive
                send = _jobs._direct_process_group("TERM").send_signal
                env = {"expected_pid": str(group.pid), "PATH": os.environ["PATH"]}
                run = lambda script: subprocess.run(  # noqa: E731
                    [shell, "-c", script], env=env,
                    capture_output=True, text=True, timeout=10,
                )
                self.assertEqual(run(alive).returncode, 0)
                result = run(send)
                self.assertEqual(result.stderr, "")
                self.assertEqual(group.wait(timeout=5), -15)
                self.assertNotEqual(run(alive).returncode, 0)

    def test_the_launcher_reports_137_once_a_kill_was_requested(self) -> None:
        script = _jobs.launcher_script("true", RemoteJobPaths(EXEC_ID), spec())
        self.assertIn("kill.request ]; then\n        write_status killed 137", script)


class StatusTest(unittest.TestCase):
    def test_job_states_map_to_exec_states(self) -> None:
        cases = [
            (JobStatus(JobState.PREPARED), ExecState.STARTING, None, None),
            (JobStatus(JobState.RUNNING, pid=7), ExecState.RUNNING, None, None),
            (JobStatus(JobState.SUCCEEDED, pid=7, returncode=0), ExecState.ENDED, ExitReason.EXITED, 0),
            (JobStatus(JobState.FAILED, pid=7, returncode=137), ExecState.ENDED, ExitReason.EXITED, 137),
            (JobStatus(JobState.TERMINATED, pid=7, returncode=143), ExecState.ENDED, ExitReason.TERMINATED, 143),
            (
                JobStatus(JobState.FAILED, returncode=137, interrupted=True),
                ExecState.ENDED, ExitReason.INTERRUPTED, None,
            ),
        ]
        for job, state, reason, returncode in cases:
            with self.subTest(job=job):
                status = _exec_status(EXEC_ID, job)
                self.assertEqual((status.state, status.reason, status.returncode), (state, reason, returncode))

    def test_interrupted_flag_is_invisible_to_older_readers(self) -> None:
        encoded = JobStatus(JobState.FAILED, returncode=137, interrupted=True).to_json()
        self.assertIn('"interrupted":true', encoded)
        self.assertEqual(JobStatus.from_json(encoded).interrupted, True)
        # What an SDK from before the flag reads: the same failed status.
        self.assertNotIn("interrupted", JobStatus(JobState.FAILED, returncode=137).to_json())
        with self.assertRaises(ValueError):
            JobStatus(JobState.FAILED, returncode=1, interrupted=True)


class FakeJobChannel:
    """The channel methods a job handle calls, scripted."""

    def __init__(self, statuses: list[JobStatus], output: dict[str, list[bytes]]) -> None:
        self.statuses = statuses
        self.output = {name: b"".join(chunks) for name, chunks in output.items()}
        self.chunk = 4
        self.signals: list[str] = []
        self.cleaned: list[str] = []

    async def _read_status(self, job_id: str, *, deadline: float | None) -> JobStatus:
        return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]

    async def _read_output(self, job_id: str, stream: str, offset: int) -> bytes:
        return self.output[stream][offset:offset + self.chunk]

    async def _signal(self, job_id: str, signal: str, pid: int, container: str | None) -> JobStatus:
        self.signals.append(signal)
        if signal == "KILL":
            self.statuses = [JobStatus(JobState.TERMINATED, pid=pid, returncode=137)]
        return self.statuses[0]

    async def _cleanup(self, job_id: str, container: str | None) -> None:
        self.cleaned.append(job_id)

    def _deadline(self) -> None:
        return None

    def check_grace_period(self, grace_period_sec: float | None) -> None:
        SSHChannel(mock.Mock(), info).check_grace_period(grace_period_sec)


def spec(**changes: object) -> JobSpec:
    return JobSpec(EXEC_ID, ("true",), **changes)  # type: ignore[arg-type]


class JobHandleTest(unittest.IsolatedAsyncioTestCase):
    async def test_streams_read_to_the_end_then_clean_up(self) -> None:
        fake = FakeJobChannel(
            [JobStatus(JobState.RUNNING, pid=7), JobStatus(JobState.SUCCEEDED, pid=7, returncode=0)],
            {"stdout": [b"hello world\n"], "stderr": [b""]},
        )
        handle = _JobHandle(fake, spec(), JobStatus(JobState.RUNNING, pid=7))  # type: ignore[arg-type]
        self.assertEqual(b"".join([chunk async for chunk in handle.stdout()]), b"hello world\n")
        self.assertEqual([chunk async for chunk in handle.stderr()], [])
        self.assertEqual((await handle.wait()).returncode, 0)
        await asyncio.sleep(0)
        self.assertEqual(fake.cleaned, [EXEC_ID])
        with self.assertRaises(RuntimeError):
            handle.stdout()

    async def test_retained_jobs_stay(self) -> None:
        fake = FakeJobChannel([JobStatus(JobState.SUCCEEDED, pid=7, returncode=0)], {"stdout": [], "stderr": []})
        handle = _JobHandle(fake, spec(retain=True), fake.statuses[0])  # type: ignore[arg-type]
        [chunk async for chunk in handle.stdout()]
        [chunk async for chunk in handle.stderr()]
        await handle.wait()
        await asyncio.sleep(0)
        self.assertEqual(fake.cleaned, [])
        await handle.cleanup()
        self.assertEqual(fake.cleaned, [EXEC_ID])

    async def test_terminate_escalates_to_sigkill(self) -> None:
        running = JobStatus(JobState.RUNNING, pid=7)
        fake = FakeJobChannel([running], {"stdout": [], "stderr": []})
        handle = _JobHandle(fake, spec(retain=True), running)  # type: ignore[arg-type]
        with mock.patch.object(_ssh_base, "TERMINATION_GRACE_SECONDS", 0.05):
            status = await handle.terminate()
        self.assertEqual(fake.signals, ["TERM", "KILL"])
        self.assertEqual((status.reason, status.returncode), (ExitReason.TERMINATED, 137))

    async def test_terminate_refuses_another_grace_period_before_signalling(self) -> None:
        running = JobStatus(JobState.RUNNING, pid=7)
        fake = FakeJobChannel([running], {"stdout": [], "stderr": []})
        handle = _JobHandle(fake, spec(retain=True), running)  # type: ignore[arg-type]
        with self.assertRaisesRegex(UnsupportedFeatureError, "grace_period_sec"):
            await handle.terminate(1.0)
        self.assertEqual(fake.signals, [])

    async def test_a_failed_read_resumes_at_the_same_offset(self) -> None:
        fake = FakeJobChannel([JobStatus(JobState.SUCCEEDED, pid=7, returncode=0)],
                              {"stdout": [b"abcdefgh"], "stderr": []})
        reads: list[int] = []
        original = fake._read_output

        async def flaky(job_id: str, stream: str, offset: int) -> bytes:
            reads.append(offset)
            if offset == 4 and reads.count(4) == 1:
                raise ConnectionError("lost")
            return await original(job_id, stream, offset)

        fake._read_output = flaky  # type: ignore[method-assign]
        handle = _JobHandle(fake, spec(retain=True), fake.statuses[0])  # type: ignore[arg-type]
        stream = handle.stdout()
        self.assertEqual(await stream.__anext__(), b"abcd")
        with self.assertRaises(ConnectionError):
            await stream.__anext__()
        self.assertEqual(await stream.__anext__(), b"efgh")
        self.assertEqual(reads, [0, 4, 4])

    async def test_durable_jobs_have_no_stdin_or_terminal(self) -> None:
        fake = FakeJobChannel([JobStatus(JobState.RUNNING, pid=7)], {"stdout": [], "stderr": []})
        handle = _JobHandle(fake, spec(retain=True), fake.statuses[0])  # type: ignore[arg-type]
        with self.assertRaises(io.UnsupportedOperation):
            await handle.write_stdin(b"x")
        with self.assertRaises(io.UnsupportedOperation):
            await handle.resize(40, 120)

    async def test_attach_refuses_a_bad_id(self) -> None:
        with self.assertRaises(InvalidRequestError):
            await channel().attach("../../etc")


class FakeReader:
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = list(chunks)

    async def read(self, n: int) -> bytes:
        await asyncio.sleep(0)
        return self.chunks.pop(0) if self.chunks else b""


class AttachedStartTest(unittest.IsolatedAsyncioTestCase):
    async def start_failing_with(self, error: BaseException, *, closed: bool = False) -> mock.Mock:
        sandbox_channel = channel()
        connection = mock.Mock()
        connection.is_closed.return_value = closed
        connection.create_process = mock.AsyncMock(side_effect=error)
        sandbox_channel._connect = mock.AsyncMock(return_value=connection)  # type: ignore[method-assign]
        sandbox_channel._manager.discard = mock.AsyncMock()  # type: ignore[method-assign]
        with self.assertRaises(ConnectionError):
            await sandbox_channel.exec(ExecRequest("a" * 32, ("bash",), pty=True))
        return sandbox_channel._manager.discard

    async def test_a_refused_session_keeps_the_shared_connection(self) -> None:
        refused = asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "no more sessions")
        (await self.start_failing_with(refused)).assert_not_awaited()

    async def test_a_broken_connection_is_replaced(self) -> None:
        (await self.start_failing_with(ConnectionResetError())).assert_awaited_once()
        refused = asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "closing")
        (await self.start_failing_with(refused, closed=True)).assert_awaited_once()


class PtyStartTest(unittest.IsolatedAsyncioTestCase):
    def starting(self, kind: type = SSHChannel) -> tuple[object, mock.Mock, dict[str, asyncio.Future[None]]]:
        sandbox_channel = kind(mock.Mock(), info)
        connection = mock.Mock()
        connection.is_closed.return_value = False
        closers: dict[str, asyncio.Future[None]] = {}

        async def create_process(command: str, **options: object) -> mock.Mock:
            process = mock.Mock(exit_status=None, exit_signal=None)
            process.stdout = FakeReader([])
            process.stderr = FakeReader([])
            done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            closers[str(len(closers))] = done
            process.wait_closed = lambda: asyncio.shield(done)
            process.command, process.options = command, options
            return process

        connection.create_process = mock.AsyncMock(side_effect=create_process)
        sandbox_channel._connect = mock.AsyncMock(return_value=connection)  # type: ignore[attr-defined]
        return sandbox_channel, connection, closers

    async def test_the_terminal_gets_the_requested_size_and_type(self) -> None:
        ssh, connection, _ = self.starting()
        await ssh.exec(ExecRequest(EXEC_ID, ("bash",), pty=True))  # type: ignore[attr-defined]
        await ssh.exec(ExecRequest(  # type: ignore[attr-defined]
            "b" * 32, ("bash",), pty=True, pty_rows=50, pty_cols=200, pty_term="vt100"
        ))
        first, second = (call.kwargs for call in connection.create_process.await_args_list)
        self.assertEqual((first["term_type"], first["term_size"]), ("xterm-256color", (80, 24)))
        self.assertEqual((second["term_type"], second["term_size"]), ("vt100", (200, 50)))

    async def test_a_container_gets_term_unless_env_sets_it(self) -> None:
        ssh, connection, _ = self.starting(SSHDockerChannel)
        await ssh.exec(ExecRequest(EXEC_ID, ("bash",), pty=True, pty_term="vt100"))  # type: ignore[attr-defined]
        await ssh.exec(ExecRequest(  # type: ignore[attr-defined]
            "b" * 32, ("bash",), pty=True, env={"TERM": "dumb"}
        ))
        first, second = (call.args[0] for call in connection.create_process.await_args_list)
        self.assertIn("--env TERM=vt100", first)
        self.assertIn("--env TERM=dumb", second)
        self.assertNotIn("TERM=xterm-256color", second)

    async def test_at_most_eight_pty_processes_per_handle(self) -> None:
        ssh, connection, closers = self.starting()
        for index in range(_ssh_base.MAX_PTY_PROCESSES):
            await ssh.exec(ExecRequest(f"{index + 1:032x}", ("bash",), pty=True))  # type: ignore[attr-defined]
        with self.assertRaisesRegex(UnsupportedFeatureError, "at most 8 PTY processes"):
            await ssh.exec(ExecRequest("f" * 32, ("bash",), pty=True))  # type: ignore[attr-defined]
        self.assertEqual(connection.create_process.await_count, 8)
        closers["0"].set_result(None)  # one ends, and its place frees once that's seen
        async def freed() -> None:
            while ssh._pty_processes == _ssh_base.MAX_PTY_PROCESSES:  # type: ignore[attr-defined]
                await asyncio.sleep(0)
        await asyncio.wait_for(freed(), 1)
        await ssh.exec(ExecRequest("f" * 32, ("bash",), pty=True))  # type: ignore[attr-defined]
        self.assertEqual(connection.create_process.await_count, 9)

    async def test_a_failed_start_frees_its_place(self) -> None:
        ssh, connection, _ = self.starting()
        connection.create_process.side_effect = ConnectionResetError()
        ssh._manager.discard = mock.AsyncMock()  # type: ignore[attr-defined]
        for _ in range(_ssh_base.MAX_PTY_PROCESSES + 2):
            with self.assertRaises(ConnectionError):
                await ssh.exec(ExecRequest(EXEC_ID, ("bash",), pty=True))  # type: ignore[attr-defined]
        self.assertEqual(ssh._pty_processes, 0)  # type: ignore[attr-defined]


class AttachedHandleTest(unittest.IsolatedAsyncioTestCase):
    def process(self, **changes: object) -> mock.Mock:
        process = mock.Mock(**{"exit_status": None, "exit_signal": None, **changes})
        process.stdout = FakeReader([b"a", b"b"])
        process.stderr = FakeReader([])
        process.wait_closed = mock.AsyncMock()
        process.stdin.drain = mock.AsyncMock()
        return process

    async def test_drains_output_and_reports_exit(self) -> None:
        process = self.process()
        handle = _AttachedHandle(channel(), EXEC_ID, process)
        self.assertIs((await handle.poll()).state, ExecState.RUNNING)
        process.exit_status = 5
        self.assertEqual((await handle.wait()).returncode, 5)
        self.assertEqual(b"".join([chunk async for chunk in handle.stdout()]), b"ab")

    async def test_a_cancelled_read_loses_no_output(self) -> None:
        process = self.process()
        arrived: asyncio.Queue[bytes] = asyncio.Queue()

        async def read(_size: int) -> bytes:
            return await arrived.get()

        process.stdout = mock.Mock(read=read)
        handle = _AttachedHandle(channel(), EXEC_ID, process)
        stdout = handle.stdout()
        await arrived.put(b"first")
        self.assertEqual(await anext(stdout), b"first")
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(anext(stdout), 0.01)  # nothing has arrived yet
        for chunk in (b"second", b"third", b""):
            await arrived.put(chunk)
        self.assertEqual([chunk async for chunk in stdout], [b"second", b"third"])

    async def test_a_signal_reads_as_128_plus_its_number(self) -> None:
        process = self.process(exit_signal=("TERM", False, "", ""))
        self.assertEqual((await _AttachedHandle(channel(), EXEC_ID, process).wait()).returncode, 143)

    async def test_terminate_waits_for_sigterm(self) -> None:
        process = self.process()

        def exit_on_term() -> None:
            process.exit_signal = ("TERM", False, "", "")

        process.terminate.side_effect = exit_on_term
        handle = _AttachedHandle(channel(), EXEC_ID, process)
        status = await handle.terminate()
        self.assertEqual((status.reason, status.returncode), (ExitReason.TERMINATED, 143))
        process.kill.assert_not_called()

    async def test_terminate_kills_after_the_grace_period(self) -> None:
        process = self.process()
        closed = asyncio.Event()

        async def wait_closed() -> None:
            await closed.wait()

        def die() -> None:
            process.exit_signal = ("KILL", False, "", "")
            closed.set()

        process.wait_closed = wait_closed
        process.kill.side_effect = die
        handle = _AttachedHandle(channel(), EXEC_ID, process)
        with mock.patch.object(_ssh_base, "TERMINATION_GRACE_SECONDS", 0.05):
            status = await handle.terminate()
        process.terminate.assert_called_once()
        process.kill.assert_called_once()
        self.assertEqual((status.reason, status.returncode), (ExitReason.TERMINATED, 137))

    async def test_terminating_an_ended_process_sends_nothing(self) -> None:
        process = self.process(exit_status=0)
        status = await _AttachedHandle(channel(), EXEC_ID, process).terminate()
        self.assertEqual((status.reason, status.returncode), (ExitReason.EXITED, 0))
        process.terminate.assert_not_called()

    async def test_resize(self) -> None:
        process = self.process()
        handle = _AttachedHandle(channel(), EXEC_ID, process)
        await handle.resize(40, 120)
        process.change_terminal_size.assert_called_once_with(120, 40)
        with self.assertRaises(InvalidRequestError):
            await handle.resize(0, 120)

    async def test_stdin_and_cleanup(self) -> None:
        process = self.process()
        handle = _AttachedHandle(channel(), EXEC_ID, process)
        await handle.write_stdin(b"x")
        process.stdin.write.assert_called_once_with(b"x")
        await handle.close_stdin()
        process.stdin.write_eof.assert_called_once()
        with self.assertRaises(io.UnsupportedOperation):
            await handle.cleanup()


# ------------------------------------------------------------ real job protocol


class _LocalCompleted:
    def __init__(self, returncode: int | None, stdout: object, stderr: object) -> None:
        self.returncode, self.stdout, self.stderr = returncode, stdout, stderr
        self.exit_status = returncode


class _LocalWriter:
    def __init__(self, stream: asyncio.StreamWriter) -> None:
        self._stream = stream

    def write(self, data: bytes) -> None:
        self._stream.write(data)

    async def drain(self) -> None:
        await self._stream.drain()

    def write_eof(self) -> None:
        self._stream.close()


class _LocalProcess:
    """An asyncssh process, played by a local one."""

    def __init__(self, process: asyncio.subprocess.Process) -> None:
        self._process = process
        self.stdin = _LocalWriter(process.stdin) if process.stdin is not None else None
        self.stdout = process.stdout
        self.stderr = process.stderr

    async def wait(self) -> _LocalCompleted:
        await self._process.wait()
        return _LocalCompleted(self._process.returncode, None, None)

    @property
    def exit_status(self) -> int | None:
        return self._process.returncode

    def close(self) -> None:
        if self._process.returncode is None:
            self._process.kill()
        # Closed now, on its loop, rather than when collected after the loop ends.
        self._process._transport.close()  # type: ignore[attr-defined]


class LocalConnection:
    """Runs a channel's SSH commands with this machine's shell, as a VM would."""

    def __init__(self) -> None:
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None

    async def create_process(self, command: str, *, encoding: str | None = None,
                             stdin: object = None) -> "_LocalProcess":
        process = await asyncio.create_subprocess_exec(
            "sh", "-c", command,
            stdin=asyncio.subprocess.DEVNULL if stdin is asyncssh.DEVNULL else asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        return _LocalProcess(process)

    async def run(self, command: str, *, input: str | None = None, check: bool = False,
                  encoding: str | None = "utf-8") -> _LocalCompleted:
        # A thread, not asyncio's subprocesses: the job launchers this starts
        # outlive the command, which confuses asyncio's child watcher.
        completed = await asyncio.to_thread(
            subprocess.run, ["sh", "-c", command],
            input=input.encode() if input is not None else None,
            capture_output=True, timeout=60,
        )
        stdout, stderr = completed.stdout, completed.stderr
        if encoding is not None:
            return _LocalCompleted(completed.returncode, stdout.decode(encoding), stderr.decode(encoding))
        return _LocalCompleted(completed.returncode, stdout, stderr)


HAS_JOB_TOOLS = all(shutil.which(tool) for tool in ("flock", "setsid", "nohup", "setpriv"))


@unittest.skipUnless(os.name == "posix" and HAS_JOB_TOOLS, "needs a Linux shell with util-linux")
class RealJobProtocolTest(unittest.IsolatedAsyncioTestCase):
    """Runs the real launcher, status, signal and output commands in a local shell."""

    async def asyncSetUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        self.boot_id = self.root / "boot_id"
        self.boot_id.write_text("boot-1\n")
        patches = [
            mock.patch.object(_jobs, "JOB_ROOT", PurePosixPath(self.root / "jobs")),
            mock.patch.object(_jobs, "_BOOT_ID", str(self.boot_id)),
            mock.patch.object(_jobs.RemoteJobPaths, "__init__", _paths_under(self.root / "jobs")),
            # The VM's image workdir file does not exist here; / is the fallback.
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.channel = SSHChannel(mock.Mock(), lambda: info(expires_at=None))
        connection = LocalConnection()
        self.channel._manager = SSHConnectionManager(mock.AsyncMock(return_value=connection))
        self.addCleanup(shutil.rmtree, self.root, True)

    def request(self, *argv: str, **changes: object) -> ExecRequest:
        return ExecRequest(os.urandom(16).hex(), argv, **changes)  # type: ignore[arg-type]

    async def read(self, stream: AsyncIterator[bytes]) -> bytes:
        return b"".join([chunk async for chunk in stream])

    async def test_runs_reads_and_cleans_up(self) -> None:
        handle = await self.channel.exec(self.request(
            "sh", "-c", "printf out; printf err >&2; exit 4", workdir=str(self.root)
        ))
        self.assertEqual((await asyncio.wait_for(handle.wait(), 30)).returncode, 4)
        self.assertEqual(await self.read(handle.stdout()), b"out")
        self.assertEqual(await self.read(handle.stderr()), b"err")
        await asyncio.sleep(0.5)
        self.assertFalse((self.root / "jobs" / handle.exec_id).exists())

    async def test_the_umask_is_0022_whatever_the_session_has(self) -> None:
        previous = os.umask(0o077)  # the session that submits the job
        try:
            handle = await self.channel.exec(self.request(
                "sh", "-c", "umask; touch f; stat -c %a f", workdir=str(self.root)
            ))
            self.assertEqual((await asyncio.wait_for(handle.wait(), 30)).returncode, 0)
        finally:
            os.umask(previous)
        self.assertEqual(await self.read(handle.stdout()), b"0022\n644\n")

    async def test_attach_finds_a_retained_job(self) -> None:
        request = self.request("sh", "-c", "sleep 0.3; echo later", retain=True)
        await self.channel.exec(request)
        again = await self.channel.attach(request.exec_id)
        self.assertEqual((await again.wait()).returncode, 0)
        self.assertEqual(b"".join([chunk async for chunk in again.stdout()]), b"later\n")
        await again.cleanup()
        with self.assertRaises(NotFoundError):
            await self.channel.attach(request.exec_id)

    async def test_a_resent_submission_does_not_wait_for_the_running_job(self) -> None:
        # The job once inherited the submission lock and held it for its
        # whole run: a resent exec waited 15 s for it, then failed.
        request = self.request("sh", "-c", "sleep 30", retain=True)
        handle = await self.channel.exec(request)
        again = await asyncio.wait_for(self.channel.exec(request), 10)
        self.assertIs((await again.poll()).state, ExecState.RUNNING)
        await handle.terminate()
        await handle.cleanup()

    async def test_terminate_stops_a_process_that_ignores_sigterm(self) -> None:
        handle = await self.channel.exec(self.request(
            "sh", "-c", "trap '' TERM; sleep 30", retain=True
        ))
        with mock.patch.object(_ssh_base, "TERMINATION_GRACE_SECONDS", 0.5):
            status = await handle.terminate()
        self.assertEqual((status.reason, status.returncode), (ExitReason.TERMINATED, 137))
        await handle.cleanup()

    async def kill_all_but_the_launcher(self, handle: object, *, announce_kill: bool) -> object:
        """What terminating a container job does: the launcher on the VM
        outlives the kill, which reaches only the processes it supervises."""
        status = await handle.poll()  # type: ignore[attr-defined]
        self.assertIs(status.state, ExecState.RUNNING)
        launcher = handle._status.pid  # type: ignore[attr-defined]
        paths = RemoteJobPaths(handle.exec_id, PurePosixPath(self.root / "jobs"))  # type: ignore[attr-defined]
        Path(paths.termination_request).touch()
        if announce_kill:
            Path(paths.kill_request).touch()
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit() or int(entry.name) == launcher:
                continue
            try:
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            except OSError:
                continue
            if int(fields[2]) == launcher:  # its process group
                with contextlib.suppress(ProcessLookupError):
                    os.kill(int(entry.name), 9)
        return await asyncio.wait_for(handle.wait(), 30)  # type: ignore[attr-defined]

    async def test_a_surviving_launcher_reports_a_kill_as_137(self) -> None:
        handle = await self.channel.exec(self.request("sh", "-c", "trap '' TERM; sleep 30", retain=True))
        await asyncio.sleep(0.3)
        status = await self.kill_all_but_the_launcher(handle, announce_kill=True)
        self.assertEqual((status.reason, status.returncode), (ExitReason.TERMINATED, 137))  # type: ignore[attr-defined]
        await handle.cleanup()

    async def test_without_the_marker_it_reports_143_as_before(self) -> None:
        handle = await self.channel.exec(self.request("sh", "-c", "trap '' TERM; sleep 30", retain=True))
        await asyncio.sleep(0.3)
        status = await self.kill_all_but_the_launcher(handle, announce_kill=False)
        self.assertEqual((status.reason, status.returncode), (ExitReason.TERMINATED, 143))  # type: ignore[attr-defined]
        await handle.cleanup()

    async def test_a_restart_interrupts_the_job(self) -> None:
        handle = await self.channel.exec(self.request("sleep", "30", retain=True))
        status = await handle.poll()
        self.assertIs(status.state, ExecState.RUNNING)
        # A new boot, with the job's supervisor gone as a reboot leaves it.
        pid = handle._status.pid  # type: ignore[attr-defined]
        os.killpg(pid, 9)
        self.boot_id.write_text("boot-2\n")
        await asyncio.sleep(0.3)
        status = await handle.wait()
        self.assertEqual((status.reason, status.returncode), (ExitReason.INTERRUPTED, None))
        await handle.cleanup()

    async def test_discarded_output_and_unknown_user(self) -> None:
        handle = await self.channel.exec(self.request(
            "echo", "hi", capture_stdout=False, user="no-such-user-x"
        ))
        self.assertEqual((await asyncio.wait_for(handle.wait(), 30)).returncode, 1)
        self.assertEqual(await self.read(handle.stdout()), b"")
        self.assertIn(b"unable to find user", await self.read(handle.stderr()))


def _paths_under(root: Path):  # type: ignore[no-untyped-def]
    original = RemoteJobPaths.__init__

    def init(self, job_id: str, root_: PurePosixPath = PurePosixPath(root)) -> None:  # type: ignore[no-untyped-def]
        original(self, job_id, PurePosixPath(root))

    return init


class NetworkHookTest(unittest.IsolatedAsyncioTestCase):
    def recording(self, kind: type, *returncodes: int) -> tuple[object, list[str]]:
        ssh = kind(mock.Mock(), info)
        commands: list[str] = []
        codes = list(returncodes)

        async def run(command: str, *, name: str, check: bool = True, **_: object) -> object:
            self.assertFalse(check, "a flush is best effort")
            commands.append(command)
            return mock.Mock(returncode=codes.pop(0) if codes else 0)

        ssh._run = run  # type: ignore[attr-defined]
        return ssh, commands

    async def test_vm_and_image_less_sandboxes_flush_the_guest(self) -> None:
        for kind in (SSHChannel, SSHHostChannel):
            ssh, commands = self.recording(kind, 1)  # even a failed flush is fine
            await ssh.after_network_policy_change()  # type: ignore[attr-defined]
            self.assertEqual(commands, ["sudo --non-interactive resolvectl flush-caches"])

    async def test_containers_flush_the_container_then_the_guest(self) -> None:
        ssh, commands = self.recording(SSHDockerChannel, 1, 0, 0)
        await ssh.after_network_policy_change()  # type: ignore[attr-defined]
        self.assertEqual(len(commands), 3)
        self.assertIn("thunder-sandbox resolvectl flush-caches", commands[0])
        self.assertIn("thunder-sandbox sudo --non-interactive resolvectl flush-caches", commands[1])
        self.assertEqual(commands[2], "sudo --non-interactive resolvectl flush-caches")
        ssh, commands = self.recording(SSHDockerChannel, 0, 0)
        await ssh.after_network_policy_change()  # type: ignore[attr-defined]
        self.assertEqual(len(commands), 2)  # no sudo retry once the container's flush works


class HomeTest(unittest.IsolatedAsyncioTestCase):
    async def test_relative_paths_resolve_from_home_read_once(self) -> None:
        host = SSHHostChannel(mock.Mock(), info)
        host._run = mock.AsyncMock(return_value=mock.Mock(stdout="/home/ubuntu"))  # type: ignore[method-assign]
        self.assertEqual(await host.absolute("work/out"), "/home/ubuntu/work/out")
        self.assertEqual(await host.absolute("/etc/hosts"), "/etc/hosts")
        self.assertEqual(await host.absolute("."), "/home/ubuntu/.")
        host._run.assert_awaited_once()  # type: ignore[attr-defined]

    async def test_no_home_means_root(self) -> None:
        host = SSHHostChannel(mock.Mock(), info)
        host._run = mock.AsyncMock(return_value=mock.Mock(stdout=""))  # type: ignore[method-assign]
        self.assertEqual(await host.home(), "/")

    async def test_other_channels_resolve_from_the_root(self) -> None:
        self.assertFalse(hasattr(SSHChannel(mock.Mock(), info), "home"))
        for channel in (SSHChannel(mock.Mock(), info), SSHDockerChannel(mock.Mock(), info)):
            self.assertEqual(await channel.absolute("work/out"), "/work/out")
            self.assertEqual(await channel.absolute("/etc/hosts"), "/etc/hosts")


class SharedConnectionTest(unittest.IsolatedAsyncioTestCase):
    """One connection serves every operation, so one session's failure keeps it."""

    def manager(self, *connections: object) -> tuple[SSHConnectionManager, mock.AsyncMock]:
        opened = mock.AsyncMock(side_effect=list(connections))
        manager = SSHConnectionManager(opened, sleep=mock.AsyncMock(), jitter=lambda _a, _b: 0.0)
        return manager, opened

    async def test_a_refused_session_keeps_the_connection(self) -> None:
        import asyncssh

        live = mock.Mock(is_closed=mock.Mock(return_value=False))
        manager, opened = self.manager(live)
        attempts = 0

        async def operation(connection: object) -> str:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise asyncssh.ChannelOpenError(asyncssh.OPEN_RESOURCE_SHORTAGE, "too many sessions")
            return "done"

        self.assertEqual(await manager.run(operation, name="op"), "done")
        self.assertEqual(opened.await_count, 1)
        live.close.assert_not_called()

    async def test_any_error_on_a_connection_that_closed_is_retried(self) -> None:
        state = {"closed": False}
        first = mock.Mock(is_closed=mock.Mock(side_effect=lambda: state["closed"]))
        second = mock.Mock(is_closed=mock.Mock(return_value=False))
        manager, opened = self.manager(first, second)

        async def operation(connection: object) -> str:
            if connection is first:
                state["closed"] = True
                raise AssertionError("AsyncSSH opened a session on a closed connection")
            return "done"

        self.assertEqual(await manager.run(operation, name="op"), "done")
        self.assertEqual(opened.await_count, 2)

    async def test_an_unrelated_error_on_a_live_connection_is_raised(self) -> None:
        live = mock.Mock(is_closed=mock.Mock(return_value=False))
        manager, _ = self.manager(live)

        async def operation(connection: object) -> str:
            raise AssertionError("a bug, not a lost connection")

        with self.assertRaises(AssertionError):
            await manager.run(operation, name="op")


if __name__ == "__main__":
    unittest.main()
