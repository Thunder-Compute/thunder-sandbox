from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import tempfile
import unittest
from collections.abc import AsyncIterator
from pathlib import Path

from thunder_sandbox._common.exceptions import (
    InvalidRequestError,
    NotFoundError,
    SandboxFailedError,
    UnsupportedFeatureError,
)
from thunder_sandbox.channels import _image_command
from thunder_sandbox.channels import (
    SUPPORTED,
    ExecHandle,
    ExecutionChannel,
    Fixed,
    Unsupported,
    field_default,
    optional_fields,
)
from thunder_sandbox.channels.channel import Rule
from thunder_sandbox.channels.spec import (
    IMAGE_COMMAND_ID,
    DownloadRequest,
    ExecRequest,
    ExecState,
    ExecStatus,
    ExitReason,
    TransferOptions,
    TransferResult,
    UploadRequest,
)

EXEC_ID = "1" * 32


def table(request_type: type, **rules: Rule) -> dict[str, Rule]:
    """Everything supported, except the dotted paths given (``__`` for ``.``)."""
    result: dict[str, Rule] = {path: SUPPORTED for path in optional_fields(request_type)}
    result.update({key.replace("__", "."): rule for key, rule in rules.items()})
    return result


class FakeChannel(ExecutionChannel):
    name = "fake"
    kind = "a fake sandbox"
    exec_support = table(
        ExecRequest,
        umask=Fixed(0o022),
        group=Unsupported("only a user can be chosen"),
        env=Unsupported(),
        retain=Unsupported(),
        grace_period_sec=Fixed(5.0),
    )
    upload_support = table(UploadRequest, user=Unsupported(), options__timeout_sec=Unsupported())
    download_support = table(DownloadRequest)

    def __init__(self) -> None:
        self.started: dict[str, FakeHandle] = {}

    async def _exec(self, request: ExecRequest) -> ExecHandle:
        return self.started.setdefault(request.exec_id, FakeHandle(request.exec_id, b"a\nb"))

    async def _attach(self, exec_id: str) -> ExecHandle:
        try:
            return self.started[exec_id]
        except KeyError:
            raise NotFoundError(exec_id) from None

    async def _upload(self, request: UploadRequest) -> TransferResult:
        return TransferResult(request.destination)

    async def _download(self, request: DownloadRequest) -> TransferResult:
        return TransferResult(str(request.local_path))

    async def after_network_policy_change(self) -> None:
        return None

    async def close(self) -> None:
        return None


class FakeHandle(ExecHandle):
    def __init__(self, exec_id: str, output: bytes) -> None:
        self._exec_id = exec_id
        self._output = output
        self.stdin = b""
        self.grace_period_sec: float | None = None

    @property
    def exec_id(self) -> str:
        return self._exec_id

    async def stdout(self) -> AsyncIterator[bytes]:
        for line in self._output.splitlines(keepends=True):
            yield line

    async def stderr(self) -> AsyncIterator[bytes]:
        return
        yield b""

    async def write_stdin(self, data: bytes) -> None:
        self.stdin += data

    async def close_stdin(self) -> None:
        return None

    async def resize(self, rows: int, cols: int) -> None:
        self.window = (rows, cols)

    async def poll(self) -> ExecStatus:
        return ExecStatus(self._exec_id, ExecState.RUNNING)

    async def wait(self) -> ExecStatus:
        return ExecStatus(self._exec_id, ExecState.ENDED, reason=ExitReason.EXITED, returncode=0)

    async def terminate(self, grace_period_sec: float | None = None) -> ExecStatus:
        self.grace_period_sec = grace_period_sec
        return ExecStatus(
            self._exec_id, ExecState.ENDED, reason=ExitReason.TERMINATED, returncode=143
        )

    async def cleanup(self) -> None:
        return None


class SupportTableTest(unittest.TestCase):
    def test_exec_fields_are_flat(self) -> None:
        self.assertEqual(
            optional_fields(ExecRequest),
            [
                "workdir", "env", "user", "group", "umask", "pty", "pty_rows", "pty_cols",
                "pty_term", "stdin", "capture_stdout", "capture_stderr", "retain", "timeout_sec",
                "grace_period_sec",
            ],
        )

    def test_transfer_fields(self) -> None:
        self.assertEqual(
            sorted(optional_fields(UploadRequest)),
            sorted(
                ["options.contents_only", "options.timeout_sec", "user", "group"]
            ),
        )

    def test_defaults(self) -> None:
        self.assertEqual(field_default(ExecRequest, "umask"), 0o022)
        self.assertEqual(field_default(ExecRequest, "env"), {})
        self.assertEqual(field_default(ExecRequest, "grace_period_sec"), 5.0)
        self.assertIs(field_default(UploadRequest, "options.contents_only"), False)
        self.assertIsNone(field_default(DownloadRequest, "options.timeout_sec"))

    def test_incomplete_table_is_refused_at_definition(self) -> None:
        with self.assertRaisesRegex(TypeError, "missing umask"):
            class Broken(FakeChannel):
                exec_support = {k: v for k, v in FakeChannel.exec_support.items() if k != "umask"}

    def test_unknown_field_is_refused_at_definition(self) -> None:
        with self.assertRaisesRegex(TypeError, "unknown no_such_field"):
            class Broken(FakeChannel):
                exec_support = {**FakeChannel.exec_support, "no_such_field": SUPPORTED}

    def test_fixed_value_must_be_the_default(self) -> None:
        with self.assertRaisesRegex(TypeError, "umask is Fixed.*default is 18"):
            class Broken(FakeChannel):
                exec_support = {**FakeChannel.exec_support, "umask": Fixed(0o077)}


class ChannelCheckTest(unittest.IsolatedAsyncioTestCase):
    async def test_defaults_pass_on_a_restrictive_channel(self) -> None:
        channel = FakeChannel()
        handle = await channel.exec(ExecRequest(EXEC_ID, ("true",)))
        self.assertEqual(handle.exec_id, EXEC_ID)
        self.assertEqual(len(channel.started), 1)
        await channel.upload(UploadRequest(Path("x"), "/tmp/x"))

    async def test_attach_routes_the_image_command(self) -> None:
        # A channel that doesn't serve the image's command reports it absent.
        with self.assertRaisesRegex(NotFoundError, "no image command"):
            await FakeChannel().attach(IMAGE_COMMAND_ID)

    async def test_handle_streams_wait_terminate_and_attach(self) -> None:
        channel = FakeChannel()
        handle = await channel.exec(ExecRequest(EXEC_ID, ("cat",)))
        self.assertEqual(b"".join([chunk async for chunk in handle.stdout()]), b"a\nb")
        self.assertEqual([chunk async for chunk in handle.stderr()], [])
        await handle.write_stdin(b"x")
        self.assertEqual((await handle.wait()).returncode, 0)
        self.assertEqual((await handle.terminate(0.5)).reason, ExitReason.TERMINATED)
        self.assertIs(await channel.attach(EXEC_ID), handle)
        with self.assertRaises(NotFoundError):
            await channel.attach("2" * 32)

    async def test_fixed_accepts_only_its_value(self) -> None:
        channel = FakeChannel()
        await channel.exec(ExecRequest(EXEC_ID, ("true",), umask=0o022, grace_period_sec=5))
        with self.assertRaisesRegex(UnsupportedFeatureError, "only supports umask=18, got 63"):
            await channel.exec(ExecRequest(EXEC_ID, ("true",), umask=0o077))
        with self.assertRaisesRegex(UnsupportedFeatureError, "grace_period_sec"):
            await channel.exec(ExecRequest(EXEC_ID, ("true",), grace_period_sec=0))

    async def test_unsupported_accepts_only_the_default(self) -> None:
        channel = FakeChannel()
        await channel.exec(ExecRequest(EXEC_ID, ("id",), user=1000))
        with self.assertRaisesRegex(UnsupportedFeatureError, "only a user can be chosen"):
            await channel.exec(ExecRequest(EXEC_ID, ("id",), user=1000, group=1000))
        await channel.exec(ExecRequest(EXEC_ID, ("true",), env={}, retain=False))
        with self.assertRaisesRegex(UnsupportedFeatureError, "env"):
            await channel.exec(ExecRequest(EXEC_ID, ("true",), env={"A": "1"}))
        # False is a value like any other: True is refused, not ignored.
        with self.assertRaisesRegex(UnsupportedFeatureError, "retain"):
            await channel.exec(ExecRequest(EXEC_ID, ("true",), retain=True))

    async def test_nested_transfer_fields(self) -> None:
        channel = FakeChannel()
        await channel.upload(
            UploadRequest(Path("x"), "/tmp/x", options=TransferOptions(contents_only=True))
        )
        with self.assertRaisesRegex(UnsupportedFeatureError, "options.timeout_sec"):
            await channel.upload(
                UploadRequest(Path("x"), "/tmp/x", options=TransferOptions(timeout_sec=5))
            )
        with self.assertRaisesRegex(UnsupportedFeatureError, "does not support user"):
            await channel.upload(UploadRequest(Path("x"), "/tmp/x", user=1000))


class SpecValidationTest(unittest.TestCase):
    def test_exec_request_rules(self) -> None:
        cases = [
            dict(exec_id="nope", args=("true",)),
            dict(exec_id=EXEC_ID, args=()),
            dict(exec_id=EXEC_ID, args="true"),
            dict(exec_id=EXEC_ID, args=("",)),
            dict(exec_id=EXEC_ID, args=("true", "a\x00b")),
            dict(exec_id=EXEC_ID, args=("true",), workdir="relative"),
            dict(exec_id=EXEC_ID, args=("true",), env={"A=B": "1"}),
            dict(exec_id=EXEC_ID, args=("true",), env={"A": None}),
            dict(exec_id=EXEC_ID, args=("true",), group=0),
            dict(exec_id=EXEC_ID, args=("true",), user=True),
            dict(exec_id=EXEC_ID, args=("true",), user=-1),
            dict(exec_id=EXEC_ID, args=("true",), user="a:b"),
            dict(exec_id=EXEC_ID, args=("true",), umask=0o1000),
            dict(exec_id=EXEC_ID, args=("true",), umask=True),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, capture_stderr=False),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, retain=True),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, pty_rows=0),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, pty_cols=65536),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, pty_rows=True),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, pty_term=""),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, pty_term="xterm 256"),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, pty_term="x\nTERM=y"),
            dict(exec_id=EXEC_ID, args=("sh",), pty_rows=50),
            dict(exec_id=EXEC_ID, args=("sh",), pty=True, stdin=True),
            dict(exec_id=EXEC_ID, args=("cat",), stdin="yes"),
            dict(exec_id=EXEC_ID, args=("sh",), pty_term="vt100"),
            dict(exec_id=EXEC_ID, args=("true",), retain="yes"),
            dict(exec_id=EXEC_ID, args=("true",), timeout_sec=0),
            dict(exec_id=EXEC_ID, args=("true",), timeout_sec=float("inf")),
            dict(exec_id=EXEC_ID, args=("true",), grace_period_sec=-1),
            dict(exec_id=EXEC_ID, args=("true",), grace_period_sec=None),
        ]
        for kwargs in cases:
            with self.subTest(kwargs=kwargs), self.assertRaises(InvalidRequestError):
                ExecRequest(**kwargs)  # type: ignore[arg-type]

    def test_env_none_explains_how_to_unset(self) -> None:
        with self.assertRaisesRegex(InvalidRequestError, "env -u A"):
            ExecRequest(EXEC_ID, ("true",), env={"A": None})  # type: ignore[dict-item]

    def test_pty_settings(self) -> None:
        request = ExecRequest(EXEC_ID, ("sh",), pty=True)
        self.assertEqual((request.pty_rows, request.pty_cols, request.pty_term), (24, 80, "xterm-256color"))
        ExecRequest(EXEC_ID, ("sh",), pty=True, pty_rows=50, pty_cols=200, pty_term="screen.xterm-256color")
        ExecRequest(EXEC_ID, ("sh",), pty=False, pty_rows=24, pty_cols=80, pty_term="xterm-256color")

    def test_stdin(self) -> None:
        self.assertFalse(ExecRequest(EXEC_ID, ("cat",)).stdin)
        self.assertTrue(ExecRequest(EXEC_ID, ("cat",), stdin=True).stdin)
        with self.assertRaisesRegex(InvalidRequestError, "stdin requires pty=False"):
            ExecRequest(EXEC_ID, ("cat",), pty=True, stdin=True)

    def test_exec_request_accepts_valid_values(self) -> None:
        request = ExecRequest(
            EXEC_ID, ["python", "-c", "pass"],  # type: ignore[arg-type]  # any sequence is accepted
            workdir="/srv", user="app", group=100,
            umask=0o077, timeout_sec=1.5, grace_period_sec=0,
        )
        self.assertEqual(request.args, ("python", "-c", "pass"))
        self.assertEqual(request.executable, "python")

    def test_exec_request_is_immutable(self) -> None:
        env = {"A": "1"}
        request = ExecRequest(EXEC_ID, ("true",), env=env)
        env["B"] = "2"
        self.assertEqual(dict(request.env), {"A": "1"})
        with self.assertRaises(TypeError):
            request.env["C"] = "3"  # type: ignore[index]

    def test_status_consistency(self) -> None:
        ExecStatus(EXEC_ID, ExecState.ENDED, reason=ExitReason.TERMINATED, returncode=143)
        ExecStatus(EXEC_ID, ExecState.ENDED, reason=ExitReason.TIMED_OUT, returncode=137)
        with self.assertRaises(ValueError):
            ExecStatus(EXEC_ID, ExecState.RUNNING, returncode=0)
        with self.assertRaises(ValueError):
            ExecStatus(EXEC_ID, ExecState.ENDED, reason=ExitReason.EXITED)
        with self.assertRaises(ValueError):
            ExecStatus(EXEC_ID, ExecState.ENDED, reason=ExitReason.TIMED_OUT)

    def test_image_command_keeps_its_last_exit_while_running_again(self) -> None:
        ExecStatus(IMAGE_COMMAND_ID, ExecState.RUNNING, reason=ExitReason.EXITED, returncode=1)
        ExecStatus(IMAGE_COMMAND_ID, ExecState.STARTING, reason=ExitReason.INTERRUPTED)
        ExecStatus(IMAGE_COMMAND_ID, ExecState.STARTING)
        with self.assertRaises(ValueError):
            ExecStatus(EXEC_ID, ExecState.RUNNING, reason=ExitReason.EXITED, returncode=1)
        with self.assertRaises(ValueError):
            ExecStatus(IMAGE_COMMAND_ID, ExecState.ENDED)
        with self.assertRaises(ValueError):
            ExecStatus(IMAGE_COMMAND_ID, ExecState.RUNNING, returncode=1)

    def test_exec_refuses_the_image_command_id(self) -> None:
        with self.assertRaises(InvalidRequestError):
            ExecRequest(IMAGE_COMMAND_ID, ("true",))

    def test_interrupted_has_no_returncode(self) -> None:
        status = ExecStatus(EXEC_ID, ExecState.ENDED, reason=ExitReason.INTERRUPTED)
        self.assertIsNone(status.returncode)
        with self.assertRaises(ValueError):
            ExecStatus(EXEC_ID, ExecState.ENDED, reason=ExitReason.INTERRUPTED, returncode=137)

    def test_transfer_options_rules(self) -> None:
        for kwargs in (
            dict(timeout_sec=0),
            dict(timeout_sec=float("nan")),
            dict(contents_only="yes"),
            dict(contents_only=None),
            dict(recursive=True),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises((InvalidRequestError, TypeError)):
                TransferOptions(**kwargs)  # type: ignore[arg-type]
        TransferOptions(contents_only=True, timeout_sec=0.5)

    def test_upload_rules(self) -> None:
        with self.assertRaises(InvalidRequestError):
            UploadRequest(Path("x"), "relative")
        with self.assertRaises(InvalidRequestError):
            UploadRequest(Path("x"), "/tmp/x", group="staff")

    def test_names_must_be_valid_utf8(self) -> None:
        # A lone surrogate (from a non-UTF-8 byte decoded with
        # surrogateescape) can't cross the wire as a string.
        bad = "na\udcffme"
        with self.assertRaisesRegex(InvalidRequestError, "environment variable name must be valid UTF-8"):
            ExecRequest(EXEC_ID, ("true",), env={bad: "1"})
        with self.assertRaisesRegex(InvalidRequestError, "user must be valid UTF-8"):
            ExecRequest(EXEC_ID, ("true",), user=bad)
        with self.assertRaisesRegex(InvalidRequestError, "group must be valid UTF-8"):
            ExecRequest(EXEC_ID, ("true",), user="root", group=bad)
        ExecRequest(EXEC_ID, ("true",), env={"ÄNDERUNG": "1"}, user="jürgen")


class ImageCommandStatusTest(unittest.TestCase):
    def decode(self, **fields: object) -> tuple[ExecStatus, frozenset[str]]:
        return _image_command._decode_status(json.dumps(fields))

    def test_no_state_yet_reads_as_starting(self) -> None:
        # The supervisor writes its status before it first launches the
        # command, with the state empty or left out.
        for fields in ({}, {"state": ""}, {"state": None}, {"state": "", "stdout_open": True}):
            with self.subTest(fields=fields):
                status, _ = self.decode(**fields)
                self.assertIs(status.state, ExecState.STARTING)
                self.assertIsNone(status.reason)

    def test_an_unknown_state_is_still_refused(self) -> None:
        with self.assertRaisesRegex(SandboxFailedError, "unknown state"):
            self.decode(state="paused")
        with self.assertRaisesRegex(SandboxFailedError, "unknown state"):
            self.decode(state=3)

    def test_ended_with_no_reason_is_interrupted(self) -> None:
        for reason in (None, ""):
            with self.subTest(reason=reason):
                status, _ = self.decode(state="ended", reason=reason)
                self.assertEqual((status.state, status.reason, status.returncode),
                                 (ExecState.ENDED, ExitReason.INTERRUPTED, None))


class _ShellChannel:
    """Runs ``read_command_status``'s command in this machine's shell."""

    _sandbox_id = "sbx-test"

    async def _run(self, command: str, *, name: str, check: bool) -> subprocess.CompletedProcess[str]:
        return await asyncio.to_thread(
            subprocess.run, ["sh", "-c", command], capture_output=True, text=True, timeout=30,
        )


class ReadCommandStatusTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.state = self.root / "command"
        self.spec = self.root / "command.json"

    async def read(self, spec: Path | None) -> ExecStatus:
        status, _ = await _image_command.read_command_status(
            _ShellChannel(), str(self.state), None if spec is None else str(spec)  # type: ignore[arg-type]
        )
        return status

    async def test_no_state_directory_and_no_spec_is_no_command(self) -> None:
        for spec in (None, self.spec):
            with self.subTest(spec=spec), self.assertRaises(NotFoundError):
                await self.read(spec)

    async def test_the_spec_alone_reads_as_starting(self) -> None:
        # The supervisor hasn't created its state directory yet.
        self.spec.write_text("{}")
        self.assertIs((await self.read(self.spec)).state, ExecState.STARTING)

    async def test_the_state_directory_wins_over_the_spec(self) -> None:
        self.spec.write_text("{}")
        self.state.mkdir()
        self.assertIs((await self.read(self.spec)).state, ExecState.STARTING)  # no status.json yet
        (self.state / "status.json").write_text(json.dumps({"state": "running"}))
        self.assertIs((await self.read(self.spec)).state, ExecState.RUNNING)


if __name__ == "__main__":
    unittest.main()
