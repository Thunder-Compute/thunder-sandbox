"""Requests and results shared by every execution channel.

These are the same fields, with the same names, units and defaults, as the
public API and the wire (``proto/thunder_sandbox.proto``).

Every field has one documented default, and a request with every field at its
default works on every channel. A channel's support table says, for each
field, whether it honours any value (``SUPPORTED``), always behaves as the
default (``Fixed``), or doesn't support the field (``Unsupported``). A value it
can't honour is refused before anything reaches the sandbox, never ignored.

Strings stand in for the wire's bytes: a channel encodes them as UTF-8 with
``surrogateescape``, so any Linux path or argument survives the round trip.
Durations are seconds, as floats, and their names end in ``_sec``.
"""

from __future__ import annotations

import dataclasses
import enum
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

from .._common.exceptions import InvalidRequestError
from .._common.types import TransferPhase, TransferProgress

# A field every channel must accept, which its support table therefore leaves
# out: the identity of the request and the operation itself.
CORE = {"core": True}

_ID = re.compile(r"[0-9a-f]{32}")

# The exec ID that names the image's command (ENTRYPOINT + CMD). Attaching
# to it gives a read-only handle; a request can't start a process under it.
IMAGE_COMMAND_ID = "0" * 32

DEFAULT_UMASK = 0o022
DEFAULT_GRACE_PERIOD_SEC = 5.0
DEFAULT_PTY_ROWS = 24
DEFAULT_PTY_COLS = 80
DEFAULT_PTY_TERM = "xterm-256color"

_TERM = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]*")


def _check_id(value: str, what: str) -> None:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise InvalidRequestError(f"{what} must be 32 lowercase hexadecimal characters")


def _check_text(value: str, what: str, *, empty: bool = True) -> None:
    if not isinstance(value, str):
        raise InvalidRequestError(f"{what} must be a string")
    if not empty and not value:
        raise InvalidRequestError(f"{what} cannot be empty")
    if "\x00" in value:
        raise InvalidRequestError(f"{what} cannot contain NUL")


def _check_name(value: str, what: str) -> None:
    """A name the wire carries as a string, not bytes: valid UTF-8, so no
    lone surrogates (which a path or argument may hold, as bytes)."""
    _check_text(value, what, empty=False)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise InvalidRequestError(f"{what} must be valid UTF-8: {value!r}") from None


def _check_absolute(value: str, what: str) -> None:
    _check_text(value, what, empty=False)
    if not value.startswith("/"):
        raise InvalidRequestError(f"{what} must be an absolute path, got {value!r}")


def _check_bool(value: bool, what: str) -> None:
    if not isinstance(value, bool):
        raise InvalidRequestError(f"{what} must be a boolean")


def check_seconds(value: float | None, what: str, *, zero: bool = False) -> None:
    """``value`` is None, or a finite number of seconds: positive, or also zero
    with ``zero``."""
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise InvalidRequestError(f"{what} must be a finite number of seconds")
    if value < 0 or (value == 0 and not zero):
        raise InvalidRequestError(f"{what} must be {'non-negative' if zero else 'positive'}")


def _check_account(user: int | str | None, group: int | str | None) -> None:
    """An account in the sandbox, resolved like ``docker exec --user``.

    ``user`` and ``group`` are each a name or a numeric ID. A named user gets
    its primary and supplementary groups from the sandbox's ``/etc/passwd``
    and ``/etc/group``; ``group`` replaces the primary group and clears the
    supplementary ones. A string is looked up as a name first and, failing
    that, taken as a numeric ID if it is all digits, as Docker does.
    """
    if group is not None and user is None:
        raise InvalidRequestError("group requires user")
    for value, what in ((user, "user"), (group, "group")):
        if value is None:
            continue
        if isinstance(value, bool):
            raise InvalidRequestError(f"{what} must be a name or a numeric ID")
        if isinstance(value, int):
            if not 0 <= value <= 0xFFFFFFFF:
                raise InvalidRequestError(f"{what} ID is out of range")
        else:
            _check_name(value, what)
            if ":" in value:
                raise InvalidRequestError(f"{what} name cannot contain ':'")


def check_window(rows: int, cols: int) -> None:
    """A terminal size: whole numbers of rows and columns, 1 to 65535."""
    for value, what in ((rows, "rows"), (cols, "cols")):
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 0xFFFF:
            raise InvalidRequestError(f"pty {what} must be an integer from 1 to 65535")


def _check_env_name(name: str) -> None:
    _check_name(name, "environment variable name")
    if "=" in name:
        raise InvalidRequestError(f"environment variable name cannot contain '=': {name!r}")


# ============================================================ exec


@dataclass(frozen=True)
class ExecRequest:
    """One command: ``args`` is its argv, run with no shell.

    - ``args[0]`` is the executable; a bare name is looked up in ``PATH``.
    - ``workdir``: an absolute path. Default: the image's ``WORKDIR``, else ``/``.
    - ``env``: set on top of the sandbox's environment. Values are strings; to
      remove a variable, run the command through ``env -u NAME``.
    - ``user`` and ``group``: who runs it (see ``_check_account``). Default:
      root. Privilege follows the uid alone: root has every capability,
      another user has none, but nothing sets ``no_new_privs``, so ``sudo`` or
      setuid programs in the image still work.
    - ``umask``: the process's umask. Default 0o022.
    - ``pty``: run in a terminal. Its stdin is the terminal, stdout carries all
      output, and stderr is empty. Requires both streams captured and no
      ``retain``. On the gRPC channel it is durable like any other process
      (see ``retain``); the legacy SSH channels end it with the connection
      that started it, after which ``attach`` raises ``NotFoundError``.
    - ``pty_rows`` and ``pty_cols``: the terminal's size, 1 to 65535; it can
      change later with ``ExecHandle.resize``. Default 24 by 80.
    - ``pty_term``: ``TERM`` in the process's environment, unless ``env``
      sets it. Default ``xterm-256color``.
    - The three ``pty_*`` fields apply only with ``pty``: without it, only
      their defaults are accepted.
    - ``stdin``: give a process without a PTY a stdin to write to, through
      ``ExecHandle.write_stdin`` and ``close_stdin``. Like the process, it
      survives lost connections: writes resume at the byte offset the
      sandbox has accepted. Without it, stdin is ``/dev/null``, so a reader
      sees end of file at once rather than waiting. A PTY process's stdin is
      always its terminal, so ``stdin`` requires ``pty=False``. Default False.
    - ``capture_stdout`` and ``capture_stderr``: keep the stream to be read;
      otherwise it's discarded. Default: both kept. Captured output has no
      size limit: it is kept on the sandbox's disk, which bounds it. Stdin is
      never captured or kept, so it can carry secrets.
    - ``retain``: a process is durable: it survives lost connections, and
      ``ExecutionChannel.attach`` finds it again by ``exec_id`` (a PTY
      process only on the gRPC channel; see ``pty``). Unless ``retain``, its
      captured output is removed after it has ended and every captured stream
      has been read to the end: on the gRPC channel 4 minutes later (and an
      hour after it ended if that never happens), on the SSH channels at
      once (and, best effort, when an unread handle is garbage-collected).
      ``retain`` keeps it until ``ExecHandle.cleanup``. Without a PTY only.
    - ``timeout_sec``: once it has run this long, the process is terminated
      as by ``ExecHandle.terminate`` and ends ``TIMED_OUT``. Enforced in the
      sandbox, so it holds without a client. Default: no deadline.
    - ``grace_period_sec``: terminating sends SIGTERM to the process group,
      then SIGKILL once this has passed. Zero kills at once. Default 5.
    """

    exec_id: str = field(metadata=CORE)
    args: tuple[str, ...] = field(metadata=CORE)
    workdir: str | None = None
    env: Mapping[str, str] = field(default_factory=dict)
    user: int | str | None = None
    group: int | str | None = None
    umask: int = DEFAULT_UMASK
    pty: bool = False
    pty_rows: int = DEFAULT_PTY_ROWS
    pty_cols: int = DEFAULT_PTY_COLS
    pty_term: str = DEFAULT_PTY_TERM
    stdin: bool = False
    capture_stdout: bool = True
    capture_stderr: bool = True
    retain: bool = False
    timeout_sec: float | None = None
    grace_period_sec: float = DEFAULT_GRACE_PERIOD_SEC

    def __post_init__(self) -> None:
        _check_id(self.exec_id, "exec_id")
        if self.exec_id == IMAGE_COMMAND_ID:
            raise InvalidRequestError("exec_id is reserved for the image's command")
        if isinstance(self.args, str):
            raise InvalidRequestError("args must be a sequence of strings, not one string")
        object.__setattr__(self, "args", tuple(self.args))
        if not self.args:
            raise InvalidRequestError("exec requires a command")
        _check_text(self.args[0], "executable", empty=False)
        for argument in self.args[1:]:
            _check_text(argument, "argument")
        if self.workdir is not None:
            _check_absolute(self.workdir, "workdir")
        if not isinstance(self.env, Mapping):
            raise InvalidRequestError("env must be a mapping")
        env = dict(self.env)
        for name, value in env.items():
            _check_env_name(name)
            if value is None:
                raise InvalidRequestError(
                    f"environment variable {name} is None; to remove a variable, "
                    f"run the command through `env -u {name}`"
                )
            _check_text(value, f"environment variable {name}")
        object.__setattr__(self, "env", MappingProxyType(env))
        _check_account(self.user, self.group)
        if isinstance(self.umask, bool) or not isinstance(self.umask, int) or not 0 <= self.umask <= 0o777:
            raise InvalidRequestError("umask must be an integer between 0 and 0o777")
        for name in ("pty", "stdin", "capture_stdout", "capture_stderr", "retain"):
            _check_bool(getattr(self, name), name)
        if self.pty and not (self.capture_stdout and self.capture_stderr and not self.retain):
            raise InvalidRequestError("a PTY process captures both streams and cannot be retained")
        if self.pty and self.stdin:
            raise InvalidRequestError("a PTY process's stdin is its terminal: stdin requires pty=False")
        check_window(self.pty_rows, self.pty_cols)
        if not isinstance(self.pty_term, str) or not _TERM.fullmatch(self.pty_term):
            raise InvalidRequestError(
                "pty_term must be a terminal type name such as xterm-256color"
            )
        if not self.pty and (
            self.pty_rows != DEFAULT_PTY_ROWS
            or self.pty_cols != DEFAULT_PTY_COLS
            or self.pty_term != DEFAULT_PTY_TERM
        ):
            raise InvalidRequestError("pty_rows, pty_cols and pty_term require pty=True")
        check_seconds(self.timeout_sec, "timeout_sec")
        if self.grace_period_sec is None:
            raise InvalidRequestError("grace_period_sec must be a number of seconds")
        check_seconds(self.grace_period_sec, "grace_period_sec", zero=True)

    @property
    def executable(self) -> str:
        return self.args[0]


class ExecState(enum.Enum):
    # Not running yet. The image's command is also STARTING while it waits to
    # run again under RestartPolicy.ALWAYS.
    STARTING = "starting"
    RUNNING = "running"
    # It won't run again.
    ENDED = "ended"


class ExitReason(enum.Enum):
    # The process ended on its own. A shell's convention applies: killed by
    # signal N reads as exit code 128 + N.
    EXITED = "exited"
    # ``ExecHandle.terminate`` ended it: 143 after SIGTERM, 137 after the
    # SIGKILL that follows the grace period.
    TERMINATED = "terminated"
    # ``timeout_sec`` passed and it was terminated, with the same exit codes
    # as TERMINATED.
    TIMED_OUT = "timed_out"
    # It stopped running, but nothing observed how it ended (the sandbox
    # restarted, for example), so there is no exit code.
    INTERRUPTED = "interrupted"


@dataclass(frozen=True)
class ExecStatus:
    """One observation of a process.

    ``reason`` and ``returncode`` describe the last exit: ``reason`` is set
    once there has been one, and ``returncode`` with it, except for
    ``INTERRUPTED``. ``ENDED`` always has an exit. A process run by exec runs
    once, so for it they are set exactly when it has ended. The image's
    command can run again under RestartPolicy.ALWAYS, and keeps its last
    exit while ``STARTING`` or ``RUNNING`` again.
    """

    exec_id: str
    state: ExecState
    reason: ExitReason | None = None
    returncode: int | None = None

    def __post_init__(self) -> None:
        exited = self.reason is not None
        if self.state is ExecState.ENDED and not exited:
            raise ValueError("an ended process has an exit reason")
        if self.exec_id != IMAGE_COMMAND_ID and exited and self.state is not ExecState.ENDED:
            raise ValueError("a process run by exec has an exit reason only once it has ended")
        if (exited and self.reason is not ExitReason.INTERRUPTED) != (self.returncode is not None):
            raise ValueError("returncode is set with the last exit, unless it was interrupted")


# ============================================================ transfers
#
# A transfer copies a file or a directory, whichever the source is, as
# ``docker cp`` does, with the differences listed below.
#
# Where it lands:
# - The destination is the result itself, unless it is an existing
#   directory, in which case the source goes inside it under its own name.
# - ``contents_only`` (or a source path ending in ``/.``, which the public API
#   turns into it) copies a directory's contents into the destination
#   instead. It requires a directory source.
# - Missing parent directories are created. In the sandbox they get mode
#   0o755 and belong to whoever writes there; locally, the local user's
#   umask applies. (docker cp refuses a missing parent.)
# - An existing directory is merged into: what the source has is added or
#   replaced, and the rest is kept. A directory both sides have takes the
#   source's mode and modification time and keeps its owner.
# - A file replaces a file by rename, as a new inode: a process holding the
#   old one open, or a hard link to it, keeps the old contents.
# - A directory never replaces a non-directory, nor a non-directory a
#   directory: such a conflict fails the transfer before anything changes.
# - The destination itself, if it is a symlink to a directory, is followed.
#   Any other symlink in the way is replaced, not followed.
#
# All or nothing:
# - Nothing at the destination changes, and no parent is created, until the
#   whole source has arrived and been unpacked beside it. A new or replaced
#   target is then published with one rename. A merge renames entry by
#   entry: each is atomic, the merge as a whole is not, so only a failure
#   while publishing (a full disk, say) can leave one partly applied.
#   Staging lives in the destination's nearest existing directory, named
#   ``.thunder-transfer-*``, and is removed afterwards.
#
# What is kept:
# - Modification times, empty directories and hard links.
# - Upload: each entry's full mode, setuid, setgid and sticky bits included,
#   whatever the umask, as docker cp does. Symlinks are copied as links.
# - Download: each entry's permission bits (0o777), plus read and write for
#   the local user, and execute too on directories. setuid, setgid and
#   sticky bits are dropped, and symlinks are followed (a link that can't be
#   is an error): content from a sandbox gains no privilege on this machine.
# - The source path itself, if it is a symlink, is followed.
# - Devices, FIFOs and sockets are left out, and ACLs, extended attributes
#   and file capabilities aren't copied.
#
# Ownership: uploads belong to ``user``/``group`` (default root) whatever the
# source's owner; downloads belong to the local user.


@dataclass(frozen=True)
class TransferOptions:
    """How a transfer lands; see the rules above."""

    contents_only: bool = False
    timeout_sec: float | None = None  # the whole operation; None: no limit

    def __post_init__(self) -> None:
        _check_bool(self.contents_only, "contents_only")
        check_seconds(self.timeout_sec, "timeout_sec")


class TransferMeter:
    """Where a channel reports a transfer's progress, on the bridge's loop.

    ``progress`` is a frozen snapshot, replaced whole on every change, so any
    thread can read it without a lock. A channel that doesn't count bytes
    reports only the phase. """

    def __init__(self) -> None:
        self.progress = TransferProgress(TransferPhase.PREPARING)

    def phase(self, phase: TransferPhase) -> None:
        self.progress = dataclasses.replace(self.progress, phase=phase)

    def transferring(self, total: int | None = None) -> None:
        """Bytes start moving; ``total`` if known."""
        current = self.progress
        self.progress = TransferProgress(
            TransferPhase.TRANSFERRING,
            current.bytes_done or 0,
            total if total is not None else current.bytes_total,
        )

    def total(self, total: int) -> None:
        if self.progress.bytes_total != total:
            self.progress = dataclasses.replace(self.progress, bytes_total=total)

    def moved(self, done: int) -> None:
        """``done`` bytes have moved in all; never counted backwards."""
        if done > (self.progress.bytes_done or 0):
            self.progress = dataclasses.replace(self.progress, bytes_done=done)

    def restarted(self) -> None:
        """The transfer starts over from nothing, possibly at another length:
        its counts start over too."""
        self.progress = TransferProgress(TransferPhase.TRANSFERRING, 0, None)


@dataclass(frozen=True)
class UploadRequest:
    """Copies ``local_path`` into the sandbox at ``destination``, an absolute
    path. ``user`` and ``group`` own what lands (see ``_check_account``);
    default root."""

    local_path: Path = field(metadata=CORE)
    destination: str = field(metadata=CORE)
    options: TransferOptions = field(default_factory=TransferOptions)
    user: int | str | None = None
    group: int | str | None = None
    # Where the channel reports progress; every channel takes it, and those
    # that don't count bytes report only the phase.
    meter: TransferMeter | None = field(default=None, compare=False, metadata=CORE)

    def __post_init__(self) -> None:
        object.__setattr__(self, "local_path", Path(self.local_path))
        _check_absolute(self.destination, "upload destination")
        if not isinstance(self.options, TransferOptions):
            raise InvalidRequestError("options must be TransferOptions")
        _check_account(self.user, self.group)


@dataclass(frozen=True)
class DownloadRequest:
    """Copies ``source``, an absolute path in the sandbox, to ``local_path``."""

    source: str = field(metadata=CORE)
    local_path: Path = field(metadata=CORE)
    options: TransferOptions = field(default_factory=TransferOptions)
    meter: TransferMeter | None = field(default=None, compare=False, metadata=CORE)

    def __post_init__(self) -> None:
        _check_absolute(self.source, "download source")
        object.__setattr__(self, "local_path", Path(self.local_path))
        if not isinstance(self.options, TransferOptions):
            raise InvalidRequestError("options must be TransferOptions")


@dataclass(frozen=True)
class TransferResult:
    path: str  # what was published
