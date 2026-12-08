"""The execution channel: how a sandbox's processes and files are reached.

A sandbox is bound to one channel when its handle is built, and keeps it.
``exec``, ``upload`` and ``download`` check their request against the
channel's support table before anything reaches the sandbox, so a request
either does exactly what it says or fails up front with
``UnsupportedFeatureError``.

A support table names every optional field of a request type, so no channel
can silently ignore one. Every field has a default (see ``spec``), and each
field is:

- ``SUPPORTED``: any valid value is honoured as given.
- ``Fixed(value)``: the channel always behaves as ``value``, which must be the
  field's default. Only that value is accepted.
- ``Unsupported(...)``: the channel can't vary the field. Only its default
  is accepted.

So a request with every field at its default works on every channel.

Channels and handles raise the SDK's own exceptions, never those of their
transport.
"""

from __future__ import annotations

import abc
import dataclasses
import types
import typing
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from typing import Any, ClassVar, Union

from .._common.exceptions import NotFoundError, UnsupportedFeatureError
from .._common.types import SandboxMetrics
from ._transfer import check_upload_source, local_download_target
from .spec import (
    DownloadRequest,
    ExecRequest,
    IMAGE_COMMAND_ID,
    ExecStatus,
    TransferResult,
    UploadRequest,
    check_seconds,
)


@dataclass(frozen=True)
class _Supported:
    def __repr__(self) -> str:
        return "SUPPORTED"


SUPPORTED = _Supported()


@dataclass(frozen=True)
class Fixed:
    """The channel always behaves as ``value``."""

    value: object


@dataclass(frozen=True)
class Unsupported:
    reason: str = ""


Rule = Union[_Supported, Fixed, Unsupported]
# Dotted field path, relative to the request: "umask", "termination.signal".
SupportTable = Mapping[str, Rule]


# ============================================================ process handle


@typing.runtime_checkable
class DroppingStream(typing.Protocol):
    """An output stream that can skip output the sandbox removed before it
    was read. ``bytes_dropped`` is how much it has skipped so far."""

    @property
    def bytes_dropped(self) -> int: ...


class ExecHandle(abc.ABC):
    """A process started by ``ExecutionChannel.exec`` or found by ``attach``.

    The handle deals only in raw bytes. Reading behaviour (``read(n)``,
    ``readline``, line iteration, text decoding) is built once on top of
    ``stdout()``/``stderr()``, so it is identical on every channel.
    """

    @property
    @abc.abstractmethod
    def exec_id(self) -> str: ...

    @abc.abstractmethod
    def stdout(self) -> AsyncIterator[bytes]:
        """The captured stdout, as non-empty chunks in order from its first byte.

        The iterator ends exactly at end of stream: once the process has ended
        and every byte has been delivered. A reconnectable process's stream
        survives a lost connection with no gaps or duplicates, except output
        the sandbox removed before it was read, which a ``DroppingStream``
        skips and counts. A stream the
        request discarded ends at once. Each handle's
        stream can be iterated once; a second call raises ``RuntimeError``. A step
        that raises can be retried: the stream resumes where it was.
        """

    @abc.abstractmethod
    def stderr(self) -> AsyncIterator[bytes]:
        """The captured stderr; see ``stdout``."""

    @abc.abstractmethod
    async def write_stdin(self, data: bytes) -> None:
        """Return once the process's stdin has accepted ``data``.

        A PTY process, and one started with ``stdin=True``, has stdin; any
        other raises ``io.UnsupportedOperation``. A write interrupted by a
        lost connection can be repeated: the sandbox ignores bytes it already
        has.
        """

    @abc.abstractmethod
    async def close_stdin(self) -> None:
        """Send end of file on stdin, after everything written so far."""

    @abc.abstractmethod
    async def resize(self, rows: int, cols: int) -> None:
        """Change a PTY process's terminal size; the process gets SIGWINCH.

        A process without a PTY raises ``io.UnsupportedOperation``.
        """

    def last_status(self) -> ExecStatus | None:
        """The most recent status observed, without asking the sandbox."""
        return None

    @abc.abstractmethod
    async def poll(self) -> ExecStatus:
        """The process's current status."""

    @abc.abstractmethod
    async def wait(self) -> ExecStatus:
        """Return the final status once the process has ended."""

    @abc.abstractmethod
    async def terminate(self, grace_period_sec: float | None = None) -> ExecStatus:
        """End the process and return its final status.

        SIGTERM goes to the process group, then SIGKILL once
        ``grace_period_sec`` has passed: the request's ``grace_period_sec``
        unless given here. Zero kills at once. Ending an ended process returns
        its status.
        """

    @abc.abstractmethod
    async def cleanup(self) -> None:
        """Wait for the process to end, then remove its captured output.

        The gRPC channel keeps the process's record, so ``poll`` and
        ``attach`` still find it (see ``ExecutionChannel.exec``); the SSH
        channels remove that too. Without a PTY only: a PTY process raises
        ``io.UnsupportedOperation``.
        """


# ============================================================ tunnel


class TunnelHandle(abc.ABC):
    """One TCP connection to a port in the sandbox, carried by the channel.

    Every byte written arrives once and in order, and so does every byte
    read, across any number of broken and resumed calls underneath. Methods
    raise ``ConnectionError`` once the tunnel is lost, and ``ValueError``
    once ``close`` was called. One reader and one writer at a time."""

    @property
    @abc.abstractmethod
    def id(self) -> str: ...

    @property
    @abc.abstractmethod
    def closed(self) -> bool:
        """Whether the tunnel has ended, for any reason."""

    @abc.abstractmethod
    async def read(self) -> bytes:
        """The next bytes from the sandbox, as soon as some arrive; empty
        once the sandbox's side has half-closed and everything before was
        read. Taking bytes is what makes room for more."""

    @abc.abstractmethod
    async def write(self, data: bytes) -> None:
        """Queue ``data`` for the sandbox, waiting while 4 MiB written
        earlier is still unacknowledged."""

    @abc.abstractmethod
    async def write_eof(self) -> None:
        """Half-close: nothing more will be written."""

    @abc.abstractmethod
    async def close(self) -> None:
        """Reset the connection, unless the tunnel already ended."""

    @abc.abstractmethod
    async def wait_closed(self) -> None:
        """Wait until the tunnel ends: ``ConnectionError`` if it was lost."""


# ============================================================ channel


class ExecutionChannel(abc.ABC):
    """Runs processes in, and moves files to and from, one sandbox."""

    #: Short identifier, such as "grpc" or "ssh-docker". Internal: messages
    #: name the kind of sandbox instead (``kind``).
    name: ClassVar[str]
    #: The kind of sandbox this channel reaches, as error messages name it,
    #: such as "a sandbox without an image".
    kind: ClassVar[str]
    exec_support: ClassVar[SupportTable]
    upload_support: ClassVar[SupportTable]
    download_support: ClassVar[SupportTable]

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        # ABCMeta records __abstractmethods__ only after this runs, so look
        # for abstract methods directly.
        if any(getattr(getattr(cls, name, None), "__isabstractmethod__", False) for name in dir(cls)):
            return  # An intermediate base; its concrete subclasses are checked.
        for attribute in ("name", "kind"):
            if not isinstance(getattr(cls, attribute, None), str):
                raise TypeError(f"{cls.__name__} must set {attribute}")
        for request_type, attribute in _TABLES:
            _check_table_covers(cls, request_type, getattr(cls, attribute))

    async def exec(self, request: ExecRequest) -> ExecHandle:
        """Start a process. Sending the same ``exec_id`` again returns a handle
        to the process it already started, for as long as the sandbox keeps
        that process's record: on the gRPC channel, 7 days after it ended
        (``cleanup`` removes only its output). After that the ID is free, and
        sending it again starts the command again."""
        self._check(request, self.exec_support)
        return await self._exec(request)

    async def attach(self, exec_id: str) -> ExecHandle:
        """A handle to a process started earlier, possibly by another client.

        Raises ``NotFoundError`` if there's no such process, or it can't be
        reached again (as with a PTY process on a legacy SSH channel, once the
        connection that started it is lost).

        ``IMAGE_COMMAND_ID`` gives the image's command: a read-only handle
        whose ``write_stdin``, ``close_stdin``, ``resize``, ``terminate`` and
        ``cleanup`` raise ``io.UnsupportedOperation``. ``NotFoundError`` if
        the image has no command.
        """
        if exec_id == IMAGE_COMMAND_ID:
            return await self._attach_image_command()
        return await self._attach(exec_id)

    def check_upload(self, request: UploadRequest) -> None:
        """Refuse, before anything moves, an upload this channel can't make:
        an option it doesn't support, or a source no channel can send."""
        self._check(request, self.upload_support)
        check_upload_source(request.local_path, contents_only=request.options.contents_only)

    def check_download(self, request: DownloadRequest) -> None:
        """Refuse, before anything moves, a download this channel can't make:
        an option it doesn't support, or a local destination it can't land
        at."""
        self._check(request, self.download_support)
        local_download_target(
            request.source, request.local_path, contents_only=request.options.contents_only
        )

    async def upload(self, request: UploadRequest) -> TransferResult:
        self.check_upload(request)
        return await self._upload(request)

    async def download(self, request: DownloadRequest) -> TransferResult:
        self.check_download(request)
        return await self._download(request)

    async def metrics(self) -> SandboxMetrics:
        """A sample of the sandbox's resource use. Only the gRPC channel
        reports it; other channels raise ``UnsupportedFeatureError``."""
        raise UnsupportedFeatureError(f"{self.kind} doesn't report metrics")

    async def open_tunnel(self, port: int) -> TunnelHandle:
        """A new tunnel to TCP ``port`` in the sandbox, once it is connected.
        Only the gRPC channel opens tunnels; other channels raise
        ``UnsupportedFeatureError``."""
        raise UnsupportedFeatureError(f"{self.kind} can't open tunnels")

    def ssh_user(self) -> str:
        """The account to log in as with the system's ``ssh``, through a
        tunnel to port 22. Only the gRPC channel opens tunnels, so only it
        answers; other channels raise ``UnsupportedFeatureError``."""
        raise UnsupportedFeatureError(f"{self.kind} can't be reached with ssh")

    async def absolute(self, path: str) -> str:
        """``path`` made absolute: a relative one starts from ``/``, unless a
        channel says otherwise. Requests take absolute paths, so the public
        layer applies this to transfer paths and ``workdir`` first."""
        return path if path.startswith("/") else "/" + path

    @abc.abstractmethod
    async def after_network_policy_change(self) -> None:
        """Run once the API has confirmed a new network policy is enforced.

        Internal: the SDK calls it at the end of a policy update, never the
        caller. Every channel flushes DNS caches in the sandbox, best effort:
        a resolver that can't be flushed is left as it is, and only a lost
        connection raises.
        """

    @abc.abstractmethod
    async def close(self) -> None:
        """Release the transport. Reconnectable processes keep running."""

    # ------------------------------------------------------------ for subclasses

    @abc.abstractmethod
    async def _exec(self, request: ExecRequest) -> ExecHandle: ...

    @abc.abstractmethod
    async def _attach(self, exec_id: str) -> ExecHandle: ...

    async def _attach_image_command(self) -> ExecHandle:
        # The channels that reach a sandbox with an image command (gRPC, and
        # SSH for timing-sensitive sandboxes from before SDK 1.0) override
        # this; sandboxes the others reach have none.
        raise NotFoundError(f"{self.kind} has no image command")

    @abc.abstractmethod
    async def _upload(self, request: UploadRequest) -> TransferResult: ...

    @abc.abstractmethod
    async def _download(self, request: DownloadRequest) -> TransferResult: ...

    # ------------------------------------------------------------ checking

    def check_grace_period(self, grace_period_sec: float | None) -> None:
        """Refuse a ``terminate`` grace period this channel can't honour.

        ``None`` means the request's own, which ``exec`` already checked.
        """
        if grace_period_sec is None:
            return
        check_seconds(grace_period_sec, "grace_period_sec", zero=True)
        self._check_value(
            "grace_period_sec",
            grace_period_sec,
            self.exec_support["grace_period_sec"],
            field_default(ExecRequest, "grace_period_sec"),
        )

    def _check(self, request: object, table: SupportTable) -> None:
        for path, rule in table.items():
            self._check_value(
                path, _lookup(request, path), rule, field_default(type(request), path)
            )

    def _check_value(self, path: str, value: object, rule: Rule, default: object) -> None:
        if rule is SUPPORTED or value == default:
            return
        if isinstance(rule, Fixed):
            if value == rule.value:
                return
            raise UnsupportedFeatureError(
                f"{self.kind} only supports {path}={rule.value!r}, got {value!r}"
            )
        assert isinstance(rule, Unsupported), rule
        raise UnsupportedFeatureError(
            f"{self.kind} does not support {path}"
            + (f": {rule.reason}" if rule.reason else "")
        )


_TABLES: tuple[tuple[type, str], ...] = (
    (ExecRequest, "exec_support"),
    (UploadRequest, "upload_support"),
    (DownloadRequest, "download_support"),
)


def _lookup(request: object, path: str) -> object:
    value: object = request
    for part in path.split("."):
        if value is None:
            return None
        value = getattr(value, part)
    return value


def _unwrap_optional(annotation: object) -> object:
    origin = typing.get_origin(annotation)
    if origin in (Union, types.UnionType):
        members = [arg for arg in typing.get_args(annotation) if arg is not type(None)]
        if len(members) == 1:
            return members[0]
    return annotation


def optional_fields(request_type: type, prefix: str = "") -> list[str]:
    """Every field path a support table for ``request_type`` must name.

    A field holding a single dataclass, such as transfer ``options``, is named
    by its subfields. Core fields are left out.
    """
    hints = typing.get_type_hints(request_type)
    paths: list[str] = []
    for item in dataclasses.fields(request_type):
        if item.metadata.get("core"):
            continue
        annotation = _unwrap_optional(hints[item.name])
        path = f"{prefix}{item.name}"
        if isinstance(annotation, type) and dataclasses.is_dataclass(annotation):
            paths.extend(optional_fields(annotation, prefix=f"{path}."))
        else:
            paths.append(path)
    return paths


def field_default(request_type: type, path: str) -> object:
    """The default of the field at dotted ``path`` of ``request_type``."""
    owner = request_type
    *parents, leaf = path.split(".")
    for part in parents:
        owner = _unwrap_optional(typing.get_type_hints(owner)[part])  # type: ignore[assignment]
        assert isinstance(owner, type) and dataclasses.is_dataclass(owner), path
    item = next(item for item in dataclasses.fields(owner) if item.name == leaf)
    if item.default is not dataclasses.MISSING:
        return item.default
    if item.default_factory is not dataclasses.MISSING:
        return item.default_factory()
    raise TypeError(f"{request_type.__name__}.{path} has no default")


def _check_table_covers(cls: type, request_type: type, table: SupportTable) -> None:
    expected = set(optional_fields(request_type))
    named = set(table)
    missing, unknown = expected - named, named - expected
    if missing or unknown:
        problems = []
        if missing:
            problems.append(f"missing {', '.join(sorted(missing))}")
        if unknown:
            problems.append(f"unknown {', '.join(sorted(unknown))}")
        raise TypeError(
            f"{cls.__name__} support table for {request_type.__name__} is incomplete: "
            + "; ".join(problems)
        )
    for path, rule in table.items():
        if not isinstance(rule, (_Supported, Fixed, Unsupported)):
            raise TypeError(f"{cls.__name__}: invalid rule for {path}: {rule!r}")
        # A request with every field at its default must work on every channel.
        if isinstance(rule, Fixed) and rule.value != field_default(request_type, path):
            raise TypeError(
                f"{cls.__name__}: {path} is Fixed({rule.value!r}), but its default is "
                f"{field_default(request_type, path)!r}; a Fixed value must be the default"
            )
