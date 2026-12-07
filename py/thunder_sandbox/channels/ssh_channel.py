"""The channel of a timing-sensitive (gVisor) sandbox from before SDK 1.0,
over SSH as root. Deprecated."""

from __future__ import annotations

from typing import ClassVar

from ._image_command import COMMAND_STATE, ImageCommandHandle, read_command_status
from ._remote import _IMAGE_WORKDIR, _remote_command
from ._ssh_base import (
    STDIN_UNSUPPORTED,
    TIMEOUT_UNSUPPORTED,
    UMASK_PREFIX,
    _environment,
    _identity_text,
    _SSHChannelBase,
)
from .channel import SUPPORTED, ExecHandle, Fixed, Unsupported
from .spec import (
    DEFAULT_GRACE_PERIOD_SEC,
    DEFAULT_UMASK,
    ExecRequest,
)


class SSHChannel(_SSHChannelBase):
    """Commands and files of a timing-sensitive sandbox from before SDK 1.0,
    over SSH as root. Deprecated.

    ``Sandbox`` uses it only for a timing-sensitive sandbox that, once
    ready, can't be reached through Thunder's gateways; every sandbox created with SDK 1.0 or later
    uses the gRPC channel.

    Fixed behaviour beyond the support table:

    - A command starts in the sandbox's working directory (create's
      ``workdir``, else the image's ``WORKDIR``, else ``/``) unless
      ``workdir`` is given.
    - Its environment is root's SSH login: ``/etc/environment`` (the image's
      ``ENV`` overlaid with the sandbox's env), ``HOME``, ``USER``,
      ``LOGNAME``, ``SHELL`` and the ``SSH_*`` variables. With a ``user``,
      ``HOME``, ``USER`` and ``LOGNAME`` become that user's.
    - A command given by bare name is looked up in that environment's
      ``PATH``.
    - It runs with umask 0o022, set explicitly, with or without a PTY.
    - Terminating a process without a PTY sends SIGTERM to its process group,
      then SIGKILL 5 seconds later if it is still running. A PTY process gets
      SIGTERM through its SSH session, then SIGKILL 5 seconds later.
    - There is no deadline: ``timeout_sec`` is unsupported.
    - Transfers read and write as root and follow the transfer rules in
      ``spec``. Uploads unpack with the image's ``tar``, which it must have
      (downloads need it too).
    """

    name = "ssh"
    kind = "a timing-sensitive sandbox from before SDK 1.0"
    OWNER = "uploads are owned by root:root"
    exec_support: ClassVar = {
        "workdir": SUPPORTED,
        "env": SUPPORTED,
        "user": SUPPORTED,
        "group": SUPPORTED,
        "umask": Fixed(DEFAULT_UMASK),
        "pty": SUPPORTED,
        "pty_rows": SUPPORTED,
        "pty_cols": SUPPORTED,
        "pty_term": SUPPORTED,
        "stdin": STDIN_UNSUPPORTED,
        "capture_stdout": SUPPORTED,
        "capture_stderr": SUPPORTED,
        "retain": SUPPORTED,
        "timeout_sec": TIMEOUT_UNSUPPORTED,
        "grace_period_sec": Fixed(DEFAULT_GRACE_PERIOD_SEC),
    }
    upload_support: ClassVar = {
        "options.contents_only": SUPPORTED,
        "options.timeout_sec": SUPPORTED,
        "user": Unsupported(OWNER),
        "group": Unsupported(OWNER),
    }
    download_support: ClassVar = {
        "options.contents_only": SUPPORTED,
        "options.timeout_sec": SUPPORTED,
    }

    def _command(self, request: ExecRequest) -> str:
        command = _remote_command(
            request.args,
            workdir=request.workdir,
            env=_environment(request),
            user=_identity_text(request),
        )
        if request.workdir is None:
            command = _IMAGE_WORKDIR + command
        return UMASK_PREFIX + command

    async def _attach_image_command(self) -> ExecHandle:
        status, open_streams = await read_command_status(self, COMMAND_STATE)
        return ImageCommandHandle(self, COMMAND_STATE, status, open_streams)
