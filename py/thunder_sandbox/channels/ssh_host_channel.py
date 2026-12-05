"""The channel of a sandbox with no image. Deprecated.

No new image-less sandboxes are created; this keeps existing ones working.
"""

from __future__ import annotations

import posixpath
from typing import ClassVar

from ._remote import _remote_command
from ._ssh_base import STDIN_UNSUPPORTED, TIMEOUT_UNSUPPORTED, UMASK_PREFIX, _environment, _SSHChannelBase
from .channel import SUPPORTED, Fixed, Unsupported
from .spec import (
    DEFAULT_GRACE_PERIOD_SEC,
    DEFAULT_UMASK,
    ExecRequest,
)

_SSH_USER_ONLY = "a sandbox without an image runs commands as its default user"


class SSHHostChannel(_SSHChannelBase):
    """Commands and files of a sandbox with no image, on its guest VM. Deprecated.

    Fixed behaviour beyond the support table:

    - Commands run on the guest VM as the SSH user (``ubuntu``), in its home
      directory unless ``workdir`` is given, with the SSH login's environment.
      No other user can be chosen.
    - Requests take absolute paths. ``absolute`` resolves a relative one from
      the SSH user's home, as these sandboxes always have, for the public
      layer to apply before it builds a request.
    - They run with umask 0o022, set explicitly, durable or not. (Through
      thunder-sandbox 0.9.0 they got the login's, 0o002 for ``ubuntu``.)
    - Terminating behaves as on the other SSH channels; there is no deadline.
    - Transfers read and write as the SSH user, not root, as through
      0.9.0: uploads land owned by ``ubuntu`` (the ``user`` and ``group``
      defaults name root, which this channel can't honour), and paths only
      root can read or write fail. Otherwise they follow the transfer rules
      in ``spec``.
    """

    name = "ssh-host"
    kind = "a sandbox without an image"
    _home: str | None = None
    OWNER = "uploads are owned by the default user"
    exec_support: ClassVar = {
        "workdir": SUPPORTED,
        "env": SUPPORTED,
        "user": Unsupported(_SSH_USER_ONLY),
        "group": Unsupported(_SSH_USER_ONLY),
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
        return UMASK_PREFIX + _remote_command(
            request.args, workdir=request.workdir, env=_environment(request)
        )

    async def home(self) -> str:
        """The SSH user's home directory, read once per channel."""
        if self._home is None:
            result = await self._run(
                'printf %s "$HOME"', name=f"sandbox {self._sandbox_id} home directory"
            )
            self._home = str(result.stdout or "") or "/"
        return self._home

    async def absolute(self, path: str) -> str:
        """``path`` made absolute as on image-less sandboxes through 0.9.0:
        a relative path resolves from the SSH user's home. For the public
        layer, before it builds a request: requests take absolute paths."""
        if path.startswith("/"):
            return path
        return posixpath.join(await self.home(), path)
