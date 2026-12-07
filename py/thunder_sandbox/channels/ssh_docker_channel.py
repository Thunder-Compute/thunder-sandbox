"""The channel of a sandbox from before SDK 1.0 with an image, which runs as a
container in its VM. Deprecated."""

from __future__ import annotations

import shlex
from contextlib import suppress
from typing import ClassVar

from ._remote import _CONTAINER_BUSYBOX, _CONTAINER_NAME, _container_remote_command
from ._ssh_base import STDIN_UNSUPPORTED, TIMEOUT_UNSUPPORTED, _environment, _identity_text, _SSHChannelBase
from .channel import SUPPORTED, Fixed, Unsupported
from .spec import (
    DEFAULT_GRACE_PERIOD_SEC,
    DEFAULT_UMASK,
    ExecRequest,
)


class SSHDockerChannel(_SSHChannelBase):
    """Commands and files of a sandbox from before SDK 1.0 with an image, which
    runs as a container in its VM. Deprecated.

    Fixed behaviour beyond the support table:

    - A command runs through ``docker exec`` in the ``thunder-sandbox``
      container, as root unless ``user`` says otherwise, starting in the
      image's ``WORKDIR`` (else ``/``) unless ``workdir`` is given.
    - Its environment is the container's: a default ``PATH``, ``HOSTNAME``,
      the image's ``ENV`` and the sandbox's env, with no ``HOME`` or ``USER``
      unless the image sets them.
    - A command given by bare name is looked up in that ``PATH``; if the image
      has no such program, the container's BusyBox applet runs instead.
    - It runs with umask 0o022, ``docker exec``'s, with or without a PTY.
    - Terminating a process without a PTY sends SIGTERM to its process group
      in the container, then SIGKILL 5 seconds later if it is still running.
      A PTY process gets SIGTERM through its SSH session, then SIGKILL 5
      seconds later.
    - There is no deadline: ``timeout_sec`` is unsupported.
    - Transfers read and write as root in the container, and follow the
      transfer rules in ``spec``: uploads unpack with BusyBox ``tar``, owned
      by 0:0, keeping times to the second (as 0.9.0's SCP did). The image
      needs no tools of its own: the SDK uses the container's BusyBox.
    """

    name = "ssh-docker"
    kind = "a container sandbox from before SDK 1.0"
    _container = _CONTAINER_NAME
    OWNER = "uploads are owned by root (0:0)"
    exec_support: ClassVar = {
        "workdir": SUPPORTED,
        "env": SUPPORTED,
        "user": SUPPORTED,
        "group": SUPPORTED,
        "umask": Fixed(DEFAULT_UMASK),  # docker exec's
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
        env = _environment(request)
        if request.pty:
            # docker exec --tty sets its own TERM; env still has the last word.
            env = {"TERM": request.pty_term, **(env or {})}
        return _container_remote_command(
            request.args,
            workdir=request.workdir,
            env=env,
            pty=request.pty,
            job_id=None if request.pty else request.exec_id,
            user=_identity_text(request),
        )

    def _sandbox_shell(self, script: str, *args: str) -> str:
        # As root in the container, with its BusyBox, so the image needs no
        # shell tools of its own.
        return shlex.join((
            "sudo", "--non-interactive", "docker", "exec", "--user", "0", _CONTAINER_NAME,
            _CONTAINER_BUSYBOX, "sh", "-c", script, "sh", _CONTAINER_BUSYBOX, *args,
        ))

    # BusyBox tar keeps times to the second, and not on directories, which
    # the publish step then sets from the archive's list.
    _unpacks_without_directory_times = True

    def _unpack_command(self, stage: str) -> str:
        # As root in the container, with its BusyBox tar: each entry keeps
        # the archive's owner (0:0) and its whole mode. (The sandbox's docker
        # has no `docker cp -`.)
        return shlex.join((
            "sudo", "--non-interactive", "docker", "exec", "--interactive", "--user", "0",
            _CONTAINER_NAME, _CONTAINER_BUSYBOX, "tar", "-x", "-p", "-f", "-", "-C", stage,
        ))

    async def _remove_stage(self, stage: str) -> None:
        with suppress(Exception):
            await self._run(
                self._sandbox_shell('$1 rm -rf -- "$2"', stage),
                name=f"clean up transfer staging in sandbox {self._sandbox_id}",
            )

    async def after_network_policy_change(self) -> None:
        for args in (
            ("resolvectl", "flush-caches"),
            ("sudo", "--non-interactive", "resolvectl", "flush-caches"),
        ):
            result = await self._run(
                _container_remote_command(args, workdir=None, env=None, pty=False),
                name=f"sandbox {self._sandbox_id} container DNS cache flush",
                check=False,
            )
            if result.returncode == 0:
                break
        # Always flush the VM's resolver too, even if the container lacks
        # resolvectl or permission to flush its own cache.
        await self._flush_dns()
