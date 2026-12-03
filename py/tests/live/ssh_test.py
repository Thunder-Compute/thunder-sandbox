"""Reaching a sandbox with the system's own ssh, in both modes."""

from __future__ import annotations

import shutil
import subprocess

import pytest

import thunder_sandbox as thunder


@pytest.mark.skipif(shutil.which("ssh") is None, reason="needs the ssh client")
def test_ssh_command(sandbox: thunder.Sandbox) -> None:
    sandbox.exec("true").wait()  # a first call caches the credential, if the channel uses one
    ssh = sandbox.refresh().ssh
    print(f"{sandbox.id}: {ssh.user}@{ssh.host}:{ssh.port} proxy_jump={ssh.proxy_jump is not None}")
    command = sandbox.ssh_command  # InvalidRequestError if no credential is cached
    assert ssh.private_key_path is not None and ssh.private_key_path.is_file()
    assert ssh.certificate_path is not None and ssh.certificate_path.is_file()
    result = subprocess.run(
        [*command, "echo", "over-ssh"], capture_output=True, text=True, timeout=60, check=False
    )
    assert (result.returncode, result.stdout) == (0, "over-ssh\n"), result.stderr


def test_ssh_of_a_stopped_sandbox(make_sandbox) -> None:  # type: ignore[no-untyped-def]
    sandbox = make_sandbox("vm", label="sshstop")
    sandbox.terminate()
    with pytest.raises(thunder.SandboxFailedError):
        _ = sandbox.refresh().ssh
