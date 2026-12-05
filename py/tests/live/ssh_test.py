"""Reaching a sandbox with the system's own ssh, through the tunnel proxy."""

from __future__ import annotations

import shlex
import shutil
import subprocess
import sys

import pytest

import thunder_sandbox as thunder


@pytest.mark.skipif(shutil.which("ssh") is None, reason="needs the ssh client")
def test_ssh_through_the_tunnel(sandbox: thunder.Sandbox, mode: str) -> None:
    if mode != "vm":
        with pytest.raises(thunder.UnsupportedFeatureError):
            sandbox.network.ssh_credential()
        return
    credential = sandbox.network.ssh_credential()
    assert credential.identity_file.is_file() and credential.certificate_file.is_file()
    proxy = shlex.join([sys.executable, "-m", "thunder_sandbox.tunnel", sandbox.id, "22"])
    command = [
        "ssh", "-F", "none",
        "-i", str(credential.identity_file),
        "-o", f"CertificateFile={credential.certificate_file}",
        "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
        "-o", f"ProxyCommand={proxy}",
        "-o", "StrictHostKeyChecking=accept-new", "-o", "UserKnownHostsFile=/dev/null",
        "-o", "LogLevel=ERROR",
        f"{credential.user}@{sandbox.id}",
        "echo", "over-ssh",
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=120, check=False)
    assert (result.returncode, result.stdout) == (0, "over-ssh\n"), result.stderr


def test_the_tunnel_proxy_reports_a_closed_port(sandbox: thunder.Sandbox, mode: str) -> None:
    if mode != "vm":
        pytest.skip("only VM-root sandboxes open tunnels")
    result = subprocess.run(
        [sys.executable, "-m", "thunder_sandbox.tunnel", sandbox.id, "1"],
        input=b"", capture_output=True, timeout=60, check=False,
    )
    assert result.returncode == 1
    assert b"thunder_sandbox.tunnel:" in result.stderr
