"""Outbound network policy at create and live updates, in both modes.

Reachability is checked from inside the sandbox with Python's urllib (the
base image has no curl): HTTPS to a domain, and TCP to a literal address.
"""

from __future__ import annotations

import pytest

import thunder_sandbox as thunder

from .conftest import SandboxFactory, read_text, write_text

# Literal addresses, so a CIDR rule alone decides them.
CLOUDFLARE_DNS = "1.1.1.1"
GOOGLE_DNS = "8.8.8.8"

_PROBE = r"""
import socket, sys, urllib.request
kind, target = sys.argv[1], sys.argv[2]
try:
    if kind == "https":
        urllib.request.urlopen(target, timeout=8).read(1)
    else:
        host, port = target.rsplit(":", 1)
        socket.create_connection((host, int(port)), timeout=8).close()
    print("ok")
except Exception as exc:
    print("blocked", type(exc).__name__, exc)
"""


def reachable(sandbox: thunder.Sandbox, kind: str, target: str) -> bool:
    # The probe bounds itself: the SSH channels take no timeout_sec.
    process = sandbox.exec("python3", "-c", _PROBE, kind, target)
    out = process.stdout.read()
    process.wait(timeout_sec=60)
    return out.startswith("ok")


def https(sandbox: thunder.Sandbox, host: str) -> bool:
    return reachable(sandbox, "https", f"https://{host}/")


def tcp(sandbox: thunder.Sandbox, address: str, port: int = 443) -> bool:
    return reachable(sandbox, "tcp", f"{address}:{port}")


def test_open_by_default(mode: str, make_sandbox: SandboxFactory) -> None:
    sandbox = make_sandbox(mode, label="open")
    assert sandbox.network.policy == thunder.NetworkPolicy(thunder.InternetAccess.OPEN)
    assert https(sandbox, "example.com")
    assert tcp(sandbox, CLOUDFLARE_DNS)


def test_block_network_at_create(mode: str, make_sandbox: SandboxFactory) -> None:
    sandbox = make_sandbox(mode, label="closed", block_network=True)
    assert sandbox.network.policy.internet_access is thunder.InternetAccess.CLOSED
    assert not https(sandbox, "example.com")
    assert not tcp(sandbox, CLOUDFLARE_DNS)
    # Commands and files still work: they don't go over the sandbox's network.
    write_text(sandbox, "/tmp/x", "still works")
    assert read_text(sandbox, "/tmp/x") == "still works"


def test_allowlists_at_create(mode: str, make_sandbox: SandboxFactory) -> None:
    sandbox = make_sandbox(
        mode,
        label="allow",
        outbound_domain_allowlist=["example.com"],
        outbound_cidr_allowlist=[f"{CLOUDFLARE_DNS}/32"],
    )
    policy = sandbox.network.policy
    assert policy.internet_access is thunder.InternetAccess.RESTRICTED
    assert policy.outbound_domain_allowlist == ("example.com",)
    assert policy.outbound_cidr_allowlist == (f"{CLOUDFLARE_DNS}/32",)
    assert https(sandbox, "example.com")
    assert not https(sandbox, "www.python.org")
    assert tcp(sandbox, CLOUDFLARE_DNS)
    assert not tcp(sandbox, GOOGLE_DNS)


def test_wildcard_domain(mode: str, make_sandbox: SandboxFactory) -> None:
    sandbox = make_sandbox(mode, label="wild", outbound_domain_allowlist=["*.python.org"])
    assert https(sandbox, "www.python.org")
    assert not https(sandbox, "example.com")


def test_live_updates(mode: str, make_sandbox: SandboxFactory) -> None:
    sandbox = make_sandbox(mode, label="live")
    assert https(sandbox, "example.com")

    sandbox.network.update_policy(block_network=True)
    assert sandbox.network.policy.internet_access is thunder.InternetAccess.CLOSED
    assert not https(sandbox, "example.com")
    assert not tcp(sandbox, CLOUDFLARE_DNS)

    sandbox.network.update_policy(outbound_domain_allowlist=["example.com"])
    assert sandbox.network.policy.outbound_domain_allowlist == ("example.com",)
    assert sandbox.network.policy.outbound_cidr_allowlist == ()
    assert https(sandbox, "example.com")
    assert not tcp(sandbox, CLOUDFLARE_DNS)

    sandbox.network.update_policy(outbound_cidr_allowlist=["1.1.1.0/24"])
    assert not https(sandbox, "example.com")
    assert tcp(sandbox, CLOUDFLARE_DNS)

    sandbox.network.update_policy()  # back to open
    assert sandbox.network.policy == thunder.NetworkPolicy(thunder.InternetAccess.OPEN)
    assert https(sandbox, "example.com")
    assert tcp(sandbox, GOOGLE_DNS)
    # What another client reads matches.
    assert thunder.Sandbox.from_id(sandbox.id).network.policy == sandbox.network.policy


def test_update_normalizes(mode: str, make_sandbox: SandboxFactory) -> None:
    sandbox = make_sandbox(mode, label="norm")
    sandbox.network.update_policy(
        outbound_cidr_allowlist=["10.1.2.3/8", "10.0.0.0/8"],
        outbound_domain_allowlist=["Example.COM.", "example.com"],
    )
    policy = sandbox.network.policy
    assert policy.outbound_cidr_allowlist == ("10.0.0.0/8",)
    assert policy.outbound_domain_allowlist == ("example.com",)


def test_invalid_policies(sandbox: thunder.Sandbox) -> None:
    with pytest.raises(thunder.InvalidRequestError):
        sandbox.network.update_policy(block_network=True, outbound_domain_allowlist=["example.com"])
    with pytest.raises(thunder.InvalidRequestError):
        sandbox.network.update_policy(outbound_cidr_allowlist=["not-a-cidr"])
    with pytest.raises(thunder.InvalidRequestError):
        sandbox.network.update_policy(outbound_domain_allowlist=["exa*mple.com"])
    with pytest.raises(thunder.InvalidRequestError):
        sandbox.network.update_policy(outbound_cidr_allowlist="1.1.1.1/32")  # type: ignore[arg-type]


def test_update_on_stopped_sandbox(make_sandbox: SandboxFactory) -> None:
    sandbox = make_sandbox("vm", label="stopped")
    sandbox.terminate()
    with pytest.raises(thunder.ConflictError):
        sandbox.network.update_policy(block_network=True)
