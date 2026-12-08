"""A sandbox reached through Thunder's gateways (the gRPC channel).

Runs on VM-root sandboxes, which always use the gRPC channel once ready.
"""

from __future__ import annotations

import hashlib
import os
import time
from pathlib import Path

import pytest

import thunder_sandbox as thunder
from thunder_sandbox.channels.grpc_channel import GRPCChannel

from .conftest import channel

MIB = 1 << 20


@pytest.fixture
def vm(make_sandbox) -> thunder.Sandbox:  # type: ignore[no-untyped-def]
    return make_sandbox("vm", label="grpc")


def _grpc(sandbox: thunder.Sandbox) -> GRPCChannel:
    made = channel(sandbox)
    assert isinstance(made, GRPCChannel), type(made).__name__
    return made


def test_a_ready_vm_root_sandbox_uses_grpc(vm: thunder.Sandbox) -> None:
    assert not vm.info.timing_sensitive
    assert vm.info._gateway_enabled
    _grpc(vm)
    # Another client finds it the same way.
    assert isinstance(channel(thunder.Sandbox.from_id(vm.id)), GRPCChannel)


def test_first_call_right_after_ready(make_sandbox) -> None:  # type: ignore[no-untyped-def]
    """The networker endpoint and the gateways can lag readiness by seconds;
    the first call right after wait_until_ready must still succeed."""
    sandbox = make_sandbox("vm", label="first", wait=False)
    sandbox.wait_until_ready()
    started = time.monotonic()
    process = sandbox.exec("echo", "first")
    assert process.stdout.read() == "first\n"
    assert process.wait() == 0
    print(f"first exec after ready: {time.monotonic() - started:.2f}s")
    assert isinstance(sandbox._channel, GRPCChannel)


def test_a_refused_token_is_renewed(vm, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    tokens = _grpc(vm)._tokens
    fetches = 0
    real_fetch = tokens._fetch

    async def counted_fetch() -> None:
        nonlocal fetches
        fetches += 1
        await real_fetch()

    monkeypatch.setattr(tokens, "_fetch", counted_fetch)
    # As if the token had expired between the client's check and the call.
    tokens._token = "not-a-token"
    tokens._renew_at = time.monotonic() + 600
    process = vm.exec("sh", "-c", "echo renewed")
    assert process.stdout.read() == "renewed\n"
    assert fetches == 1


def test_a_token_is_renewed_before_it_expires(vm, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    # Counted, not compared: Ed25519 is deterministic and iat has whole
    # seconds, so a renewal in the same second returns the same token.
    tokens = _grpc(vm)._tokens
    fetches = 0
    real_fetch = tokens._fetch

    async def counted_fetch() -> None:
        nonlocal fetches
        fetches += 1
        await real_fetch()

    monkeypatch.setattr(tokens, "_fetch", counted_fetch)
    tokens._renew_at = time.monotonic()  # due now
    assert vm.exec("true").wait() == 0
    assert fetches == 1


def _progress_until_done(transfer: thunder.Transfer) -> list[thunder.TransferProgress]:
    """Every distinct progress seen while ``transfer`` runs, polling it."""
    seen = [transfer.progress]
    while seen[-1].phase not in (thunder.TransferPhase.DONE, thunder.TransferPhase.FAILED):
        time.sleep(0.05)
        if transfer.progress != seen[-1]:
            seen.append(transfer.progress)
    transfer.wait()
    return seen


def _check_progress(seen: list[thunder.TransferProgress], *, at_least: int) -> None:
    last = seen[-1]
    assert last.phase is thunder.TransferPhase.DONE
    assert last.bytes_total is not None and last.bytes_total >= at_least
    assert last.bytes_done == last.bytes_total
    done = [p.bytes_done or 0 for p in seen]
    assert done == sorted(done), "bytes_done went backwards"
    # Counted along the way, not only at the end.
    assert any(0 < (p.bytes_done or 0) < last.bytes_total for p in seen), seen


def test_large_streams(vm: thunder.Sandbox, tmp_path: Path) -> None:
    _grpc(vm)
    # 100 MiB each way through the filesystem.
    data = os.urandom(100 * MIB)
    (tmp_path / "big.bin").write_bytes(data)
    started = time.monotonic()
    upload = vm.filesystem.start_upload(tmp_path / "big.bin", "/tmp/big.bin")
    seen = _progress_until_done(upload)
    up = time.monotonic() - started
    _check_progress(seen, at_least=100 * MIB)
    started = time.monotonic()
    download = vm.filesystem.start_download("/tmp/big.bin", tmp_path / "back.bin")
    seen = _progress_until_done(download)
    down = time.monotonic() - started
    _check_progress(seen, at_least=100 * MIB)
    assert hashlib.sha256((tmp_path / "back.bin").read_bytes()).digest() == hashlib.sha256(data).digest()
    process = vm.exec("sha256sum", "/tmp/big.bin")
    assert process.stdout.read().split()[0] == hashlib.sha256(data).hexdigest()
    print(f"100 MiB up {up:.1f}s, down {down:.1f}s")

    # 64 MiB of stdout, read as it comes.
    process = vm.exec("sh", "-c", "head -c 67108864 /dev/zero | tr '\\0' 'x'")
    total = 0
    while chunk := process.stdout.read(MIB):
        total += len(chunk)
    assert total == 64 * MIB
    assert process.wait() == 0

    # 32 MiB of stdin.
    process = vm.exec("wc", "-c", stdin=True)
    block = "y" * MIB
    for _ in range(32):
        process.stdin.write(block)
    process.stdin.write_eof()
    process.stdin.drain()
    assert process.stdout.read().strip() == str(32 * MIB)


def test_a_process_killed_while_streaming(vm: thunder.Sandbox) -> None:
    _grpc(vm)
    process = vm.exec("sh", "-c", "while :; do echo tick; sleep 0.05; done")
    assert process.stdout.readline() == "tick\n"
    process.terminate(grace_period_sec=1)
    process.wait(timeout_sec=30)
    assert process.exit_reason is thunder.ExitReason.TERMINATED
    process.stdout.read()  # ends rather than hangs
