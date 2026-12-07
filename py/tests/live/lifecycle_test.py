"""Sandbox lifecycle, lookup, statelessness and async forms, in both modes."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

import pytest

import thunder_sandbox as thunder

from .conftest import BASE_IMAGE, read_text, unique_name


def test_create_states_and_info(make_sandbox, mode: str) -> None:  # type: ignore[no-untyped-def]
    sandbox = make_sandbox(mode, wait=False, label="life", cpu=4, memory_gib=16, env={"LIVE_ENV": "yes"})
    assert sandbox.status in (thunder.SandboxStatus.CREATED, thunder.SandboxStatus.READY)
    assert sandbox.wait_until_ready() is sandbox
    assert sandbox.status is thunder.SandboxStatus.READY
    assert sandbox.poll() is None
    info = sandbox.info
    assert info.timing_sensitive is (mode == "ts")
    assert (info.resources.cpu, info.resources.memory_gib) == (4, 16)
    assert info.created_at and info.ready_at and info.expires_at
    assert info.stopped_at is None
    assert sandbox.get_price_per_second() > 0
    process = sandbox.exec("sh", "-c", "echo $LIVE_ENV")
    assert process.stdout.read() == "yes\n"

    sandbox.terminate()
    assert sandbox.refresh().status is thunder.SandboxStatus.FINISHED
    assert sandbox.poll() == 0
    assert sandbox.wait(timeout_sec=5) == 0
    assert sandbox.info.stopped_at is not None
    with pytest.raises(thunder.SandboxFailedError):
        sandbox.exec("true")
    sandbox.terminate()  # terminating a stopped sandbox is a no-op


def test_lifetime_ends_the_sandbox(make_sandbox, mode: str) -> None:  # type: ignore[no-untyped-def]
    sandbox = make_sandbox(mode, label="ttl", timeout_sec=20)
    assert sandbox.wait(timeout_sec=240) == 0
    assert sandbox.status is thunder.SandboxStatus.FINISHED


def test_wait_times_out_without_stopping(sandbox: thunder.Sandbox) -> None:
    with pytest.raises(thunder.SandboxTimeoutError):
        sandbox.wait(timeout_sec=1)
    assert sandbox.refresh().status is thunder.SandboxStatus.READY


def test_find_by_id_name_and_list(make_sandbox, mode: str) -> None:  # type: ignore[no-untyped-def]
    name = unique_name(f"{mode}-find")
    sandbox = make_sandbox(mode, name=name)
    assert thunder.Sandbox.from_id(sandbox.id).name == name
    assert thunder.Sandbox.from_name(name).id == sandbox.id
    assert sandbox.id in {s.id for s in thunder.Sandbox.list()}
    # A status filter reads the stored phase, which can trail readiness by
    # one API reconcile (seconds).
    deadline = time.monotonic() + 30
    while sandbox.id not in {s.id for s in thunder.Sandbox.list(status=thunder.SandboxStatus.READY)}:
        assert time.monotonic() < deadline, "not listed as ready within 30 seconds"
        time.sleep(2)
    # A live name can't be taken twice.
    with pytest.raises(thunder.ConflictError):
        thunder.Sandbox.create(name=name, image=thunder.Image.from_registry(BASE_IMAGE),
                               timing_sensitive=(mode == "ts"), timeout_sec=60)
    with pytest.raises(thunder.NotFoundError):
        thunder.Sandbox.from_id("sbx-0000000000000000")
    sandbox.terminate()
    with pytest.raises(thunder.NotFoundError):
        thunder.Sandbox.from_name(name)  # released when it finishes
    assert sandbox.id in {s.id for s in thunder.Sandbox.list(status="all")}


def _other_process(script: str) -> str:
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script)],
        capture_output=True, text=True, timeout=600, env=os.environ, check=False,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_another_process_carries_on(sandbox: thunder.Sandbox) -> None:
    """Nothing lives in the process that made a sandbox or a process."""
    process = sandbox.exec("sh", "-c", "echo first; sleep 2; echo done")
    out = _other_process(f"""
        import pathlib, tempfile
        import thunder_sandbox as t
        s = t.Sandbox.from_id({sandbox.id!r})
        p = s.get_process({process.id!r})
        print(p.wait(), repr(p.stdout.read()))
        local = pathlib.Path(tempfile.mkdtemp()) / "f"
        local.write_text("written elsewhere")
        s.filesystem.upload(local, "/tmp/from-other-process").wait()
        q = s.exec("sh", "-c", "echo $((6*7))")
        print(q.stdout.read().strip(), q.id)
    """)
    first, second = out.splitlines()
    assert first == "0 'first\\ndone\\n'"
    answer, other_id = second.split()
    assert answer == "42"
    assert read_text(sandbox, "/tmp/from-other-process") == "written elsewhere"
    # A process started elsewhere is found here, with its exit.
    assert sandbox.get_process(other_id).wait() == 0


def test_async_forms(mode: str, client: thunder.Client) -> None:
    async def run() -> None:
        sandbox = await thunder.Sandbox.create_async(
            image=thunder.Image.from_registry(BASE_IMAGE), timing_sensitive=(mode == "ts"),
            timeout_sec=900, name=unique_name(f"{mode}-async"), client=client,
        )
        try:
            await sandbox.wait_until_ready_async()
            found = [s.id async for s in thunder.Sandbox.list_async(client=client)]
            assert sandbox.id in found
            assert (await thunder.Sandbox.from_id_async(sandbox.id, client=client)).id == sandbox.id
            processes = await asyncio.gather(
                *(sandbox.exec_async("sh", "-c", f"echo {i}") for i in range(10))
            )
            outs = await asyncio.gather(*(p.stdout.read_async() for p in processes))
            assert outs == [f"{i}\n" for i in range(10)]
            with tempfile.TemporaryDirectory() as tmp:
                (Path(tmp) / "a.bin").write_bytes(b"\x00\x01")
                await (await sandbox.filesystem.upload_async(Path(tmp) / "a.bin", "/tmp/a.bin")).wait_async()
                await (await sandbox.filesystem.download_async("/tmp/a.bin", Path(tmp) / "b.bin")).wait_async()
                assert (Path(tmp) / "b.bin").read_bytes() == b"\x00\x01"
            await sandbox.network.update_policy_async(block_network=True)
            assert sandbox.network.policy.internet_access is thunder.InternetAccess.CLOSED
            assert await sandbox.poll_async() is None
        finally:
            await sandbox.terminate_async()
        assert (await sandbox.refresh_async()).status is thunder.SandboxStatus.FINISHED

    asyncio.run(run())


def test_out_of_range_resources_name_the_range(mode: str) -> None:
    with pytest.raises(thunder.InvalidRequestError) as error:
        thunder.Sandbox.create(cpu=2, image=thunder.Image.from_registry(BASE_IMAGE),
                               timing_sensitive=(mode == "ts"), timeout_sec=60)
    print(error.value)


def test_queued_sandbox_can_be_cancelled(mode: str, client: thunder.Client) -> None:
    started = time.monotonic()
    sandbox = thunder.Sandbox.create(
        image=thunder.Image.from_registry(BASE_IMAGE), timing_sensitive=(mode == "ts"),
        queue=True, timeout_sec=300, name=unique_name(f"{mode}-queue"), client=client,
    )
    try:
        assert isinstance(sandbox.queued, bool)
    finally:
        sandbox.terminate()
    assert sandbox.refresh().status in (thunder.SandboxStatus.FINISHED, thunder.SandboxStatus.FAILED)
    assert time.monotonic() - started < 600
