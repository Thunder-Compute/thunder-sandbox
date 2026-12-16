"""Type-checked by pyright and mypy (not run): the public pairs keep their types."""

from __future__ import annotations

from pathlib import Path

from typing_extensions import assert_type

import thunder_sandbox as thunder
from thunder_sandbox._common.types import Workspace


def blocking(client: thunder.Client) -> None:
    sandbox = thunder.Sandbox.create(cpu=8, memory_gib=64, client=client)
    assert_type(sandbox, thunder.Sandbox)
    metrics = sandbox.get_metrics()
    assert_type(metrics, thunder.SandboxMetrics)
    assert_type(metrics.cpu, thunder.CpuMetrics | None)
    assert_type(metrics.memory, thunder.MemoryMetrics | None)
    assert_type(metrics.disk, thunder.DiskMetrics | None)
    assert_type(metrics.network, thunder.NetworkMetrics | None)
    assert_type(metrics.gpus, tuple[thunder.GpuMetrics, ...])
    for gpu in metrics.gpus:
        assert_type(gpu.memory_utilization_percent, float)
    assert_type(sandbox.exec("ls"), thunder.Process[str])
    assert_type(sandbox.exec("ls", text=False), thunder.Process[bytes])
    flag = bool(len("x"))
    assert_type(sandbox.exec("ls", text=flag), thunder.Process[str] | thunder.Process[bytes])
    process = sandbox.get_process("a" * 32)
    assert_type(process, thunder.Process[str])
    assert_type(process.wait(timeout_sec=1.0), int)
    for line in process.stdout:
        assert_type(line, str)
    for found in thunder.Sandbox.list():
        assert_type(found, thunder.Sandbox)
    assert_type(sandbox.poll(), int | None)
    command = sandbox.get_command()
    assert_type(command, thunder.ImageCommand[str] | None)
    if command is not None:
        assert_type(command.state, thunder.ExecState)
        assert_type(command.returncode, int | None)
        assert_type(command.exit_reason, thunder.ExitReason | None)
        assert_type(command.wait(timeout_sec=1.0), int)
        for line in command.stderr:
            assert_type(line, str)
        command.terminate()  # type: ignore[attr-defined]
        command.stdin  # type: ignore[attr-defined]
    assert_type(process.state, thunder.ExecState)
    assert_type(client.list_workspaces(), list[Workspace])
    assert_type(sandbox.filesystem.upload("x", "/x", contents_only=True, timeout_sec=5.0), str)
    sandbox.filesystem.start_upload("x", "/x", contents_only=True, timeout_sec=5.0).wait()
    sandbox.network.update_policy(block_network=True)
    credential = sandbox.network.ssh_credential()
    assert_type(credential, thunder.SSHCredential)
    assert_type(credential.identity_file, Path)
    sandbox.ssh_command  # type: ignore[attr-defined]
    with client:
        pass
    sandbox.exec("ls", timout_sec=1)  # type: ignore[call-overload]
    thunder.Sandbox.create(memory=64)  # type: ignore[call-arg]
    thunder.Sandbox.create(
        entrypoint=["python"], cmd=["serve.py"], workdir="/app", restart=thunder.RestartPolicy.ALWAYS
    )
    thunder.Sandbox.create(restart="always")  # type: ignore[arg-type]
    image = thunder.Image.from_registry("python:3.12-slim")
    thunder.Sandbox.create(image=image, cmd=["python"], client=client)
    thunder.Sandbox.create(image=thunder.Image.from_dockerfile("./env"))
    thunder.ResolvedImage  # type: ignore[attr-defined]
    client.resolve_image(image)  # type: ignore[attr-defined]


async def awaitable(client: thunder.Client) -> None:
    sandbox = await thunder.Sandbox.create_async(client=client)
    assert_type(sandbox, thunder.Sandbox)
    assert_type(await sandbox.get_metrics_async(), thunder.SandboxMetrics)
    assert_type(await sandbox.exec_async("ls"), thunder.Process[str])
    assert_type(await sandbox.exec_async("ls", text=False), thunder.Process[bytes])
    process = await sandbox.get_process_async("a" * 32, text=False)
    assert_type(process, thunder.Process[bytes])
    assert_type(await process.wait_async(), int)
    command = await sandbox.get_command_async(text=False)
    assert_type(command, thunder.ImageCommand[bytes] | None)
    if command is not None:
        await command.refresh_async()
        assert_type(await command.poll_async(), int | None)
        async for chunk in command.stdout:
            assert_type(chunk, bytes)
    async for line in process.stdout:
        assert_type(line, bytes)
    async for found in thunder.Sandbox.list_async():
        assert_type(found, thunder.Sandbox)
    assert_type(await sandbox.filesystem.download_async("/x", "x"), str)
    transfer = await sandbox.filesystem.start_download_async("/x", "x")
    assert_type(transfer, thunder.Transfer)
    assert_type(transfer.progress, thunder.TransferProgress)
    assert_type(await transfer.wait_async(), str)
    assert_type(await sandbox.network.ssh_credential_async(), thunder.SSHCredential)
    async with client:
        pass
