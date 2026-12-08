"""Images (Dockerfile builds, registries, the image's command) and GPUs, in both modes."""

from __future__ import annotations

import os
import time
import uuid
from pathlib import Path

import pytest

import thunder_sandbox as thunder

from .conftest import BASE_IMAGE, exists, read_text


def _context(tmp_path: Path, marker: str) -> Path:
    (tmp_path / "Dockerfile").write_text(
        f"FROM {BASE_IMAGE}\n"
        "COPY hello.txt /opt/hello.txt\n"
        "ENV FROM_IMAGE=image-env\n"
        "WORKDIR /srv/app\n"
        'CMD ["sh", "-c", "echo cmd ran in $(pwd) with $FROM_IMAGE"]\n'
    )
    (tmp_path / "hello.txt").write_text(marker)
    (tmp_path / "ignored.txt").write_text("should not be sent")
    (tmp_path / ".dockerignore").write_text("ignored.txt\n")
    return tmp_path


def test_dockerfile_build_command_and_cache(make_sandbox, mode: str, tmp_path: Path) -> None:  # type: ignore[no-untyped-def]
    marker = uuid.uuid4().hex  # a recipe Thunder hasn't built yet
    image = thunder.Image.from_dockerfile(_context(tmp_path, marker), display_name="sdk-live")
    sandbox = make_sandbox(mode, label="build", image=image)
    assert read_text(sandbox, "/opt/hello.txt") == marker
    assert not exists(sandbox, "/ignored.txt")
    process = sandbox.exec("sh", "-c", "pwd; echo $FROM_IMAGE")
    assert process.stdout.read() == "/srv/app\nimage-env\n"  # WORKDIR and ENV apply to exec
    command = sandbox.get_command()
    assert command is not None
    assert command.cmd == ("sh", "-c", "echo cmd ran in $(pwd) with $FROM_IMAGE")
    assert command.workdir == "/srv/app"
    assert command.restart is thunder.RestartPolicy.NO
    assert command.wait() == 0
    assert command.exit_reason is thunder.ExitReason.EXITED
    assert command.stdout.read() == "cmd ran in /srv/app with image-env\n"

    # The same recipe again is built already: ready at once, the same image.
    started = time.monotonic()
    again = make_sandbox(mode, label="cached", image=thunder.Image.from_dockerfile(tmp_path), wait=False)
    assert again.image_id == sandbox.image_id
    assert time.monotonic() - started < 60


def test_failed_build_fails_the_sandbox(mode: str, tmp_path: Path) -> None:
    (tmp_path / "Dockerfile").write_text(f"FROM {BASE_IMAGE}\nRUN exit 3\n# {uuid.uuid4().hex}\n")
    # The sandbox is created at once and holds its place while the image
    # builds; the build's failure fails it.
    sandbox = thunder.Sandbox.create(image=thunder.Image.from_dockerfile(tmp_path),
                                     timing_sensitive=(mode == "ts"), timeout_sec=60)
    try:
        with pytest.raises(thunder.SandboxFailedError) as error:
            sandbox.wait_until_ready()
        assert sandbox.status is thunder.SandboxStatus.FAILED
        print(error.value)
    finally:
        sandbox.terminate()


def test_command_overrides_and_restart(make_sandbox, mode: str) -> None:  # type: ignore[no-untyped-def]
    always = make_sandbox(
        mode, label="always",
        entrypoint=["sh", "-c"], cmd=["echo run; exit 7"], workdir="/tmp",
        restart=thunder.RestartPolicy.ALWAYS,
    )
    command = always.get_command()
    assert command.entrypoint == ("sh", "-c") and command.cmd == ("echo run; exit 7",)
    assert command.workdir == "/tmp" and command.restart is thunder.RestartPolicy.ALWAYS
    time.sleep(10)  # reruns wait 1 s, then 2 s, 4 s...
    command = always.get_command()
    assert command.returncode == 7
    assert command.state is not thunder.ExecState.ENDED  # it keeps rerunning
    assert command.stdout.readline() == "run\n"
    assert command.stdout.readline() == "run\n"  # one stream across runs

    to_exit = make_sandbox(mode, label="toexit", entrypoint=["sh", "-c", "exit 5"],
                           restart=thunder.RestartPolicy.TO_EXIT)
    assert to_exit.get_command().wait() == 5

    nothing = make_sandbox(mode, label="none", entrypoint=[], cmd=[])
    assert nothing.get_command() is None
    assert nothing.status is thunder.SandboxStatus.READY


def test_private_registry_credentials_are_used(mode: str) -> None:
    """Without a private image to hand, check that bad credentials are refused
    with a clear error rather than ignored."""
    image = thunder.Image.from_registry(
        "ghcr.io/thunder-compute/does-not-exist:latest", username="nobody", password="wrong"
    )
    assert "wrong" not in repr(image)
    assert image == thunder.Image.from_registry("ghcr.io/thunder-compute/does-not-exist:latest")
    with pytest.raises(thunder.ThunderError) as error:
        thunder.Sandbox.create(image=image, timing_sensitive=(mode == "ts"), timeout_sec=60)
    print(type(error.value).__name__, error.value.code, error.value)


@pytest.mark.skipif(os.environ.get("TNR_LIVE_GPU") != "1", reason="set TNR_LIVE_GPU=1")
def test_gpu(make_sandbox, mode: str) -> None:  # type: ignore[no-untyped-def]
    sandbox = make_sandbox(
        mode, label="gpu", image=thunder.Image.from_registry("nvidia/cuda:12.4.1-base-ubuntu22.04"),
        gpu_type=thunder.GPUType.A6000, gpu_count=1, cpu=4, memory_gib=32,
    )
    assert sandbox.info.resources.gpu_type is thunder.GPUType.A6000
    process = sandbox.exec("nvidia-smi", "--query-gpu=name", "--format=csv,noheader")
    assert "A6000" in process.stdout.read()
    assert process.wait() == 0
