"""Sandbox.exec, Process and StreamReader/StreamWriter, in both modes."""

from __future__ import annotations

import asyncio
import time

import pytest

import thunder_sandbox as thunder

from .conftest import sh, supports


def test_argv_no_shell(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("echo", "a b", "$HOME", "'q'")
    assert process.stdout.read() == "a b $HOME 'q'\n"
    assert process.wait() == 0
    assert process.state is thunder.ExecState.ENDED
    assert process.exit_reason is thunder.ExitReason.EXITED
    assert process.returncode == 0


def test_exit_code_and_stderr(sandbox: thunder.Sandbox) -> None:
    code, out, err = sh(sandbox, "echo out; echo err >&2; exit 7")
    assert (code, out, err) == (7, "out\n", "err\n")


def test_missing_executable(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("definitely-not-a-command-xyz")
    code = process.wait()
    assert code == 127, (code, process.stderr.read())


def test_default_identity_and_workdir(sandbox: thunder.Sandbox) -> None:
    code, out, _ = sh(sandbox, "id -u; id -g; pwd; echo $HOME")
    assert code == 0
    uid, gid, cwd, home = out.split("\n")[:4]
    assert (uid, gid) == ("0", "0")
    assert cwd == "/"
    assert home == "/root"


def test_workdir(sandbox: thunder.Sandbox) -> None:
    code, out, _ = sh(sandbox, "pwd", workdir="/tmp")
    assert (code, out) == (0, "/tmp\n")


def test_relative_workdir_refused(sandbox: thunder.Sandbox) -> None:
    with pytest.raises(thunder.InvalidRequestError):
        sandbox.exec("pwd", workdir="tmp")


def test_missing_workdir(sandbox: thunder.Sandbox) -> None:
    # The exit code of a process that can't start is not part of the
    # contract; print it so channels can be compared.
    process = sandbox.exec("pwd", workdir="/does/not/exist")
    code = process.wait()
    err = process.stderr.read()
    print(f"missing workdir: exit {code}, stderr {err!r}")
    assert code != 0
    assert "/does/not/exist" in err


def test_env(sandbox: thunder.Sandbox) -> None:
    code, out, _ = sh(sandbox, 'printf "%s|%s" "$FOO" "$EMPTY"', env={"FOO": "bar baz", "EMPTY": ""})
    assert (code, out) == (0, "bar baz|")


def test_image_env_visible(sandbox: thunder.Sandbox) -> None:
    # python:3.12-slim sets PYTHON_VERSION and PATH in its ENV.
    code, out, _ = sh(sandbox, 'echo "$PYTHON_VERSION"; command -v python3')
    assert code == 0
    version, python = out.split("\n")[:2]
    assert version.startswith("3.12"), out
    assert python.endswith("python3")


def test_user_and_group(sandbox: thunder.Sandbox) -> None:
    code, out, _ = sh(sandbox, "id -u; id -g; echo $HOME", user="nobody")
    assert code == 0, out
    uid, _gid, home = out.split("\n")[:3]
    assert uid == "65534"
    assert home != "/root"
    code, out, _ = sh(sandbox, "id -u; id -g", user=1234, group=2345)
    assert (code, out) == (0, "1234\n2345\n")


@pytest.mark.parametrize("identity", [{"user": "no-such-user-xyz"}, {"user": "root", "group": "no-such-group-xyz"}])
def test_unknown_user_or_group(sandbox: thunder.Sandbox, identity: dict[str, str]) -> None:
    # A process that can't start fails with the reason on stderr; the exit
    # code is printed for comparison across channels.
    process = sandbox.exec("id", **identity)  # type: ignore[call-overload]
    code = process.wait()
    err = process.stderr.read()
    print(f"{identity}: exit {code}, stderr {err!r}")
    assert code != 0
    assert next(reversed(identity.values())) in err


def test_umask(sandbox: thunder.Sandbox) -> None:
    code, out, _ = sh(sandbox, "umask")
    assert (code, out) == (0, "0022\n")
    if not supports(sandbox, "umask"):
        with pytest.raises(thunder.UnsupportedFeatureError):
            sandbox.exec("true", umask=0o077)
        return
    code, out, _ = sh(sandbox, "umask", umask=0o077)
    assert (code, out) == (0, "0077\n")


def test_stdin_refused_where_unsupported(sandbox: thunder.Sandbox) -> None:
    if supports(sandbox, "stdin"):
        pytest.skip("this channel supports stdin")
    with pytest.raises(thunder.UnsupportedFeatureError):
        sandbox.exec("cat", stdin=True)


def test_stdin(sandbox: thunder.Sandbox) -> None:
    if not supports(sandbox, "stdin"):
        pytest.skip("stdin is unsupported on this channel (refusal checked above)")
    process = sandbox.exec("cat", stdin=True)
    process.stdin.write("hello\n")
    process.stdin.write("world\n")
    process.stdin.write_eof()
    process.stdin.drain()
    assert process.stdout.read() == "hello\nworld\n"
    assert process.wait() == 0


def test_stdin_large_binary(sandbox: thunder.Sandbox) -> None:
    if not supports(sandbox, "stdin"):
        pytest.skip("stdin is unsupported on this channel")
    payload = bytes(range(256)) * 40000  # ~10 MiB
    process = sandbox.exec("sha256sum", stdin=True, text=False)
    process.stdin.write(payload)
    process.stdin.write_eof()
    process.stdin.drain()
    import hashlib

    assert process.stdout.read().split()[0].decode() == hashlib.sha256(payload).hexdigest()
    assert process.wait() == 0


def test_no_stdin_is_devnull(sandbox: thunder.Sandbox) -> None:
    code, out, _ = sh(sandbox, "cat; echo done")
    assert (code, out) == (0, "done\n")


def test_binary_output(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("python3", "-c", "import sys; sys.stdout.buffer.write(bytes(range(256)))", text=False)
    assert process.stdout.read() == bytes(range(256))
    assert process.wait() == 0


def test_invalid_utf8_replaced(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("printf", "a\\377b")
    assert process.stdout.read() == "a�b"


def test_large_output(sandbox: thunder.Sandbox) -> None:
    # 64 MiB on stdout.
    process = sandbox.exec("sh", "-c", "head -c 67108864 /dev/zero", text=False)
    total = 0
    while chunk := process.stdout.read(1 << 20):
        total += len(chunk)
    assert total == 64 << 20
    assert process.wait() == 0


def test_streaming_lines(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("sh", "-c", "for i in 1 2 3; do echo line$i; sleep 1; done")
    started = time.monotonic()
    first = process.stdout.readline()
    assert first == "line1\n"
    # The first line arrives before the process ends.
    assert time.monotonic() - started < 2.5
    assert list(process.stdout) == ["line2\n", "line3\n"]
    assert process.wait() == 0


def test_capture_disabled(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("sh", "-c", "echo out; echo err >&2", capture_stdout=False, capture_stderr=False)
    assert process.wait() == 0
    assert process.stdout.read() == ""
    assert process.stderr.read() == ""


def test_timeout(sandbox: thunder.Sandbox) -> None:
    if not supports(sandbox, "timeout_sec"):
        with pytest.raises(thunder.UnsupportedFeatureError):
            sandbox.exec("sleep", "60", timeout_sec=2)
        return
    started = time.monotonic()
    process = sandbox.exec("sleep", "60", timeout_sec=2, grace_period_sec=1)
    code = process.wait()
    assert time.monotonic() - started < 20
    assert process.exit_reason is thunder.ExitReason.TIMED_OUT
    assert code in (143, 137)


def test_terminate(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("sleep", "60")
    time.sleep(1)
    assert process.poll() is None
    process.terminate()
    assert process.state is thunder.ExecState.ENDED
    assert process.exit_reason is thunder.ExitReason.TERMINATED
    assert process.wait() == 143


def test_terminate_ignoring_sigterm(sandbox: thunder.Sandbox) -> None:
    # The SSH channels fix the grace period at its default, 5 s.
    grace = {"grace_period_sec": 1} if supports(sandbox, "grace_period_sec") else {}
    process = sandbox.exec("sh", "-c", "trap '' TERM; sleep 60", **grace)  # type: ignore[call-overload]
    time.sleep(1)
    started = time.monotonic()
    process.terminate()
    assert process.wait() == 137
    assert time.monotonic() - started < 15


_FIND_SLEEP_300 = """
import os
for pid in filter(str.isdigit, os.listdir("/proc")):
    try:
        if open(f"/proc/{pid}/cmdline", "rb").read() == b"sleep\\x00300\\x00":
            print(pid)
    except OSError:
        pass
"""


def test_terminate_kills_group(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("sh", "-c", "sleep 300 & sleep 300 & wait")
    time.sleep(1)
    process.terminate()
    process.wait()
    process = sandbox.exec("python3", "-c", _FIND_SLEEP_300)
    assert process.stdout.read() == ""
    assert process.wait() == 0


def test_wait_timeout_does_not_kill(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("sleep", "5")
    with pytest.raises(thunder.SandboxTimeoutError):
        process.wait(timeout_sec=0.5)
    assert process.wait() == 0


def test_get_process_reattach(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("sh", "-c", "echo first; sleep 2; echo second")
    other = thunder.Sandbox.from_id(sandbox.id).get_process(process.id)
    assert other.id == process.id
    assert other.stdout.read() == "first\nsecond\n"
    assert other.wait() == 0


def test_retain_and_cleanup(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec("echo", "kept", retain=True)
    assert process.stdout.read() == "kept\n"
    assert process.wait() == 0
    again = sandbox.get_process(process.id)
    assert again.stdout.read() == "kept\n"
    assert again.wait() == 0
    again.cleanup()


def test_get_process_unknown(sandbox: thunder.Sandbox) -> None:
    with pytest.raises(thunder.NotFoundError):
        sandbox.get_process("f" * 32)


def test_pty(sandbox: thunder.Sandbox) -> None:
    # A PTY process takes input on every channel.
    process = sandbox.exec("sh", "-c", "tty >/dev/null && echo tty; stty size; read x; echo got:$x",
                           pty=True, pty_rows=30, pty_cols=100)
    process.stdin.write("abc\n")
    process.stdin.drain()
    out = ""
    deadline = time.monotonic() + 30
    while "got:abc" not in out and time.monotonic() < deadline:
        chunk = process.stdout.read(1024)
        if not chunk:
            break
        out += chunk
    assert process.wait() == 0
    assert "tty" in out and "30 100" in out and "got:abc" in out, out
    assert process.stderr.read() == ""


def test_a_write_reaches_the_process_without_drain(sandbox: thunder.Sandbox) -> None:
    # write starts sending: an interactive reply needs no drain.
    process = sandbox.exec("sh", "-c", "read x; echo got:$x", pty=True)
    process.stdin.write("abc\n")
    out = ""
    deadline = time.monotonic() + 30
    while "got:abc" not in out and time.monotonic() < deadline:
        chunk = process.stdout.read(1024)
        if not chunk:
            break
        out += chunk
    assert "got:abc" in out, out
    assert process.wait(timeout_sec=30) == 0


def test_pty_resize(sandbox: thunder.Sandbox) -> None:
    process = sandbox.exec(
        "sh", "-c", "trap 'stty size' WINCH; stty size; sleep 3; stty size", pty=True, pty_rows=24, pty_cols=80
    )
    time.sleep(1)
    process.resize(40, 120)
    out = process.stdout.read()
    assert process.wait() == 0
    assert "24 80" in out and "40 120" in out, out


def test_many_concurrent(sandbox: thunder.Sandbox) -> None:
    async def run() -> list[str]:
        async def one(i: int) -> str:
            process = await sandbox.exec_async("sh", "-c", f"sleep 1; echo {i}")
            out = await process.stdout.read_async()
            assert await process.wait_async() == 0
            return out

        return await asyncio.gather(*(one(i) for i in range(40)))

    outs = asyncio.run(run())
    assert outs == [f"{i}\n" for i in range(40)]


def test_threads(sandbox: thunder.Sandbox) -> None:
    from concurrent.futures import ThreadPoolExecutor

    def one(i: int) -> str:
        return sh(sandbox, f"echo {i}")[1]

    with ThreadPoolExecutor(16) as pool:
        assert list(pool.map(one, range(32))) == [f"{i}\n" for i in range(32)]


def test_long_argv(sandbox: thunder.Sandbox) -> None:
    big = "x" * 100_000
    process = sandbox.exec("python3", "-c", "import sys; print(len(sys.argv[1]))", big)
    assert process.stdout.read() == "100000\n"


def test_invalid_args(sandbox: thunder.Sandbox) -> None:
    with pytest.raises((thunder.InvalidRequestError, TypeError)):
        sandbox.exec()
    with pytest.raises(thunder.InvalidRequestError):
        sandbox.exec("echo", "a\0b")
