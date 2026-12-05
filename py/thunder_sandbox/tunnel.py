"""``python -m thunder_sandbox.tunnel SANDBOX_ID PORT``: this process's stdin
and stdout as a TCP connection to ``PORT`` in the sandbox.

Made to be a ``ProxyCommand`` for the system's ``ssh`` (see
``sandbox.network.ssh_credential``), and works for anything else that speaks
through a command's stdin and stdout. The connection is a ``Tunnel``
(``sandbox.network.connect``), so only sandboxes that boot their image as the
whole VM can be reached.

It authenticates as the Thunder CLI does: with ``TNR_API_TOKEN`` if set, else
the credentials ``tnr login`` saved (under ``TNR_HOME``, if set). It exits 0
once the sandbox's side closes, and 1, saying why on stderr, if the tunnel
can't be opened or is lost.
"""

from __future__ import annotations

import argparse
import os
import sys
import threading

from ._common.exceptions import ThunderError
from .network import Tunnel
from .sandbox import Sandbox

CHUNK_BYTES = 64 * 1024


def _send_stdin(tunnel: Tunnel) -> None:
    """Stdin to the tunnel, then end the tunnel's sending side."""
    try:
        while data := os.read(sys.stdin.fileno(), CHUNK_BYTES):
            tunnel.write(data)
        tunnel.write_eof()
    except (ThunderError, ValueError, OSError):
        # The tunnel was lost, which the receiving side reports, or closed
        # because that side finished first.
        pass


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def run(sandbox_id: str, port: int) -> None:
    """Relay stdin and stdout to ``port`` in the sandbox until its side
    closes."""
    tunnel = Sandbox.from_id(sandbox_id).network.connect(port)
    # A daemon thread: a read of stdin can't be interrupted, and must not keep
    # the process alive once the sandbox's side has closed.
    threading.Thread(target=_send_stdin, args=(tunnel,), daemon=True).start()
    try:
        while data := tunnel.read(CHUNK_BYTES):
            _write_all(sys.stdout.fileno(), data)
    finally:
        tunnel.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m thunder_sandbox.tunnel",
        description="Relay stdin and stdout to a TCP port in a Thunder sandbox.",
    )
    parser.add_argument("sandbox_id", help="the sandbox's ID")
    parser.add_argument("port", type=int, help="the TCP port in the sandbox, 1 to 65535")
    args = parser.parse_args(argv)
    try:
        run(args.sandbox_id, args.port)
    except (ThunderError, OSError) as exc:
        print(f"thunder_sandbox.tunnel: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
