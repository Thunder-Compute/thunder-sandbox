# Thunder Sandbox for Python

Run code in isolated cloud sandboxes on Thunder Compute: create a sandbox from
any container image, with or without GPUs, run commands in it, move files in
and out, and control its network.

Every call that does I/O comes in two forms: `x()` blocks, and
`await x_async()` doesn't. Both work from any thread, in any mix.

## Installation

Thunder Sandbox requires Python 3.10 or newer.

```bash
pip install thunder-sandbox
```

It uses the same account as the Thunder CLI. Log in once:

```bash
tnr login
```

or set `TNR_API_TOKEN` (and `TNR_API_URL` for a non-default API).

## Quick start

```python
import thunder_sandbox as thunder

sandbox = thunder.Sandbox.create(
    image=thunder.Image.from_registry("python:3.12-slim"),
    gpu_type=thunder.GPUType.A6000,
    gpu_count=1,
    timeout_sec=900,
)
try:
    sandbox.wait_until_ready()

    process = sandbox.exec("python", "-c", "print('hello from Thunder')")
    print(process.stdout.read())
    print("exit code:", process.wait())
finally:
    sandbox.terminate()
```

The same, without blocking:

```python
import asyncio
import thunder_sandbox as thunder


async def main() -> None:
    sandbox = await thunder.Sandbox.create_async(
        image=thunder.Image.from_registry("python:3.12-slim"),
    )
    try:
        await sandbox.wait_until_ready_async()
        process = await sandbox.exec_async("python", "--version")
        print(await process.stdout.read_async())
        await process.wait_async()
    finally:
        await sandbox.terminate_async()


asyncio.run(main())
```

## Sandboxes

`Sandbox.create` returns once Thunder has accepted the sandbox; it may still be
starting or queued, and `wait_until_ready()` waits for it. Every sandbox boots
its image as a VM, unless created with `timing_sensitive=True`, which runs the
image as a gVisor container with physical GPUs passed through. Commands run in
it as root.

To boot as a VM, an image runs its own systemd as PID 1, so it must be Debian,
Ubuntu, Fedora, CentOS Stream, Rocky Linux, AlmaLinux, Arch Linux or openSUSE.

```python
sandbox = thunder.Sandbox.create(
    image=thunder.Image.from_dockerfile("./my-image"),
    name="training-run",            # an optional label, not an address
    env={"EXPERIMENT": "baseline"},
    timeout_sec=3600,               # lifetime from readiness; None for no limit
    cpu=8, memory_gib=64, storage_gib=100,
    gpu_type=thunder.GPUType.H100,
    gpu_count=1,                    # 1, 2, 4 or 8; CPU-only is GPUType.NONE with 0
    queue=True,                     # wait for capacity instead of failing
)
```

- **Lifetime:** `timeout_sec` counts from readiness, in whole seconds (default
  300). `terminate()` stops a sandbox early, and cancels one still queued.
- **Finding sandboxes:** a sandbox is addressed by its `id`.
  `Sandbox.from_id(id)` gets one, `Sandbox.from_name(name)` finds the one live
  sandbox with that name, and `Sandbox.list()` iterates a workspace's
  sandboxes, newest first:

  ```python
  for sandbox in thunder.Sandbox.list(status="active"):
      print(sandbox.id, sandbox.name, sandbox.status.value)
  ```

- **State:** `sandbox.status`, `sandbox.info` (resources, network policy,
  timestamps such as `ready_at` and `expires_at`) are as last read;
  `refresh()` reads them again. `wait()` returns 0 once the sandbox has
  finished and 1 if it failed; `poll()` returns None while it is live.
- **Comparable hardware:** sandboxes created with the same `cohort` name run
  on the same hardware group (the same CPU and GPU models, configured alike),
  so their performance can be compared. A cohort may hold VM and
  timing-sensitive sandboxes alike. The first sandbox binds the cohort to
  a group, and the binding holds while any of its sandboxes is live and for 10
  minutes after the last one ends. `sandbox.hardware_group` names the group;
  it is None where Thunder doesn't group hardware yet, and the sandbox may then
  run on any hardware.

  ```python
  sandboxes = [
      thunder.Sandbox.create(image=image, cohort="eval-42", queue=True)
      for _ in range(16)
  ]
  ```

- **Pricing:** `sandbox.get_price_per_second()` is its resources' current rate
  in USD, with the timing-sensitive and region multipliers applied;
  `thunder.Client.default().get_pricing()` returns the rates and multipliers.
- **Regions:** `thunder.Client.default().get_regions()` returns the regions a
  sandbox can ask for now (`broad`, `narrow_area`, `narrow_country`); pass any
  of them as `region=` to `create`.

If anything fails after Thunder accepted the sandbox, including cancellation,
`create` stops it before raising.

## Images

An `Image` is a recipe that Thunder builds or imports when a sandbox is created
from it, and reuses for every later sandbox with the same recipe.

`create` returns at once. While the image builds, the sandbox's status is
`building`: it already counts against your sandbox limit, and once the image is
ready it is queued for capacity and boots. A start that would not fit current
capacity is refused unless it passes `queue=True`. `wait_until_ready()` waits out
the build first and applies its `timeout_sec` to booting; a failed build fails
the sandbox, with the build's error. Sandboxes started from the same recipe at
once share one build, and a Dockerfile's build context is uploaded only when
Thunder doesn't already have that exact context.

```python
# A public or private registry image.
image = thunder.Image.from_registry("python:3.12-slim")
image = thunder.Image.from_registry(
    "ghcr.io/org/app:1.4", username="me", password=os.environ["GHCR_TOKEN"]
)

# A directory with a Dockerfile, filtered by its .dockerignore. The context is
# read at each create, and uploaded only when Thunder hasn't built it before.
image = thunder.Image.from_dockerfile("./my-image")
```

A private base image in a Dockerfile's `FROM` takes `registry_host`,
`registry_username` and `registry_password`; the credential is offered only to
that host. Credentials are never part of an image's identity, so the same
recipe with different credentials is the same image.

### When an image build fails

A sandbox whose image fails to build ends `failed`, and `wait_until_ready()`
(or any call that needs the sandbox ready) raises `thunder.ImageBuildError`, a
`SandboxFailedError`. Its message alone says what failed and what to do; its
attributes say the same for code:

```python
try:
    sandbox.wait_until_ready()
except thunder.ImageBuildError as e:
    if e.user_error:            # the image is at fault: fix it, then create again
        print(e.step, e.exit_code)  # "[4/7] RUN pip install foo", 1
        print(e.log)                # the last lines of that step's output
    elif e.platform_error:      # Thunder failed to build it: create again
        print(e.build_failure.code) # for example "INTERNAL_ERROR"
    else:                       # Thunder can't tell: read the error and decide
        print(e.error)              # the build's error text
        print(e.log)                # and its last output lines, if any
```

`e.cause` says whose fault it is:

- `"user"`: the image is at fault, such as a Dockerfile step that failed or an
  image that can't boot. Fix it and create the sandbox again.
- `"platform"`: Thunder failed to build it. The image is fine; create the
  sandbox again.
- `"unknown"`: Thunder can't tell, such as a base image that couldn't be pulled
  (a typo in its name, or its registry being down) or a `COPY` source that is
  missing. `e.error` (and `e.log`, when there is one) says which: fix the image
  if it points there, otherwise create the sandbox again.

`e.build_failure.code` is Thunder's code for the failure (`e.code`, as on any
`SandboxFailedError`, is the sandbox's: `sandbox_image_build_failed`). To
inspect instead of catching, read `sandbox.build_failure` (a
`thunder.BuildFailure` with the same fields, or None) after `sandbox.refresh()`.

### The image's command

A sandbox runs its image's `ENTRYPOINT` and `CMD`, which `create` can override
as `docker run` does:

```python
sandbox = thunder.Sandbox.create(
    image=image,
    cmd=["python", "serve.py"],      # [] clears the image's CMD
    workdir="/app",                  # also where exec starts
    restart=thunder.RestartPolicy.ALWAYS,
)

command = sandbox.get_command()      # None if there's nothing to run
for line in command.stdout:          # follows it, as docker logs -f does
    print(line, end="")
```

`RestartPolicy.NO` (the default) runs the command at most once, `TO_EXIT` runs
it again after an interruption until it exits on its own, and `ALWAYS` runs it
again after every exit. The sandbox stays up whatever the command does. Under
`ALWAYS` the command never ends, so `command.wait()` and `command.stdout.read()`
don't return; follow its output line by line, as above.

## Running commands

`exec` runs its arguments as argv, with no shell, and returns once the process
has started:

```python
process = sandbox.exec(
    "python", "train.py",
    workdir="/app",
    env={"MODEL": "llama"},
    user=1000,                   # a name or numeric ID; default root
    timeout_sec=600,             # enforced in the sandbox
)
for line in process.stdout:      # or: async for line in process.stdout
    print(line, end="")
exit_code = process.wait()
```

- **Output** is captured by default (`capture_stdout`, `capture_stderr`) and
  read as text, or as bytes with `text=False`.
- **Input:** `stdin=True` gives the process a stdin: `process.stdin.write(...)`
  sends in the background, and `process.stdin.drain()` waits until the
  process has accepted everything written.
- **Terminals:** `pty=True` runs it in a terminal; `process.resize(rows, cols)`
  changes its size.
- **Stopping:** `process.terminate()` sends SIGTERM to its process group, then
  SIGKILL after `grace_period_sec` (default 5).
- **State:** `process.state` (`STARTING`, `RUNNING`, `ENDED`),
  `process.returncode` and `process.exit_reason` (`EXITED`, `TERMINATED`,
  `TIMED_OUT` or `INTERRUPTED`).
- **Finding it again:** `sandbox.get_process(process.id)` reattaches, from any
  client. Its output is removed once the process has ended and the output has
  been read to the end; `retain=True` keeps it until `process.cleanup()`.

## Metrics

`sandbox.get_metrics()` returns an immutable `SandboxMetrics` snapshot. Use `await sandbox.get_metrics_async()` in async code. Each call reads a new snapshot and leaves earlier ones unchanged.

```python
metrics = sandbox.get_metrics()
if metrics.memory is not None:
    print(f"Memory used: {metrics.memory.used_bytes / 1024**3:.2f} GiB")
for gpu in metrics.gpus:
    print(f"GPU {gpu.index}: {gpu.utilization_percent}% busy")
```

| Section | Fields |
| --- | --- |
| `cpu` | `usage_sec`, `limit_cores` |
| `memory` | `used_bytes`, `cache_bytes`, `limit_bytes`, `oom_kills` |
| `disk` | `used_bytes`, `limit_bytes`, `read_bytes`, `write_bytes`, `inodes_used`, `inodes_limit` |
| `network` | `rx_bytes`, `tx_bytes`, `rx_packets`, `tx_packets` |
| Each entry in `gpus` | `index`, `utilization_percent`, `memory_used_bytes`, `memory_total_bytes`, `memory_utilization_percent` |

An unavailable section is `None`. `gpus` is a tuple in GPU index order, empty when there are no GPUs or no readings available. GPU readings may be older than the other sections. GPU memory utilization is the percentage of the driver's sample period spent reading or writing device memory, not the percentage of memory capacity used.

CPU `usage_sec`, memory `oom_kills`, disk `read_bytes`/`write_bytes`, and all network fields are cumulative counters since boot. Calculate rates from two samples with the same `boot_id`, dividing the counter's change by the change in `sampled_at_sec` (seconds since boot, not a wall-clock timestamp). For CPU, this gives average cores consumed; divide by `limit_cores` and multiply by 100 for the percentage of CPU capacity used. Discard the interval if the boot IDs differ or the elapsed time is not positive.

The call waits for startup as `exec` does. Sandboxes reached over SSH, or servers without metrics support, raise `UnsupportedFeatureError`.

## Files

`sandbox.filesystem` copies files and directories in and out, as `docker cp`
does: a path that is an existing directory receives the source inside it, and
missing parent directories are created.

```python
sandbox.filesystem.upload("./data", "/data")
sandbox.filesystem.upload("./src/.", "/app")      # the contents only
sandbox.filesystem.download("/app/results", "./results")
```

`upload` and `download` return once the copy has finished, with the path it
was put at, and raise if it failed. Awaiting `upload_async` or
`download_async` does the same, and cancelling it cancels the copy.

To follow a long copy, or do other work while it runs, `start_upload` and
`start_download` return a `Transfer` as soon as the copy has started. A bad
argument raises from them; anything later only from `wait()` (or
`await wait_async()`), which waits for the copy to finish and returns where it
was put. Meanwhile `progress` says how far it has got, without asking the
sandbox:

```python
transfer = sandbox.filesystem.start_upload("./dataset", "/data")
while transfer.progress.phase not in (thunder.TransferPhase.DONE, thunder.TransferPhase.FAILED):
    p = transfer.progress                # phase, bytes_done, bytes_total
    print(p.phase.value, p.bytes_done, p.bytes_total)
    time.sleep(1)
transfer.wait()
```

`bytes_total` is None until it is known: an upload knows it once the source is
packed, and a download learns it partway through. The counts include a little
packing overhead. They never go backwards when a lost connection is resumed,
but start over if the sandbox has to begin a download again. A started
transfer runs to the end whether or not anyone waits for it, unless this
process exits first, and a failure nobody waits for is not reported;
`wait(timeout_sec=...)` limits only the wait, while the `timeout_sec` given to
the transfer bounds the transfer.

Relative sandbox paths, here and in `exec`'s `workdir`, start from `/`, and
`~` isn't expanded. Uploads belong to root unless `user` and `group` say
otherwise. Nothing changes at the
destination until the whole transfer has arrived.

### Snapshots

`sandbox.filesystem.snapshot()` snapshots a ready sandbox's filesystem while it
runs, and returns the snapshot's ID at once. New sandboxes start from it as from
any image:

```python
snapshot_id = sandbox.filesystem.snapshot(name="after-setup")

restored = thunder.Sandbox.create(image=thunder.Image.from_snapshot(snapshot_id))
restored.wait_until_ready()
```

A snapshot keeps every file the sandbox changed, the image it runs and its
image command (entrypoint, cmd and workdir), but not memory or processes: a
sandbox started from it boots afresh and runs that command again. Files being
written while it is taken may be caught part-way. The filesystem is captured a
few seconds after `snapshot()` returns, so writes made right after it may or
may not be included; once `Snapshot.wait_until_ready()` returns, later writes
are not. `create` waits for the snapshot to be taken, as for an image build, and
`wait_until_ready` allows the restore extra time on top of its timeout. A
restored sandbox gets at least the snapshotted sandbox's storage.

`thunder.Snapshot` follows one:

```python
snapshot = thunder.Snapshot.from_id(snapshot_id)
snapshot.wait_until_ready()        # raises SnapshotFailedError if it failed
print(snapshot.status, snapshot.storage_gib)
snapshot.delete()

for snapshot in thunder.Snapshot.list():
    print(snapshot.id, snapshot.name, snapshot.status)
```

The API refuses a snapshot or a restore it doesn't support.

## Network

Sandboxes reach the internet freely unless told otherwise:

```python
# No outbound traffic at all.
sandbox = thunder.Sandbox.create(block_network=True)

# Only these destinations. Naming either list restricts both.
sandbox = thunder.Sandbox.create(
    outbound_cidr_allowlist=["10.0.0.0/8"],
    outbound_domain_allowlist=["pypi.org", "*.pythonhosted.org"],
)

# Replace the whole policy of a ready sandbox, and wait until it's enforced.
sandbox.network.update_policy(outbound_domain_allowlist=["github.com"])
sandbox.network.update_policy()      # open again
```

Thunder stores the policy normalized (lowercased, deduplicated and sorted), so
`sandbox.network.policy` can differ from what was passed.

### Connecting to a port

`sandbox.network.connect(port)` opens a TCP connection to a port in the
sandbox through Thunder, without exposing the port:

```python
with sandbox.network.connect(8080) as tunnel:
    tunnel.write(b"GET / HTTP/1.0\r\n\r\n")
    tunnel.write_eof()
    print(tunnel.read())
```

The connection rides out network failures between your machine and the
sandbox for up to about four and a half minutes, delivering every byte once
and in order; after that, reads and writes raise `ConnectionError`.

## Workspaces

Workspaces divide an organization's sandboxes and images. Calls that create,
list or find sandboxes take a workspace by name or `ws-` ID, else
`TNR_WORKSPACE`, else `main`:

```python
for workspace in thunder.Client.default().list_workspaces():
    print(workspace.id, workspace.name, workspace.role)

sandbox = thunder.Sandbox.create(workspace="research")
sandboxes = list(thunder.Sandbox.list(workspace="research"))
```

A sandbox ID needs no workspace. Viewers can read a workspace's sandboxes;
creating, stopping and connecting to them takes the developer role.

## Clients

Every call uses the process's shared client, `Client.default()`, made from the
Thunder CLI's credentials and closed at exit, unless it is given one:

```python
with thunder.Client(thunder.ClientConfig(api_token=token)) as client:
    sandbox = thunder.Sandbox.create(client=client)
```

A client you make is yours to close. Configuration comes from explicit
`ClientConfig` values, then `TNR_API_TOKEN` and `TNR_API_URL`, then the CLI's
state in `~/.thunder` (or `TNR_HOME`).

## Errors

Every error is a `thunder.ThunderError` with the API's `code`, the HTTP
`status`, and the server's `retry_after` hint when it sent one:

| Error | When |
| --- | --- |
| `AuthenticationError` | No or bad credentials, or a role that can't do this |
| `AccountError` | The account's subscription or standing blocks it |
| `InvalidRequestError` | A bad argument, refused before anything is sent where possible |
| `NotFoundError`, `ConflictError` | No such sandbox; a name in use, a sandbox not ready |
| `CapacityError` | No capacity for these resources now (`queue=True` waits instead) |
| `RateLimitError`, `ServiceUnavailableError` | Thunder is busy; the SDK retries briefly where that is safe, then raises |
| `SandboxFailedError`, `SandboxTimeoutError` | A sandbox or process failed, or a wait ran out |
| `ImageBuildError` | The sandbox's image failed to build (a `SandboxFailedError`; see [When an image build fails](#when-an-image-build-fails)) |
| `SnapshotFailedError` | A snapshot failed and can't be used |
| `UnsupportedFeatureError` | Thunder doesn't support what was asked |

## Development

The Python package lives in
[`py/`](https://github.com/Thunder-Compute/thunder-sandbox/tree/main/py) of
the repository: the source in `py/thunder_sandbox` and its tests in
`py/tests`. The gRPC protocol is
[`proto/thunder_sandbox.proto`](https://github.com/Thunder-Compute/thunder-sandbox/blob/main/proto/thunder_sandbox.proto).
From `py/`:

```bash
pip install -e .
python -m unittest discover -s tests -t . -p "*_test.py"
```

Releases are tagged with the language and version, such as `py/v1.0.0`, which
must match `version` in `py/pyproject.toml`; pushing the tag publishes to
PyPI. The repository's `README.md`, `LICENSE` and `NOTICE` are the package's
too: the build copies them into `py/` first, so they are never kept there. To
build locally, copy them the same way: `cp README.md LICENSE NOTICE py/`.

## License

Thunder Sandbox is available under the
[Apache License 2.0](https://github.com/Thunder-Compute/thunder-sandbox/blob/main/LICENSE).
