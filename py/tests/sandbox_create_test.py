"""What Sandbox.create sends, what it reads back, and get_command's config."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import thunder_sandbox as thunder
from thunder_sandbox._common.config import ClientConfig, ThunderPaths
from thunder_sandbox._common.exceptions import (
    ConflictError,
    RateLimitError,
    ServiceUnavailableError,
)
from thunder_sandbox._version import __version__
from thunder_sandbox.channels.spec import IMAGE_COMMAND_ID

SANDBOX = {
    "id": "sbx-1",
    "name": "one",
    "status": "created",
    "spec": {"cpu_count": 4, "memory_gib": 32, "storage_gib": 50},
    "network_policy": {"internet_access": "open"},
    "created_at": "2026-11-28T00:00:00Z",
    "vm": True,
}


class _ApiTest(unittest.IsolatedAsyncioTestCase):
    """A real client whose requests are answered here."""

    def setUp(self) -> None:
        self.home = tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        environment = mock.patch.dict(os.environ, {"TNR_WORKSPACE": ""})
        environment.start()
        self.addCleanup(environment.stop)
        paths = ThunderPaths(Path(self.home.name))
        self.client = thunder.Client(
            ClientConfig(api_url="https://api.invalid", api_token="token", paths=paths),
            source="tests",
        )
        self.requests: list[tuple[str, str, Any]] = []
        self.sandbox: dict[str, Any] = dict(SANDBOX)
        # Answers queued for the start, in order; an exception is raised.
        self.starts: list[object] = []
        # Answers queued for any other request, by (method, path), in order.
        self.answers: dict[tuple[str, str], list[object]] = {}
        patch = mock.patch.object(self.client, "_request", side_effect=self.request)
        patch.start()
        self.addCleanup(patch.stop)
        # No real pauses between retries.
        sleep = mock.patch("thunder_sandbox.sandbox.asyncio.sleep", new=mock.AsyncMock())
        sleep.start()
        self.addCleanup(sleep.stop)

    async def request(self, method: str, path: str, body: object = None, **_: object) -> Any:
        self.requests.append((method, path, body))
        queued = self.answers.get((method, path))
        if queued:
            answer = queued.pop(0)
            if isinstance(answer, BaseException):
                raise answer
            return answer
        if path == "/sandboxes/start":
            answer = self.starts.pop(0) if self.starts else {"id": "sbx-1"}
            if isinstance(answer, BaseException):
                raise answer
            return answer
        if method == "GET" and path == "/sandboxes/sbx-1":
            return self.sandbox
        if path == "/sandboxes/sbx-1/stop":
            return {}
        raise AssertionError(f"unexpected request {method} {path}")

    def start_body(self) -> dict[str, Any]:
        bodies = [body for _, path, body in self.requests if path == "/sandboxes/start"]
        return bodies[-1]


class CreateTest(_ApiTest):
    async def test_a_plain_create_sends_the_sdk_version_and_no_overrides(self) -> None:
        sandbox = await thunder.Sandbox.create_async(client=self.client)
        body = self.start_body()
        self.assertEqual(body["sdkVersion"], __version__)
        self.assertEqual(body["source"], "tests")
        self.assertEqual(body["restart"], "no")
        for absent in ("entrypoint", "cmd", "workdir", "image_id", "vm", "timing_sensitive", "region", "cohort"):
            self.assertNotIn(absent, body)
        self.assertEqual(body["spec"], {"cpu_count": 4, "memory_gib": 32, "storage_gib": 50})
        self.assertEqual(body["lifetime"], {"enforce_ttl": True, "max_ttl_seconds": 300})
        self.assertEqual(body["network_policy"]["internet_access"], "open")
        self.assertEqual(sandbox.id, "sbx-1")
        self.assertIsNone(sandbox.region)
        self.assertIsNone(sandbox.cohort)
        # Its first call is sent while it starts.
        self.assertTrue(sandbox._created_here)

    async def test_the_sandbox_in_the_starts_answer_is_not_read_back(self) -> None:
        self.starts = [{"id": "sbx-1", "sandbox": dict(self.sandbox, name="from-start")}]
        sandbox = await thunder.Sandbox.create_async(client=self.client)
        self.assertEqual(sandbox.name, "from-start")
        self.assertEqual(sandbox.info.resources.cpu, 4)
        self.assertNotIn(("GET", "/sandboxes/sbx-1"), [r[:2] for r in self.requests])

    async def test_a_start_answer_without_a_readable_sandbox_is_read_back(self) -> None:
        # An older API answers without it; another sandbox's, or one this
        # SDK can't read, is read back too.
        for described in (None, dict(SANDBOX, id="sbx-2"), dict(SANDBOX, spec={"cpu_count": "four"})):
            with self.subTest(described=described):
                self.requests.clear()
                self.starts = [{"id": "sbx-1", **({"sandbox": described} if described else {})}]
                sandbox = await thunder.Sandbox.create_async(client=self.client)
                self.assertEqual(sandbox.name, "one")
                self.assertIn(("GET", "/sandboxes/sbx-1"), [r[:2] for r in self.requests])

    async def test_a_cohort_is_sent_without_timing_sensitive_and_reads_back_its_hardware_group(self) -> None:
        self.starts = [{"id": "sbx-1", "build": {"image_id": "img-1", "state": "BUILDING"}}]
        self.sandbox.update(cohort="eval-42", hardware_group="g-1")
        sandbox = await thunder.Sandbox.create_async(
            image=thunder.Image.from_registry("python:3.12"), client=self.client, cohort="eval-42"
        )
        body = self.start_body()
        self.assertEqual(body["cohort"], "eval-42")
        self.assertNotIn("timing_sensitive", body)
        self.assertEqual(sandbox.cohort, "eval-42")
        self.assertEqual(sandbox.hardware_group, "g-1")

    async def test_a_cohort_an_api_without_cohorts_ignores_still_starts(self) -> None:
        # An API from before cohorts places the sandbox anywhere and says so
        # by reporting no cohort or hardware group.
        self.starts = [{"id": "sbx-1", "build": {"image_id": "img-1", "state": "BUILDING"}}]
        sandbox = await thunder.Sandbox.create_async(
            image=thunder.Image.from_registry("python:3.12"), client=self.client, cohort="eval-42"
        )
        self.assertIsNone(sandbox.hardware_group)
        self.assertNotIn(("POST", "/sandboxes/sbx-1/stop"), [r[:2] for r in self.requests])

    async def test_region_is_sent_as_given_and_read_back(self) -> None:
        self.sandbox["region"] = ["na"]
        for region in ("na", "eu", " NA-East ", "uk", "me"):
            sandbox = await thunder.Sandbox.create_async(client=self.client, region=region)
            # Sent as given: the API normalizes and refuses unknown regions.
            self.assertEqual(self.start_body()["region"], region)
        self.assertEqual(sandbox.region, ("na",))
        self.assertEqual(sandbox.info.region, ("na",))

    async def test_a_list_of_regions_is_sent_and_read_back(self) -> None:
        self.sandbox["region"] = ["eu", "na"]
        for region in (["na", "eu"], ("na", "eu")):
            sandbox = await thunder.Sandbox.create_async(client=self.client, region=region)
            self.assertEqual(self.start_body()["region"], ["na", "eu"])
        self.assertEqual(sandbox.region, ("eu", "na"))

    async def test_a_single_region_from_an_older_api_is_read_back(self) -> None:
        self.sandbox["region"] = "na"
        sandbox = await thunder.Sandbox.create_async(client=self.client, region="na")
        self.assertEqual(sandbox.region, ("na",))

    async def test_overrides_are_sent_as_given(self) -> None:
        await thunder.Sandbox.create_async(
            entrypoint=[], cmd=["python", "serve.py"], workdir="/app",
            restart=thunder.RestartPolicy.TO_EXIT, client=self.client,
        )
        body = self.start_body()
        self.assertEqual(body["entrypoint"], [])
        self.assertEqual(body["cmd"], ["python", "serve.py"])
        self.assertEqual(body["workdir"], "/app")
        self.assertEqual(body["restart"], "to_exit")

    async def test_the_image_is_sent_by_its_source_for_thunder_to_build(self) -> None:
        self.starts = [{"id": "sbx-1", "build": {"image_id": "img-1", "state": "BUILDING"}}]
        self.sandbox["status"] = "building"
        sandbox = await thunder.Sandbox.create_async(
            image=thunder.Image.from_registry("python:3.12"),
            timing_sensitive=True,
            client=self.client,
        )
        body = self.start_body()
        self.assertEqual(body["build"], {"registry": {"reference": "python:3.12"}})
        self.assertNotIn("image_id", body)
        self.assertIs(body["timing_sensitive"], True)
        self.assertEqual(sandbox.status, thunder.SandboxStatus.BUILDING)
        self.assertTrue(sandbox.status.live)
        # Nothing is built before the start.
        self.assertEqual([path for _, path, _ in self.requests][0], "/sandboxes/start")

    async def test_a_dockerfile_context_is_uploaded_when_the_start_asks(self) -> None:
        upload = {
            "url": "https://storage.example/ctx", "method": "PUT", "headers": {},
            "expires_at": "2099-01-01T00:00:00Z",
        }
        self.starts = [{"id": "sbx-1", "build": {"image_id": "img-1", "state": "BUILDING", "upload": upload}}]
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(
            self.client, "_upload_build_context", new=mock.AsyncMock()
        ) as send:
            (Path(directory) / "Dockerfile").write_text("FROM scratch\n")
            await thunder.Sandbox.create_async(
                image=thunder.Image.from_dockerfile(directory), client=self.client
            )
        dockerfile = self.start_body()["build"]["dockerfile"]
        assert send.await_args is not None
        context, sent = send.await_args.args
        self.assertEqual(sent, upload)
        self.assertEqual(context.archive_bytes, dockerfile["archive_bytes"])
        # The archive is the SDK's own temporary file, removed after the start.
        self.assertFalse(context.archive_path.exists())

    async def test_an_api_without_builds_is_refused_and_its_sandbox_stopped(self) -> None:
        # An API from before builds ignores the field and starts the sandbox
        # without the image.
        self.starts = [{"id": "sbx-1"}]
        with self.assertRaisesRegex(thunder.SandboxFailedError, "cannot start a sandbox from an image"):
            await thunder.Sandbox.create_async(
                image=thunder.Image.from_registry("python:3.12"), client=self.client
            )
        self.assertIn(("POST", "/sandboxes/sbx-1/stop", None), self.requests)

    async def test_a_start_is_retried_while_its_image_is_prepared(self) -> None:
        self.starts = [
            ServiceUnavailableError("preparing", code="sandbox_image_preparing", status=503),
            ServiceUnavailableError("default", code="sandbox_default_vm_image_preparing", status=503),
            {"id": "sbx-1"},
        ]
        sandbox = await thunder.Sandbox.create_async(client=self.client)
        self.assertEqual(sandbox.id, "sbx-1")
        starts = [path for _, path, _ in self.requests if path == "/sandboxes/start"]
        self.assertEqual(len(starts), 3)

    async def test_other_unavailable_starts_are_not_retried(self) -> None:
        self.starts = [ServiceUnavailableError("down", code="sandbox_scheduler_unavailable", status=503)]
        with self.assertRaises(ServiceUnavailableError):
            await thunder.Sandbox.create_async(client=self.client)
        starts = [path for _, path, _ in self.requests if path == "/sandboxes/start"]
        self.assertEqual(len(starts), 1)

    async def test_a_sandbox_started_elsewhere_is_stopped(self) -> None:
        self.sandbox["workspace_id"] = "main"
        with mock.patch.object(
            self.client, "_resolve_workspace", new=mock.AsyncMock(return_value="ws-a")
        ), self.assertRaises(thunder.SandboxFailedError):
            await thunder.Sandbox.create_async(workspace="team", client=self.client)
        self.assertIn(("POST", "/sandboxes/sbx-1/stop", None), self.requests)

    async def test_what_the_api_accepts_is_not_refused(self) -> None:
        await thunder.Sandbox.create_async(
            client=self.client,
            name="my sandbox_1.0",
            timeout_sec=2**32 - 1,
            gpu_type=thunder.GPUType.H100,
            gpu_count=8,
            outbound_cidr_allowlist=[" 10.1.2.3/8 ", "0.0.0.0/0"],
            outbound_domain_allowlist=["Example.COM.", "*.x.io", "*", "-odd_label.io"],
        )
        body = self.start_body()
        # Sent as given: the API normalizes.
        self.assertEqual(body["network_policy"]["cidr_allowlist"][0], " 10.1.2.3/8 ")
        self.assertEqual(body["lifetime"]["max_ttl_seconds"], 2**32 - 1)

    async def test_every_gpu_type_is_sent_by_name(self) -> None:
        for gpu_type in ("A6000", "L40", "A100", "A100XL", "H100"):
            await thunder.Sandbox.create_async(
                client=self.client, gpu_type=thunder.GPUType(gpu_type), gpu_count=1
            )
            self.assertEqual(self.start_body()["spec"]["gpu_type"], gpu_type)
        self.assertIs(thunder.GPUType("l40"), thunder.GPUType.L40)

    async def test_starts_refused_before_anything_was_recorded_are_retried(self) -> None:
        self.starts = [
            ServiceUnavailableError("busy", code="sandbox_create_contended", status=503),
            ServiceUnavailableError("quota", code="quota_unavailable", status=503),
            {"id": "sbx-1"},
        ]
        sandbox = await thunder.Sandbox.create_async(client=self.client)
        self.assertEqual(sandbox.id, "sbx-1")
        starts = [path for _, path, _ in self.requests if path == "/sandboxes/start"]
        self.assertEqual(len(starts), 3)

    async def test_refused_starts_give_up_after_a_minute(self) -> None:
        self.starts = [
            ServiceUnavailableError("busy", code="sandbox_create_contended", status=503)
        ] * 3
        # A window already over by the second refusal.
        with mock.patch("thunder_sandbox.sandbox.START_REFUSED_RETRY_SECONDS", 0.0), \
                self.assertRaises(ServiceUnavailableError):
            await thunder.Sandbox.create_async(client=self.client)
        starts = [path for _, path, _ in self.requests if path == "/sandboxes/start"]
        self.assertEqual(len(starts), 2)

    async def test_a_starting_sandbox_is_stopped_once_it_has_started(self) -> None:
        # The API refuses to stop a sandbox still starting.
        self.sandbox["workspace_id"] = "main"
        stop = ("POST", "/sandboxes/sbx-1/stop")
        self.answers[stop] = [
            ConflictError("Sandbox is not ready", code="sandbox_not_ready", status=409), {},
        ]
        starting = dict(self.sandbox)
        self.answers[("GET", "/sandboxes/sbx-1")] = [starting, starting, dict(self.sandbox, status="ready")]
        with mock.patch.object(
            self.client, "_resolve_workspace", new=mock.AsyncMock(return_value="ws-a")
        ), self.assertRaises(thunder.SandboxFailedError):
            await thunder.Sandbox.create_async(workspace="team", client=self.client)
        stops = [r for r in self.requests if (r[0], r[1]) == stop]
        self.assertEqual(len(stops), 2)

    async def test_bad_options_are_refused_before_any_request(self) -> None:
        bad: list[dict[str, Any]] = [
            {"workdir": "app"},
            {"entrypoint": "python"},
            {"cmd": ["ok", 1]},
            {"restart": "sometimes"},
            {"timing_sensitive": True},
            {"gpu_type": thunder.GPUType.H100},
            {"gpu_count": 1},
            {"env": {"A": None}},
            {"block_network": True, "outbound_cidr_allowlist": ["10.0.0.0/8"]},
            # The API enforces no lifetime at all for 0, and keeps 32 bits.
            {"timeout_sec": 0},
            {"timeout_sec": 2**32},
            {"gpu_type": thunder.GPUType.H100, "gpu_count": 3},
            {"gpu_type": thunder.GPUType.UNKNOWN, "gpu_count": 1},
            {"name": " padded"},
            {"name": "a/b"},
            {"name": ".."},
            {"name": "__x__"},
            {"name": "__"},
            {"name": "tab\there"},
            {"outbound_cidr_allowlist": ["10.0.0.1"]},
            {"outbound_cidr_allowlist": ["10.0.0.0/255.0.0.0"]},
            {"outbound_cidr_allowlist": ["10.0.0.0/08"]},
            {"outbound_cidr_allowlist": ["fe80::1%eth0/64"]},
            {"outbound_cidr_allowlist": ["2001:db8::/32"]},
            {"outbound_cidr_allowlist": ["::ffff:10.0.0.0/104"]},
            {"outbound_cidr_allowlist": ["10.0.0.0/33"]},
            {"outbound_domain_allowlist": ["a..b"]},
            {"region": []},
            {"region": ["na", 1]},
            {"region": b"na"},
            {"cohort": ""},
            {"cohort": "-eval"},
            {"cohort": "eval run"},
            {"cohort": "a" * 64},
            {"cohort": 42},
            {"outbound_domain_allowlist": ["*.*.x.io"]},
            {"outbound_domain_allowlist": ["x*.io"]},
            {"outbound_domain_allowlist": ["a" * 64 + ".io"]},
        ]
        for options in bad:
            with self.subTest(options=options), self.assertRaises(thunder.InvalidRequestError):
                await thunder.Sandbox.create_async(client=self.client, **options)
        self.assertEqual(self.requests, [])


class InfoTest(_ApiTest):
    async def test_the_command_is_read_back(self) -> None:
        self.sandbox.update(
            entrypoint=["python"], cmd=["serve.py"], workdir="/app",
            restart="always", gatewayEnabled=True,
        )
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        info = sandbox.info
        self.assertEqual(info.entrypoint, ("python",))
        self.assertEqual(info.cmd, ("serve.py",))
        self.assertEqual(info.workdir, "/app")
        self.assertIs(info.restart, thunder.RestartPolicy.ALWAYS)
        self.assertTrue(info._gateway_enabled)

    async def test_no_recorded_command_reads_as_none(self) -> None:
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.assertIsNone(sandbox.info.restart)
        self.assertIsNone(await sandbox.get_command_async())

    async def test_an_unknown_restart_policy_reads_as_no_command(self) -> None:
        self.sandbox.update(cmd=["serve"], restart="someday")
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.assertIsNone(sandbox.info.restart)

    async def test_an_empty_command_has_nothing_to_attach(self) -> None:
        self.sandbox.update(workdir="/", restart="no")
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.assertIsNone(await sandbox.get_command_async())

    async def test_get_command_carries_the_config(self) -> None:
        self.sandbox.update(entrypoint=["python"], cmd=["serve.py"], workdir="/app", restart="to_exit")
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        channel = mock.Mock()
        channel.attach = mock.AsyncMock(return_value=mock.Mock(exec_id=IMAGE_COMMAND_ID))
        with mock.patch.object(sandbox, "_get_channel", new=mock.AsyncMock(return_value=channel)):
            command = await sandbox.get_command_async()
        assert command is not None
        channel.attach.assert_awaited_once_with(IMAGE_COMMAND_ID)
        self.assertEqual(command.entrypoint, ("python",))
        self.assertEqual(command.cmd, ("serve.py",))
        self.assertEqual(command.workdir, "/app")
        self.assertIs(command.restart, thunder.RestartPolicy.TO_EXIT)

    async def test_refresh_reads_the_sandbox_again(self) -> None:
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.sandbox["status"] = "ready"
        await sandbox.refresh_async()
        self.assertIs(sandbox.status, thunder.SandboxStatus.READY)


class WaitUntilReadyTest(_ApiTest):
    async def test_a_rate_limited_wait_falls_back_to_plain_reads(self) -> None:
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.client._wait_endpoint_available = True
        self.answers[("GET", "/sandboxes/sbx-1/wait")] = [
            RateLimitError("slow down", status=429, retry_after=2.0),
        ]
        self.answers[("GET", "/sandboxes/sbx-1")] = [
            dict(self.sandbox), dict(self.sandbox, status="ready"),
        ]
        await sandbox.wait_until_ready_async(timeout_sec=60)
        self.assertIs(sandbox.status, thunder.SandboxStatus.READY)
        waits = [r for r in self.requests if r[1] == "/sandboxes/sbx-1/wait"]
        self.assertEqual(len(waits), 1)


    async def test_a_build_is_waited_out_before_booting(self) -> None:
        self.sandbox["status"] = "building"
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.answers[("GET", "/sandboxes/sbx-1")] = [dict(self.sandbox), dict(self.sandbox)]
        # Read after the two building answers above.
        self.sandbox.update(status="ready", entrypoint=["python"], cmd=["serve.py"], restart="no")
        self.client._wait_endpoint_available = False
        await sandbox.wait_until_ready_async(timeout_sec=60)
        self.assertIs(sandbox.status, thunder.SandboxStatus.READY)
        # The command is worked out once the image is built.
        self.assertEqual(sandbox.info.cmd, ("serve.py",))

    async def test_a_failed_build_says_why(self) -> None:
        self.sandbox["status"] = "building"
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.sandbox.update(
            status="failed", failure_code="sandbox_image_build_failed",
            failure="Sandbox image build failed (BUILD_FAILED): docker build failed",
        )
        self.client._wait_endpoint_available = False
        with self.assertRaisesRegex(thunder.SandboxFailedError, "docker build failed") as caught:
            await sandbox.wait_until_ready_async(timeout_sec=60)
        self.assertEqual(caught.exception.code, "sandbox_image_build_failed")
        # An API without build_failure: a plain failure, not an ImageBuildError.
        self.assertNotIsInstance(caught.exception, thunder.ImageBuildError)

    async def test_a_failed_build_step_raises_image_build_error(self) -> None:
        self.sandbox["status"] = "building"
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.sandbox.update(
            status="failed", failure_code="sandbox_image_build_failed",
            failure="Image build failed at [2/3] RUN pip install nope (exit code 1)",
            build_failure={
                "image_id": "img-1", "cause": "user", "code": "BUILD_FAILED",
                "step": "[2/3] RUN pip install nope", "exit_code": 1,
                "log": "Collecting nope\nERROR: No matching distribution found for nope\n",
            },
        )
        self.client._wait_endpoint_available = False
        with self.assertRaises(thunder.ImageBuildError) as caught:
            await sandbox.wait_until_ready_async(timeout_sec=60)
        error = caught.exception
        self.assertIsInstance(error, thunder.SandboxFailedError)
        self.assertEqual(error.code, "sandbox_image_build_failed")
        self.assertTrue(error.user_error)
        self.assertEqual((error.step, error.exit_code), ("[2/3] RUN pip install nope", 1))
        self.assertIn("No matching distribution found for nope", error.log)
        self.assertEqual(sandbox.build_failure, error.build_failure)
        # The message alone says what failed, shows the step's output and
        # what to do.
        message = str(error)
        self.assertIn("RUN pip install nope (exit code 1)", message)
        self.assertIn("  ERROR: No matching distribution found for nope", message)
        self.assertIn("Fix the Dockerfile or image", message)

    async def test_a_platform_build_failure_says_to_retry(self) -> None:
        self.sandbox.update(
            status="failed", failure_code="sandbox_image_build_failed",
            failure="Thunder could not build this image (INTERNAL_ERROR)",
            build_failure={"image_id": "img-1", "cause": "platform", "code": "INTERNAL_ERROR", "log": "secret internals"},
        )
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.client._wait_endpoint_available = False
        with self.assertRaises(thunder.ImageBuildError) as caught:
            await sandbox.wait_until_ready_async(timeout_sec=60)
        self.assertFalse(caught.exception.user_error)
        self.assertTrue(caught.exception.platform_error)
        message = str(caught.exception)
        self.assertIn("INTERNAL_ERROR", message)
        self.assertIn("create the sandbox again", message)
        self.assertNotIn("build log", message)


class NetworkPolicyTest(_ApiTest):
    async def test_a_generation_that_cannot_advance_is_raised_at_once(self) -> None:
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        patch = ("PATCH", "/sandboxes/sbx-1/network-policy")
        self.answers[patch] = [
            ConflictError("cannot advance", code="sandbox_update_conflict", status=409),
        ]
        with self.assertRaises(ConflictError):
            await sandbox.network.update_policy_async(block_network=True)
        self.assertEqual(len([r for r in self.requests if (r[0], r[1]) == patch]), 1)

    async def test_bad_entries_are_refused_before_any_request(self) -> None:
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        self.requests.clear()
        for options in ({"outbound_cidr_allowlist": ["nope"]}, {"outbound_domain_allowlist": ["a..b"]}):
            with self.subTest(options=options), self.assertRaises(thunder.InvalidRequestError):
                await sandbox.network.update_policy_async(**options)
        self.assertEqual(self.requests, [])


if __name__ == "__main__":
    unittest.main()


class PricingTest(_ApiTest):
    """Rates from /pricing, and the multipliers get_price_per_second applies."""

    RATES = {
        "sandbox_vcpu": 0.05,
        "sandbox_memory_gb": 0.01,
        "sandbox_storage_gb": 0.001,
        "sandbox_a6000": 1.0,
        "sandbox_timing_sensitive_multiplier": 1.5,
        "sandbox_8x_gpu_multiplier": 1.5,
        "sandbox_broad_region_multiplier": 1.15,
        "sandbox_narrow_region_multiplier": 1.75,
    }
    # 4 vCPUs, 32 GiB of memory and 50 GiB of storage, per hour.
    BASE = 4 * 0.05 + 32 * 0.01 + 50 * 0.001

    async def price(self, rates: dict[str, Any] | None = None, **fields: Any) -> float:
        self.sandbox = {**SANDBOX, **fields}
        self.answers[("GET", "/pricing")] = [{"pricing": dict(rates or self.RATES)}]
        self.answers[("GET", "/sandbox-regions")] = [{"broadRegions": ["eu", "na"]}]
        sandbox = await thunder.Sandbox.from_id_async("sbx-1", client=self.client)
        return await sandbox.get_price_per_second_async() * 3600

    async def test_the_multipliers_are_read(self) -> None:
        self.answers[("GET", "/pricing")] = [{"pricing": dict(self.RATES)}]
        pricing = await self.client.get_pricing_async()
        self.assertEqual(pricing.timing_sensitive_multiplier, 1.5)
        self.assertEqual(pricing.eight_gpu_multiplier, 1.5)
        self.assertEqual(pricing.broad_region_multiplier, 1.15)
        self.assertEqual(pricing.narrow_region_multiplier, 1.75)

    async def test_regions_are_read(self) -> None:
        self.answers[("GET", "/sandbox-regions")] = [{
            "regions": [{"broadRegion": "na", "country": "us"}],
            "broadRegions": ["eu", "na"], "narrowAreaRegions": [], "narrowCountryRegions": ["uk"],
        }]
        regions = await self.client.get_regions_async()
        self.assertEqual(regions, thunder.Regions(broad=("eu", "na"), narrow_area=(), narrow_country=("uk",)))

    async def test_an_unpublished_multiplier_is_one(self) -> None:
        rates = {key: value for key, value in self.RATES.items() if "multiplier" not in key}
        self.answers[("GET", "/pricing")] = [{"pricing": rates}]
        pricing = await self.client.get_pricing_async()
        self.assertEqual(
            (
                pricing.timing_sensitive_multiplier,
                pricing.eight_gpu_multiplier,
                pricing.broad_region_multiplier,
                pricing.narrow_region_multiplier,
            ),
            (1.0, 1.0, 1.0, 1.0),
        )
        self.assertAlmostEqual(
            await self.price(rates, timing_sensitive=True, region=["jp"]), self.BASE
        )

    async def test_an_invalid_multiplier_is_refused(self) -> None:
        for value in (-1, "1.5", True, None):
            with self.subTest(value=value):
                rates = {**self.RATES, "sandbox_broad_region_multiplier": value}
                self.answers[("GET", "/pricing")] = [{"pricing": rates}]
                with self.assertRaises(thunder.ThunderError):
                    await self.client.get_pricing_async()

    async def test_no_region_and_not_timing_sensitive_has_no_multiplier(self) -> None:
        self.assertAlmostEqual(await self.price(), self.BASE)

    async def test_timing_sensitive_is_multiplied(self) -> None:
        self.assertAlmostEqual(await self.price(timing_sensitive=True), self.BASE * 1.5)

    async def test_region_multipliers(self) -> None:
        cases = [
            (["na"], 1.15),
            (["eu"], 1.15),
            ("na", 1.15),
            # One broad region is enough.
            (["uk", "na"], 1.15),
            (["eu", "uk"], 1.15),
            (["na-east"], 1.75),
            (["us", "ca", "uk"], 1.75),
            (["me"], 1.75),
        ]
        for region, multiplier in cases:
            with self.subTest(region=region):
                self.assertAlmostEqual(await self.price(region=region), self.BASE * multiplier)

    async def test_the_multipliers_combine_and_cover_gpus(self) -> None:
        spec = {"cpu_count": 4, "memory_gib": 32, "storage_gib": 50,
                "gpu_type": "A6000", "gpu_count": 2}
        price = await self.price(spec=spec, timing_sensitive=True, region=["na-west"])
        self.assertAlmostEqual(price, (self.BASE + 2 * 1.0) * 1.5 * 1.75)

    async def test_eight_gpus_are_multiplied(self) -> None:
        spec = {"cpu_count": 4, "memory_gib": 32, "storage_gib": 50,
                "gpu_type": "A6000", "gpu_count": 8}
        self.assertAlmostEqual(await self.price(spec=spec), (self.BASE + 8 * 1.0) * 1.5)
        price = await self.price(spec=spec, timing_sensitive=True)
        self.assertAlmostEqual(price, (self.BASE + 8 * 1.0) * 1.5 * 1.5)
