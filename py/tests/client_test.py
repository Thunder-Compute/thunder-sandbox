"""The client's requests: retries of what Thunder turns away for now, the
errors it raises, and waiting for an image."""

from __future__ import annotations

import asyncio
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import asyncssh

from thunder_sandbox import client as client_module
from thunder_sandbox._common.config import ClientConfig, ThunderPaths
from thunder_sandbox._common.exceptions import (
    AccountError,
    AuthenticationError,
    ConnectionError,
    RateLimitError,
    ServiceUnavailableError,
    ThunderError,
)
from thunder_sandbox.client import Client, _api_error, _idempotent


def busy(status: int = 503, retry_after: float | None = None) -> ThunderError:
    headers = {} if retry_after is None else {"Retry-After": str(retry_after)}
    return _api_error(status, None, "busy", headers)


class ClientTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        config = ClientConfig(api_url="https://api.invalid", api_token="token", paths=ThunderPaths(root))
        self.client = Client(config)
        self.sleep = mock.AsyncMock()
        patcher = mock.patch.object(client_module.asyncio, "sleep", self.sleep)
        patcher.start()
        self.addCleanup(patcher.stop)

    def answers(self, *answers: object) -> mock.AsyncMock:
        """``_send`` answers these in turn: an exception is raised, bytes
        returned."""
        send = mock.AsyncMock(side_effect=list(answers))
        self.client._send = send  # type: ignore[method-assign]
        return send

    def slept(self) -> list[float]:
        return [call.args[0] for call in self.sleep.await_args_list]


class ErrorTest(unittest.TestCase):
    def test_account_problems_are_account_errors(self) -> None:
        for status, code in ((402, "sandbox_subscription_inactive"), (402, "subscription_past_due"),
                             (402, None), (403, "account_suspended")):
            with self.subTest(status=status, code=code):
                self.assertIsInstance(_api_error(status, code, "m", {}), AccountError)

    def test_a_forbidden_role_is_still_an_authentication_error(self) -> None:
        error = _api_error(403, "forbidden", "Permission denied", {})
        self.assertIsInstance(error, AuthenticationError)
        self.assertNotIsInstance(error, AccountError)


class BusyRetryTest(ClientTestCase):
    async def test_a_rate_limited_request_is_sent_again_whatever_its_method(self) -> None:
        # Refused before it was acted on: even a start is safe to send again.
        send = self.answers(busy(429, retry_after=3), busy(429), b'{"id": "s"}')
        self.assertEqual(await self.client._request("POST", "/sandboxes/start", {}), {"id": "s"})
        self.assertEqual(send.await_count, 3)
        self.assertEqual(self.slept(), [3.0, 2.0])

    async def test_an_unavailable_idempotent_request_is_sent_again(self) -> None:
        for status in (502, 503, 504):
            with self.subTest(status=status):
                self.answers(busy(status), b"{}")
                self.assertEqual(await self.client._request("GET", "/sandboxes/s"), {})
        self.answers(busy(503), b"{}")
        await self.client._request("POST", "/sandboxes/ssh-certificate", {})

    async def test_an_unavailable_start_is_left_to_its_caller(self) -> None:
        # A 502 or 504 may come after the API acted on it.
        send = self.answers(busy(504))
        with self.assertRaises(ServiceUnavailableError):
            await self.client._request("POST", "/sandboxes/start", {})
        self.assertEqual(send.await_count, 1)

    async def test_three_retries_then_the_error(self) -> None:
        send = self.answers(*[busy(429)] * 4)
        with self.assertRaises(RateLimitError):
            await self.client._request("GET", "/sandboxes")
        self.assertEqual(send.await_count, 4)
        self.assertEqual(self.slept(), [1.0, 2.0, 4.0])

    async def test_a_long_retry_after_is_left_to_the_caller(self) -> None:
        send = self.answers(busy(429, retry_after=60))
        with self.assertRaises(RateLimitError) as caught:
            await self.client._request("GET", "/sandboxes")
        self.assertEqual((send.await_count, caught.exception.retry_after), (1, 60.0))
        self.sleep.assert_not_awaited()

    async def test_a_retry_past_the_timeout_is_not_waited_for(self) -> None:
        self.answers(busy(503, retry_after=5))
        with self.assertRaises(ServiceUnavailableError):
            await self.client._request("GET", "/sandboxes", timeout=2)
        self.sleep.assert_not_awaited()


def image(state: str, **fields: Any) -> dict[str, Any]:
    return {"id": "img", "state": state, **fields}


READY = image("READY", managed_reference="r", managed_digest="sha256:d", mode="vm")


class WaitForImageTest(ClientTestCase):
    async def wait(self, *answers: object, deadline: float | None = None) -> Any:
        self.client._request = mock.AsyncMock(side_effect=list(answers))  # type: ignore[method-assign]
        return await self.client._wait_for_image(image("BUILDING"), deadline=deadline, workspace_id="main")

    async def test_a_poll_sends_the_sdk_version(self) -> None:
        # So the image reads READY only once its configuration is recorded.
        await self.wait(READY)
        query = self.client._request.await_args.kwargs["query"]  # type: ignore[attr-defined]
        self.assertEqual(query.get("sdkVersion"), client_module.__version__)

    async def test_polls_slow_down_to_five_seconds(self) -> None:
        await self.wait(*[image("BUILDING")] * 5, READY)
        self.assertEqual(self.slept(), [1.0, 2.0, 4.0, 5.0, 5.0, 5.0])

    async def test_a_rate_limited_poll_asks_again_later(self) -> None:
        # Every create waiting on an image polls against one limit.
        resolved = await self.wait(
            RateLimitError("slow down", status=429, retry_after=7.0),
            ConnectionError("reset"),
            READY,
        )
        self.assertEqual(resolved.managed_digest, "sha256:d")
        self.assertEqual(self.slept(), [1.0, 7.0, 4.0])

    async def test_polls_that_keep_failing_give_up(self) -> None:
        clock = iter(range(0, 1000, 30))
        with mock.patch.object(client_module.time, "monotonic", side_effect=lambda: float(next(clock))):
            with self.assertRaises(RateLimitError):
                await self.wait(*[RateLimitError("slow down", status=429)] * 10)


class UploadTest(ClientTestCase):
    async def test_a_stalled_connection_is_retried_not_taken_for_the_window(self) -> None:
        # asyncssh's connect_timeout raises TimeoutError, asyncio's own from 3.11.
        attempts = [asyncio.TimeoutError(), None]

        async def connect(*args: Any, **kwargs: Any) -> None:
            failure = attempts.pop(0)
            if failure is not None:
                raise failure

        upload = {
            "host": "builder.invalid", "port": 22, "username": "image-upload",
            "path": "/build-context.tar", "host_public_key": HOST_KEY,
            "expires_at": "2999-01-01T00:00:00.123456789Z",
        }
        with mock.patch.object(Client, "_sftp_image_context", side_effect=connect) as sftp:
            await self.client._upload_image_context(
                mock.Mock(), upload, private_key=mock.Mock(), deadline=None
            )
        self.assertEqual(sftp.await_count, 2)

    async def test_the_connection_has_a_connect_timeout_and_keepalive(self) -> None:
        connection = mock.Mock(wait_closed=mock.AsyncMock())
        connection.start_sftp_client.side_effect = RuntimeError("stop here")
        with mock.patch.object(client_module.asyncssh, "connect", mock.AsyncMock(return_value=connection)) as connect, \
                self.assertRaises(RuntimeError):
            await self.client._sftp_image_context(
                mock.Mock(), host="h", port=22, username="image-upload", path="/p",
                private_key=mock.Mock(), host_key=mock.Mock(),
            )
        options = connect.await_args.kwargs
        self.assertEqual(options["connect_timeout"], client_module.UPLOAD_CONNECT_TIMEOUT_SECONDS)
        self.assertEqual(options["keepalive_interval"], client_module.UPLOAD_KEEPALIVE_INTERVAL_SECONDS)


HOST_KEY = asyncssh.generate_private_key("ssh-ed25519").export_public_key().decode().strip()


if __name__ == "__main__":
    unittest.main()


class IdempotentTest(unittest.TestCase):
    def test_minting_credentials_can_be_sent_again(self) -> None:
        for path in ("/sandboxes/ssh-certificate", "/sandbox-gateway/token"):
            with self.subTest(path=path):
                self.assertTrue(_idempotent("POST", path))
        self.assertFalse(_idempotent("POST", "/sandboxes"))
