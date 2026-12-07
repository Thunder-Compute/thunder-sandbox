"""The client's requests: retries of what Thunder turns away for now, the
errors it raises."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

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


READY = image("READY")


class ResolveSnapshotTest(ClientTestCase):
    async def wait(self, *answers: object) -> Any:
        self.client._request = mock.AsyncMock(side_effect=[image("BUILDING"), *answers])  # type: ignore[method-assign]
        return await self.client._resolve_snapshot("img", "main")

    async def test_a_poll_sends_the_sdk_version(self) -> None:
        # So the snapshot reads READY only once its configuration is recorded.
        await self.wait(READY)
        query = self.client._request.await_args.kwargs["query"]  # type: ignore[attr-defined]
        self.assertEqual(query.get("sdkVersion"), client_module.__version__)

    async def test_polls_slow_down_to_five_seconds(self) -> None:
        await self.wait(*[image("BUILDING")] * 5, READY)
        self.assertEqual(self.slept(), [1.0, 2.0, 4.0, 5.0, 5.0, 5.0])

    async def test_a_rate_limited_poll_asks_again_later(self) -> None:
        # Every create waiting on a snapshot polls against one limit.
        image_id = await self.wait(
            RateLimitError("slow down", status=429, retry_after=7.0),
            ConnectionError("reset"),
            READY,
        )
        self.assertEqual(image_id, "img")
        self.assertEqual(self.slept(), [1.0, 7.0, 4.0])

    async def test_polls_that_keep_failing_give_up(self) -> None:
        clock = iter(range(0, 1000, 30))
        with mock.patch.object(client_module.time, "monotonic", side_effect=lambda: float(next(clock))):
            with self.assertRaises(RateLimitError):
                await self.wait(*[RateLimitError("slow down", status=429)] * 10)



if __name__ == "__main__":
    unittest.main()


class IdempotentTest(unittest.TestCase):
    def test_minting_credentials_can_be_sent_again(self) -> None:
        for path in ("/sandboxes/ssh-certificate", "/sandbox-gateway/token"):
            with self.subTest(path=path):
                self.assertTrue(_idempotent("POST", path))
        self.assertFalse(_idempotent("POST", "/sandboxes"))
