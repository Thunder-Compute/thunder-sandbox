"""What the SDK sends to read and delete a sandbox snapshot."""

from __future__ import annotations

import os
import unittest
from typing import Any
from unittest import mock

from thunder_sandbox.snapshot import Snapshot


class SnapshotRequestTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        environment = mock.patch.dict(os.environ, {"TNR_WORKSPACE": ""})
        environment.start()
        self.addCleanup(environment.stop)
        self.requests: list[tuple[str, str, Any]] = []
        self.client = mock.Mock()

        async def request(method: str, path: str, body: object = None, **kwargs: Any) -> Any:
            self.requests.append((method, path, kwargs.get("query")))
            return {}

        async def resolve(reference: str | None) -> str:
            return reference or "main"

        self.client._request = mock.AsyncMock(side_effect=request)
        self.client._resolve_workspace = mock.AsyncMock(side_effect=resolve)

    async def test_delete_sends_the_workspace_like_refresh(self) -> None:
        snapshot = Snapshot.from_id("snap-1", workspace="ws-private", client=self.client)
        await snapshot.refresh_async()
        await snapshot.delete_async()
        self.assertEqual(
            self.requests,
            [
                ("GET", "/sandbox-snapshots/snap-1", {"workspace_id": "ws-private"}),
                ("DELETE", "/sandbox-snapshots/snap-1", {"workspace_id": "ws-private"}),
            ],
        )

    async def test_delete_in_main_sends_no_workspace(self) -> None:
        await Snapshot.from_id("snap-1", client=self.client).delete_async()
        self.assertEqual(self.requests, [("DELETE", "/sandbox-snapshots/snap-1", {})])

    async def test_ids_are_encoded_into_the_path(self) -> None:
        # "?", "#" and "%" would otherwise start a query, end the path, or
        # smuggle an encoded "/".
        snapshot = Snapshot.from_id("snap-a?b#c%2Fd", client=self.client)
        await snapshot.refresh_async()
        await snapshot.delete_async()
        self.assertEqual(
            [path for _, path, _ in self.requests],
            ["/sandbox-snapshots/snap-a%3Fb%23c%252Fd"] * 2,
        )


if __name__ == "__main__":
    unittest.main()
