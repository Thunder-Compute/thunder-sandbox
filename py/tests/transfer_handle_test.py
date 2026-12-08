"""Uploads and downloads: blocking, and in the background through a
``Transfer`` and its progress."""

from __future__ import annotations

import asyncio
import gc
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import thunder_sandbox as thunder
from thunder_sandbox._common.exceptions import (
    InvalidRequestError,
    SandboxFailedError,
    SandboxTimeoutError,
)
from thunder_sandbox.channels.spec import TransferMeter, TransferResult

from .channel_choice_test import READY_VM

Phase = thunder.TransferPhase
Progress = thunder.TransferProgress


class MeterTest(unittest.TestCase):
    def test_it_starts_preparing_without_counts(self) -> None:
        self.assertEqual(TransferMeter().progress, Progress(Phase.PREPARING, None, None))

    def test_counts_never_go_backwards(self) -> None:
        meter = TransferMeter()
        meter.transferring(100)
        meter.moved(60)
        meter.moved(40)  # resumed from an earlier offset
        self.assertEqual(meter.progress, Progress(Phase.TRANSFERRING, 60, 100))
        meter.transferring()  # a download starting again keeps its total and count
        self.assertEqual(meter.progress, Progress(Phase.TRANSFERRING, 60, 100))
        meter.moved(100)
        meter.phase(Phase.FINISHING)
        self.assertEqual(meter.progress, Progress(Phase.FINISHING, 100, 100))

    def test_a_restart_starts_the_counts_over(self) -> None:
        meter = TransferMeter()
        meter.transferring()
        meter.total(100)
        meter.moved(80)
        meter.restarted()
        self.assertEqual(meter.progress, Progress(Phase.TRANSFERRING, 0, None))

    def test_a_phase_only_channel_reports_no_counts(self) -> None:
        meter = TransferMeter()
        meter.phase(Phase.TRANSFERRING)
        self.assertEqual(meter.progress, Progress(Phase.TRANSFERRING, None, None))


class TransferTest(unittest.TestCase):
    """Through the public API, as a caller uses it."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.source = Path(directory.name) / "data"
        self.source.write_text("x")
        self.channel = mock.Mock(absolute=mock.AsyncMock(side_effect=lambda path: path))
        self.sandbox = thunder.Sandbox(mock.Mock(), READY_VM)
        self.sandbox._get_channel = mock.AsyncMock(return_value=self.channel)  # type: ignore[method-assign]

    def uploading(self, transfer: Any) -> None:
        """The channel's upload runs ``transfer(request)``."""
        self.channel.upload = mock.Mock(side_effect=transfer)

    def test_upload_returns_the_path_once_the_copy_has_finished(self) -> None:
        finished = threading.Event()

        async def transfer(request: Any) -> TransferResult:
            await asyncio.sleep(0.05)
            finished.set()
            return TransferResult("/dst/data")

        self.uploading(transfer)
        self.assertEqual(self.sandbox.filesystem.upload(self.source, "/dst"), "/dst/data")
        self.assertTrue(finished.is_set())

    def test_upload_raises_a_failure(self) -> None:
        async def transfer(request: Any) -> TransferResult:
            raise SandboxFailedError("disk full")

        self.uploading(transfer)
        with self.assertRaisesRegex(SandboxFailedError, "disk full"):
            self.sandbox.filesystem.upload(self.source, "/dst")

    def test_download_returns_the_path_once_the_copy_has_finished(self) -> None:
        async def transfer(request: Any) -> TransferResult:
            await asyncio.sleep(0.05)
            return TransferResult(str(request.local_path))

        self.channel.download = mock.Mock(side_effect=transfer)
        self.assertEqual(self.sandbox.filesystem.download("/src", "out"), "out")

    def test_cancelling_upload_async_cancels_the_copy(self) -> None:
        started = threading.Event()
        cancelled = threading.Event()

        async def transfer(request: Any) -> TransferResult:
            started.set()
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                cancelled.set()
                raise
            return TransferResult("/dst/data")

        self.uploading(transfer)

        async def run() -> None:
            task = asyncio.ensure_future(self.sandbox.filesystem.upload_async(self.source, "/dst"))
            await asyncio.to_thread(started.wait, 5)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        asyncio.run(run())
        self.assertTrue(cancelled.wait(5))

    def test_start_upload_returns_at_once_and_wait_gives_the_path(self) -> None:
        release = threading.Event()

        async def transfer(request: Any) -> TransferResult:
            request.meter.transferring(10)
            await asyncio.to_thread(release.wait, 5)
            request.meter.moved(10)
            return TransferResult("/dst/data")

        self.uploading(transfer)
        handle = self.sandbox.filesystem.start_upload(self.source, "/dst")
        self.assertIsInstance(handle, thunder.Transfer)
        self.assertIn(handle.progress.phase, (Phase.PREPARING, Phase.TRANSFERRING))
        release.set()
        self.assertEqual(handle.wait(), "/dst/data")
        self.assertEqual(handle.progress, Progress(Phase.DONE, 10, 10))

    def test_a_bad_argument_raises_from_start_upload(self) -> None:
        self.channel.check_upload = mock.Mock(side_effect=InvalidRequestError("no such source"))
        self.channel.upload = mock.Mock()
        with self.assertRaisesRegex(InvalidRequestError, "no such source"):
            self.sandbox.filesystem.start_upload(self.source, "/dst")
        self.channel.upload.assert_not_called()

    def test_a_failure_is_raised_by_wait(self) -> None:
        async def transfer(request: Any) -> TransferResult:
            raise SandboxFailedError("disk full")

        self.uploading(transfer)
        handle = self.sandbox.filesystem.start_upload(self.source, "/dst")
        with self.assertRaisesRegex(SandboxFailedError, "disk full"):
            handle.wait()
        self.assertIs(handle.progress.phase, Phase.FAILED)
        # Every wait raises it again.
        with self.assertRaisesRegex(SandboxFailedError, "disk full"):
            handle.wait()

    def test_giving_up_on_a_wait_leaves_the_transfer_running(self) -> None:
        release = threading.Event()

        async def transfer(request: Any) -> TransferResult:
            await asyncio.to_thread(release.wait, 5)
            return TransferResult("/dst/data")

        self.uploading(transfer)
        handle = self.sandbox.filesystem.start_upload(self.source, "/dst")
        with self.assertRaisesRegex(SandboxTimeoutError, "did not finish within 0.05 seconds"):
            handle.wait(timeout_sec=0.05)
        release.set()
        self.assertEqual(handle.wait(), "/dst/data")

    def test_the_transfers_own_timeout_is_raised_as_it_came(self) -> None:
        async def transfer(request: Any) -> TransferResult:
            raise SandboxTimeoutError("upload to sandbox sbx-1 did not finish within 1 seconds")

        self.uploading(transfer)
        handle = self.sandbox.filesystem.start_upload(self.source, "/dst", timeout_sec=1)
        with self.assertRaisesRegex(SandboxTimeoutError, "within 1 seconds"):
            handle.wait(timeout_sec=5)

    def test_a_dropped_handle_still_finishes_and_logs_nothing(self) -> None:
        # As with a Process: nobody has to wait for it, and an unwaited
        # failure isn't reported.
        finished = threading.Event()

        async def transfer(request: Any) -> TransferResult:
            await asyncio.sleep(0.05)
            gc.collect()
            finished.set()
            raise SandboxFailedError("nobody is waiting")

        self.uploading(transfer)
        with self.assertNoLogs("asyncio"):
            self.sandbox.filesystem.start_upload(self.source, "/dst")
            gc.collect()
            self.assertTrue(finished.wait(5))
            time.sleep(0.05)
            gc.collect()

    def test_start_download_returns_a_transfer_too(self) -> None:
        async def transfer(request: Any) -> TransferResult:
            return TransferResult(str(request.local_path))

        self.channel.download = mock.Mock(side_effect=transfer)
        handle = self.sandbox.filesystem.start_download("/src", "out")
        self.assertEqual(handle.wait(), "out")
        self.channel.check_download.assert_called_once()

    def test_wait_works_from_async_code_too(self) -> None:
        async def transfer(request: Any) -> TransferResult:
            return TransferResult("/dst/data")

        self.uploading(transfer)

        async def run() -> str:
            handle = await self.sandbox.filesystem.start_upload_async(self.source, "/dst")
            return await handle.wait_async()

        self.assertEqual(asyncio.run(run()), "/dst/data")


if __name__ == "__main__":
    unittest.main()
