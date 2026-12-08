"""How the SDK reads a sandbox's build failure and words its ImageBuildError."""

from __future__ import annotations

import unittest

import thunder_sandbox as thunder
from thunder_sandbox._common.exceptions import IMAGE_BUILD_ERROR_LOG_LINES
from thunder_sandbox.sandbox import _build_failure


class BuildFailureParsingTest(unittest.TestCase):
    def test_a_full_failure_is_read(self) -> None:
        failure = _build_failure({
            "image_id": "img-1", "cause": "user", "code": "BUILD_FAILED",
            "step": "[1/2] RUN false", "exit_code": 1, "log": "a\nb\n",
        })
        self.assertEqual(failure, thunder.BuildFailure(
            cause="user", code="BUILD_FAILED", step="[1/2] RUN false", exit_code=1, log="a\nb\n", image_id="img-1",
        ))
        assert failure is not None
        self.assertTrue(failure.user_error)

    def test_no_failure_reads_as_none(self) -> None:
        for value in (None, "failed", ["x"], 3):
            with self.subTest(value=value):
                self.assertIsNone(_build_failure(value))

    def test_missing_or_odd_fields_read_as_empty(self) -> None:
        failure = _build_failure({"code": 7, "exit_code": "1", "log": None, "step": ["x"]})
        self.assertEqual(failure, thunder.BuildFailure(cause="platform", code="", step="", exit_code=None, log=""))
        assert failure is not None
        # Without a cause the image is not blamed.
        self.assertFalse(failure.user_error)

    def test_a_boolean_exit_code_is_not_an_exit_code(self) -> None:
        failure = _build_failure({"cause": "user", "exit_code": True})
        assert failure is not None
        self.assertIsNone(failure.exit_code)


class ImageBuildErrorMessageTest(unittest.TestCase):
    def test_a_long_log_is_trimmed_in_the_message_but_kept_whole(self) -> None:
        log = "".join(f"line {n}\n" for n in range(100))
        failure = thunder.BuildFailure(cause="user", code="BUILD_FAILED", step="[3/3] RUN make", exit_code=2, log=log)
        error = thunder.ImageBuildError("sbx-1", "Image build failed at [3/3] RUN make (exit code 2)", failure)
        message = str(error)
        self.assertTrue(message.startswith("sandbox sbx-1: Image build failed at [3/3] RUN make (exit code 2)"))
        self.assertIn("  line 99", message)
        self.assertNotIn(f"line {99 - IMAGE_BUILD_ERROR_LOG_LINES}\n", message)
        self.assertEqual(error.log, log)

    def test_a_user_failure_without_a_log_still_says_what_to_do(self) -> None:
        failure = thunder.BuildFailure(cause="user", code="IMAGE_CANNOT_BOOT_AS_VM")
        message = str(thunder.ImageBuildError("sbx-1", "the image cannot boot", failure))
        self.assertNotIn("build log", message)
        self.assertIn("Fix the Dockerfile or image", message)


if __name__ == "__main__":
    unittest.main()
