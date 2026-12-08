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
            "error": "process did not complete successfully: exit code: 1",
        })
        self.assertEqual(failure, thunder.BuildFailure(
            cause="user", code="BUILD_FAILED", step="[1/2] RUN false", exit_code=1, log="a\nb\n", image_id="img-1",
            error="process did not complete successfully: exit code: 1",
        ))
        assert failure is not None
        self.assertTrue(failure.user_error)

    def test_no_failure_reads_as_none(self) -> None:
        for value in (None, "failed", ["x"], 3):
            with self.subTest(value=value):
                self.assertIsNone(_build_failure(value))

    def test_missing_or_odd_fields_read_as_empty(self) -> None:
        failure = _build_failure({"code": 7, "exit_code": "1", "log": None, "step": ["x"], "error": 3})
        self.assertEqual(failure, thunder.BuildFailure(cause="unknown", code="", step="", exit_code=None, log=""))

    def test_a_missing_or_unrecognized_cause_is_unknown(self) -> None:
        # Without evidence the image is neither blamed nor cleared.
        for cause in (None, "", "someone", 1):
            with self.subTest(cause=cause):
                failure = _build_failure({"cause": cause, "code": "BUILD_FAILED"})
                assert failure is not None
                self.assertEqual(failure.cause, "unknown")
                self.assertFalse(failure.user_error)
                self.assertFalse(failure.platform_error)

    def test_platform_is_read_as_platform(self) -> None:
        failure = _build_failure({"cause": "platform", "code": "INTERNAL_ERROR"})
        assert failure is not None
        self.assertTrue(failure.platform_error)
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

    def test_an_unknown_failure_shows_the_error_and_says_to_check_it(self) -> None:
        failure = thunder.BuildFailure(
            cause="unknown", code="BUILD_FAILED", log="#3 resolving docker.io/library/pyhton\n",
            error="docker.io/library/pyhton:3.12: not found",
        )
        error = thunder.ImageBuildError("sbx-1", "the image build failed", failure)
        message = str(error)
        self.assertEqual(error.error, "docker.io/library/pyhton:3.12: not found")
        self.assertIn("build log (last lines):\n  #3 resolving docker.io/library/pyhton", message)
        self.assertIn("\nerror: docker.io/library/pyhton:3.12: not found\n", message)
        self.assertTrue(message.endswith("otherwise create the sandbox again."))
        self.assertNotIn("Fix the Dockerfile or image and create", message)
        self.assertNotIn("is not at fault", message)

    def test_an_unknown_error_already_in_the_summary_is_not_repeated(self) -> None:
        failure = thunder.BuildFailure(cause="unknown", code="BUILD_FAILED", error='"/app.py": not found')
        summary = 'Image build failed: "/app.py": not found'
        message = str(thunder.ImageBuildError("sbx-1", summary, failure))
        self.assertEqual(message.count('"/app.py": not found'), 1)
        self.assertNotIn("error:", message)
        self.assertNotIn("build log", message)
        self.assertIn("Check the error above", message)

    def test_a_platform_failure_shows_no_log_or_error(self) -> None:
        failure = thunder.BuildFailure(cause="platform", code="INTERNAL_ERROR", log="internals", error="internal")
        error = thunder.ImageBuildError("sbx-1", "Thunder could not build this image (INTERNAL_ERROR)", failure)
        self.assertTrue(error.platform_error)
        self.assertEqual(str(error), "sandbox sbx-1: Thunder could not build this image (INTERNAL_ERROR)\n"
                                     "The image is not at fault: create the sandbox again.")


if __name__ == "__main__":
    unittest.main()
