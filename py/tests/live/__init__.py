"""Live tests, run with pytest (see ``conftest.py``). ``unittest discover``
recurses into this package; ``load_tests`` keeps it out, since these modules
import pytest, which installing the package doesn't."""

from __future__ import annotations

import unittest


def load_tests(
    loader: unittest.TestLoader, tests: unittest.TestSuite, pattern: str | None
) -> unittest.TestSuite:
    return unittest.TestSuite()
