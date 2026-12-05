"""Live tests against a real Thunder API, run with pytest.

``unittest discover`` recurses into packages. These modules import pytest,
which the unit-test run does not install, so this package loads no tests of
its own and discovery does not enter it.
"""


def load_tests(loader, standard_tests, pattern):
    return standard_tests
