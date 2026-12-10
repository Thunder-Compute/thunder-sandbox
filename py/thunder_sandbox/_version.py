"""Installed distribution version."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("thunder-sandbox")
except PackageNotFoundError:
    # A source tree imported before installation. Sandboxes created by a
    # client older than 1.0.0 behave differently, so this must not read as one.
    __version__ = "1.0.1"

__all__ = ["__version__"]
