"""Installed distribution version."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("thunder-sandbox")
except PackageNotFoundError:
    # A source tree imported before installation. Thunder starts sandboxes
    # differently for clients older than 1.0.0, so this must not read as one.
    __version__ = "1.0.0"

__all__ = ["__version__"]
