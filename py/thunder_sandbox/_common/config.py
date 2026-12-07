"""Configuration shared with the Thunder CLI."""

from __future__ import annotations

import json
import os
from pathlib import Path
from urllib.parse import urlsplit

from .exceptions import AuthenticationError, InvalidRequestError

DEFAULT_API_URL = "https://api.thundercompute.com:8443"
# The workspace for calls that do not name one.
WORKSPACE_ENV_VAR = "TNR_WORKSPACE"


class ThunderPaths:
    """Where the SDK keeps state: the Thunder CLI's credentials, and caches.

    ``root`` defaults to ``TNR_HOME``, else ``~/.thunder``."""

    def __init__(self, root: Path | None = None) -> None:
        configured_root = os.environ.get("TNR_HOME")
        self.root = Path(root or configured_root or Path.home() / ".thunder").expanduser()
        self.credentials = self.root / "cli_config.json"
        self.image_build_contexts = self.root / "image_build_contexts"


class ClientConfig:
    """Resolved credentials. Explicit values, env, then CLI state win."""

    def __init__(
        self,
        *,
        api_url: str | None = None,
        api_token: str | None = None,
        paths: ThunderPaths | None = None,
    ) -> None:
        self.paths = paths or ThunderPaths()
        cli = _read_json(self.paths.credentials)
        self.api_token = api_token or os.environ.get("TNR_API_TOKEN") or cli.get("token")
        # A token from the CLI's state is a short-lived login token that the
        # CLI renews in that file, so it is read again when the API refuses it.
        self._token_from_cli = not api_token and not os.environ.get("TNR_API_TOKEN")
        self.api_url = str(
            api_url
            or os.environ.get("TNR_API_URL")
            or cli.get("api_url")
            or DEFAULT_API_URL
        ).rstrip("/")
        parsed_url = urlsplit(self.api_url)
        if parsed_url.scheme != "https" or not parsed_url.netloc:
            raise InvalidRequestError("api_url must be an absolute HTTPS URL")

    def reload_cli_token(self) -> bool:
        """Adopt the CLI's current token if it changed; report whether it did."""
        if not self._token_from_cli:
            return False
        try:
            token = _read_json(self.paths.credentials).get("token")
        except InvalidRequestError:
            return False
        if not isinstance(token, str) or not token or token == self.api_token:
            return False
        self.api_token = token
        return True

    @classmethod
    def from_cli(cls, *, root: Path | None = None) -> "ClientConfig":
        config = cls(paths=ThunderPaths(root))
        if not config.api_token:
            raise AuthenticationError("no authentication token found; run 'tnr login'")
        return config


def _read_json(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, json.JSONDecodeError) as exc:
        raise InvalidRequestError(f"could not read Thunder configuration at {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise InvalidRequestError(f"Thunder configuration at {path} must be a JSON object")
    return value
