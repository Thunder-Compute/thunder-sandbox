"""Times as Thunder's API writes them."""

from __future__ import annotations

import re
from datetime import datetime, timezone

# A dot with no digits after it is refused: Python 3.10 alone would accept it.
_FRACTION = re.compile(r"\.(\d*)")


def parse_time(value: str) -> datetime:
    """An RFC 3339 time from the API, with its timezone (UTC if it has none).

    The API writes up to nine fraction digits, with trailing zeros trimmed,
    and ``Z`` for UTC; Python 3.10 parses neither, only exactly three or six digits
    and a numeric offset. The fraction is cut or padded to microseconds.
    Raises ``ValueError`` for anything that isn't such a time."""
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    fraction = _FRACTION.search(text)
    if fraction is not None:
        if not fraction.group(1):
            raise ValueError(f"no digits after the decimal point: {value!r}")
        text = text[:fraction.start()] + "." + fraction.group(1)[:6].ljust(6, "0") + text[fraction.end():]
    parsed = datetime.fromisoformat(text)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


__all__ = ["parse_time"]
