"""Synthetic SDK responses. No client credentials are stored or checked."""

from __future__ import annotations

import base64
import datetime
import json
import secrets
from typing import Any


def generate_scoped_token(scope: str | None = None) -> str:
    """Generate a scoped JWT-like token.

    Creates a minimal JWT structure that the SDK can parse to extract
    expiration time. This is not a cryptographically valid JWT, but
    provides the format the SDK expects.

    Args:
        scope: Optional scope string for the token

    Returns:
        JWT-format token string
    """
    exp_time = int(
        (
            datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
        ).timestamp()
    )

    header = (
        base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').decode().rstrip("=")
    )

    payload_data = {
        "exp": exp_time,
        "scope": scope or "streaming",
        "iat": int(datetime.datetime.now(datetime.timezone.utc).timestamp()),
    }
    payload = (
        base64.urlsafe_b64encode(json.dumps(payload_data).encode()).decode().rstrip("=")
    )

    signature = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode().rstrip("=")

    return f"{header}.{payload}.{signature}"


def parse_form_urlencoded(body: str) -> dict[str, Any]:
    """Parse application/x-www-form-urlencoded body."""
    from urllib.parse import parse_qs

    parsed = parse_qs(body)
    # Get first value for each key
    return {k: v[0] if v else None for k, v in parsed.items()}
