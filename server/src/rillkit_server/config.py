"""Server settings, from RILLKIT_SERVER_* environment variables."""

import os
import secrets
import socket
from dataclasses import dataclass, field
from typing import Any


class SettingsError(ValueError):
    """The server cannot start with these settings."""


def _replica_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}-{secrets.token_hex(2)}"


def _optional(value: str | None) -> str | None:
    return value.strip() if value and value.strip() else None


@dataclass
class ServerSettings:
    """
    - ``database_url``: Postgres (RILLKIT_SERVER_DATABASE_URL, else DATABASE_URL).
    - ``admin_token``: the bearer token for the HTTP API and dashboard
      (RILLKIT_SERVER_ADMIN_TOKEN, at least 16 characters). Required.
    - ``public_url``: how workers reach this server, shown in the connection snippet
      (RILLKIT_SERVER_PUBLIC_URL).
    - ``static_dir``: the built dashboard to serve at ``/`` (RILLKIT_SERVER_STATIC_DIR).
    - ``bootstrap_tenant`` / ``bootstrap_api_key``: create this tenant and API key at startup
      if missing. For local demos only (RILLKIT_SERVER_BOOTSTRAP_TENANT, ..._API_KEY).
    - ``umami_*``: optional dashboard analytics. When ``umami_script_url`` and
      ``umami_website_id`` are set, the server injects the Umami tracker into the dashboard's
      ``index.html``; otherwise the dashboard is served untouched. ``umami_recorder_url`` adds the
      replay recorder, and ``umami_domains`` adds a host allowlist as a second gate
      (RILLKIT_SERVER_UMAMI_SCRIPT_URL, ..._WEBSITE_ID, ..._RECORDER_URL, ..._DOMAINS).
    - ``demo_token``: expose this token on the dashboard's login page with a copy button, for
      public demos only (RILLKIT_SERVER_DEMO_TOKEN). Never set it for a real deployment.
    """

    database_url: str
    admin_token: str
    public_url: str = "http://localhost:8080"
    static_dir: str | None = None
    replica_id: str = field(default_factory=_replica_id)
    telemetry_interval_sec: float = 5.0
    autoscale_interval_sec: float = 5.0
    node_ttl_sec: float = 30.0
    directive_timeout_sec: float = 15.0
    bootstrap_tenant: str | None = None
    bootstrap_api_key: str | None = None
    umami_script_url: str | None = None
    umami_website_id: str | None = None
    umami_recorder_url: str | None = None
    umami_domains: str | None = None
    demo_token: str | None = None

    def __post_init__(self) -> None:
        if not self.database_url:
            raise SettingsError("RILLKIT_SERVER_DATABASE_URL (or DATABASE_URL) is required")
        if not self.admin_token or len(self.admin_token) < 16:
            raise SettingsError("RILLKIT_SERVER_ADMIN_TOKEN is required, at least 16 characters")
        if (self.bootstrap_tenant is None) != (self.bootstrap_api_key is None):
            raise SettingsError("set both RILLKIT_SERVER_BOOTSTRAP_TENANT and _API_KEY, or neither")
        self.umami_script_url = _optional(self.umami_script_url)
        self.umami_website_id = _optional(self.umami_website_id)
        self.umami_recorder_url = _optional(self.umami_recorder_url)
        self.umami_domains = _optional(self.umami_domains)
        self.demo_token = _optional(self.demo_token)
        if (self.umami_script_url is None) != (self.umami_website_id is None):
            raise SettingsError(
                "set both RILLKIT_SERVER_UMAMI_SCRIPT_URL and _WEBSITE_ID, or neither"
            )
        if self.umami_recorder_url is not None and self.umami_script_url is None:
            raise SettingsError(
                "RILLKIT_SERVER_UMAMI_RECORDER_URL needs RILLKIT_SERVER_UMAMI_SCRIPT_URL and "
                "_WEBSITE_ID"
            )

    @classmethod
    def from_env(cls, **overrides: Any) -> "ServerSettings":
        env = os.environ

        def number(name: str, default: float) -> float:
            value = env.get(f"RILLKIT_SERVER_{name}")
            return float(value) if value else default

        values: dict[str, Any] = {
            "database_url": env.get("RILLKIT_SERVER_DATABASE_URL") or env.get("DATABASE_URL", ""),
            "admin_token": env.get("RILLKIT_SERVER_ADMIN_TOKEN", ""),
            "public_url": env.get("RILLKIT_SERVER_PUBLIC_URL") or "http://localhost:8080",
            "static_dir": env.get("RILLKIT_SERVER_STATIC_DIR") or None,
            "telemetry_interval_sec": number("TELEMETRY_INTERVAL_SEC", 5.0),
            "autoscale_interval_sec": number("AUTOSCALE_INTERVAL_SEC", 5.0),
            "node_ttl_sec": number("NODE_TTL_SEC", 30.0),
            "bootstrap_tenant": env.get("RILLKIT_SERVER_BOOTSTRAP_TENANT") or None,
            "bootstrap_api_key": env.get("RILLKIT_SERVER_BOOTSTRAP_API_KEY") or None,
            "umami_script_url": _optional(env.get("RILLKIT_SERVER_UMAMI_SCRIPT_URL")),
            "umami_website_id": _optional(env.get("RILLKIT_SERVER_UMAMI_WEBSITE_ID")),
            "umami_recorder_url": _optional(env.get("RILLKIT_SERVER_UMAMI_RECORDER_URL")),
            "umami_domains": _optional(env.get("RILLKIT_SERVER_UMAMI_DOMAINS")),
            "demo_token": _optional(env.get("RILLKIT_SERVER_DEMO_TOKEN")),
        }
        if env.get("RILLKIT_SERVER_REPLICA_ID"):
            values["replica_id"] = env["RILLKIT_SERVER_REPLICA_ID"]
        values.update(overrides)
        return cls(**values)

    def __repr__(self) -> str:
        return (f"ServerSettings(public_url={self.public_url!r}, replica_id={self.replica_id!r}, "
                f"admin_token='***', database_url='***')")
