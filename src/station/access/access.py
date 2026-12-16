"""Prototype token scope for a station.

A prototype token may touch only the prototype that token belongs to.
Consul and conductor hostnames must match the configured address suffix.
"""

import ipaddress
import re
from urllib.parse import urlparse

from station.errors import ExternalError


class Denied(Exception):
    pass


DEFAULT_SERVICE_SUFFIX = "sokoyuku.com"
_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")

_service_env = ""
_service_suffix = DEFAULT_SERVICE_SUFFIX


def set_service_env(env) -> None:
    global _service_env
    _service_env = str(env or "").strip().lower()


def normalize_service_suffix(raw) -> str:
    text = str(raw or "").strip().lower().rstrip(".")
    if text.startswith("*."):
        text = text[2:]
    elif text.startswith("."):
        text = text[1:]
    if not text or any(_LABEL.fullmatch(label) is None for label in text.split(".")):
        raise ExternalError("address suffix is not a hostname", status=400, reason="address")
    return text


def set_service_suffix(suffix) -> str:
    global _service_suffix
    text = str(suffix or "").strip()
    if not text:
        text = DEFAULT_SERVICE_SUFFIX
    _service_suffix = normalize_service_suffix(text)
    return _service_suffix


def service_suffix() -> str:
    return _service_suffix


def _development(env) -> bool:
    value = _service_env if env is None else str(env or "").strip().lower()
    return value in ("development", "dev")


def _loopback_host(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def service_address_allowed(raw, env=None) -> bool:
    text = str(raw or "").strip()
    if not text:
        return False
    parsed = urlparse(text if "://" in text else "https://" + text)
    if parsed.scheme not in ("http", "https") or parsed.username or parsed.password:
        return False
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return False
    suffix = _service_suffix
    if host == suffix or host.endswith("." + suffix):
        return True
    return _development(env) and _loopback_host(host)


def require_service_address(raw, env=None) -> str:
    text = str(raw or "").strip()
    if not service_address_allowed(text, env):
        raise ExternalError("address is not allowed", status=400, reason="address")
    return text


def same_prototype(actor_prototype_id, resource_prototype_id) -> bool:
    try:
        actor = int(actor_prototype_id)
        resource = int(resource_prototype_id)
    except (TypeError, ValueError):
        return False
    return actor > 0 and actor == resource


def allow_prototype(actor_prototype_id, resource_prototype_id) -> None:
    if not same_prototype(actor_prototype_id, resource_prototype_id):
        raise Denied("prototype cannot access another prototype's resource")


def authorize_tenant(registry, header_token):
    if registry is None:
        return None
    return registry.authorize(header_token)


def hosted(registry, prototype_id) -> bool:
    if registry is None or not same_prototype(prototype_id, prototype_id):
        return False
    return bool(registry.hosts(int(prototype_id)))
