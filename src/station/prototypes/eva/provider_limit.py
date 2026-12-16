import asyncio
import contextvars
import json
import random
import time
from urllib.parse import urlparse

from station import logger
from station.runtime import values

CODEX_HOST = "chatgpt.com"

_acct = contextvars.ContextVar("eva_provider_acct", default="")
_hold = contextvars.ContextVar("eva_provider_hold", default=None)


def bind_provider_account(acct_id):
    return _acct.set(acct_id or "")


def reset_provider_account(token):
    _acct.reset(token)


def _host(url):
    return (urlparse(url).hostname or "").lower()


def _retry_after_seconds(headers, default):
    if headers is None:
        return default
    raw = headers.get("Retry-After")
    if raw is None:
        return default
    text = str(raw).strip()
    if not text.isdigit():
        return default
    seconds = int(text)
    if seconds <= 0:
        return default
    if seconds > values.account_backoff_cap_seconds:
        return values.account_backoff_cap_seconds
    return seconds


def _parsed_json(raw):
    if type(raw) is bytes:
        text = raw.decode("utf-8", errors="replace")
    elif type(raw) is str:
        text = raw
    else:
        return None
    stripped = text.lstrip()
    if not stripped.startswith("{") and not stripped.startswith("["):
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


def _is_json_body(data, content_type, raw):
    if type(data) is dict:
        return True
    kind = (content_type or "").split(";")[0].strip().lower()
    if "html" in kind:
        return False
    if type(raw) is str and raw.lstrip().startswith("<"):
        return False
    if type(raw) is bytes and raw.lstrip().startswith(b"<"):
        return False
    parsed = _parsed_json(raw)
    return type(parsed) is dict


def _scope(status, data, content_type, raw):
    if status not in {403, 429}:
        return ""
    if _is_json_body(data, content_type, raw) and status == 429:
        return "account"
    if not _is_json_body(data, content_type, raw):
        return "host"
    return ""


class _Hold:
    def __init__(self, acct, codex):
        self.acct = acct
        self.codex = codex


class ProviderLimits:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._until = {}
        self._strikes = {}
        self._inflight = {}
        self._codex_inflight = 0
        self._codex_until = 0.0
        self._codex_need_probe = False
        self._counts = {}

    def _account_wait(self, acct, now):
        until = self._until.get(acct, 0)
        if until <= now:
            if until:
                self._strikes[acct] = 0
                self._until.pop(acct, None)
            return 0
        return int(until - now) + 1

    def _backoff_seconds(self, acct, headers):
        strike = self._strikes.get(acct, 0) + 1
        self._strikes[acct] = strike
        base = 2 ** min(strike, 5)
        default = min(values.account_backoff_cap_seconds, int(base * (0.5 + random.random())))
        if default <= 0:
            default = 1
        return _retry_after_seconds(headers, default)

    async def enter(self, url):
        host = _host(url)
        codex = host == CODEX_HOST
        acct = _acct.get()
        async with self._lock:
            now = time.monotonic()
            if codex and now < self._codex_until:
                return "ChatGPT sign-in from this station is temporarily busy."
            if acct:
                wait_s = self._account_wait(acct, now)
                if wait_s:
                    return "This sign-in is rate limited. Retry after %d seconds." % wait_s
                if self._inflight.get(acct, 0) >= 1:
                    return "A request is already running for this sign-in."
            probe = False
            if codex and self._codex_need_probe:
                probe = True
                self._codex_need_probe = False
            elif codex and self._codex_inflight >= values.codex_inflight:
                return "ChatGPT sign-in from this station is temporarily busy."
            if acct:
                self._inflight[acct] = self._inflight.get(acct, 0) + 1
            if codex:
                self._codex_inflight += 1
            _hold.set(_Hold(acct, codex))
            if probe:
                logger.info("chatgpt.com probe acct_id=%s", acct)
            return ""

    async def leave(self):
        hold = _hold.get()
        if hold is None:
            return
        _hold.set(None)
        async with self._lock:
            if hold.acct:
                current = self._inflight.get(hold.acct, 0)
                if current > 0:
                    self._inflight[hold.acct] = current - 1
            if hold.codex and self._codex_inflight > 0:
                self._codex_inflight -= 1

    async def note(self, url, status, headers, data, raw, content_type):
        host = _host(url)
        scope = _scope(status, data, content_type, raw)
        if not scope:
            return ""
        acct = _acct.get()
        body = "json" if scope == "account" else "html"
        async with self._lock:
            key = (host, acct, scope)
            count = self._counts.get(key, 0) + 1
            self._counts[key] = count
            seconds = 0
            if scope == "account" and acct:
                seconds = self._backoff_seconds(acct, headers)
                self._until[acct] = time.monotonic() + seconds
            if scope == "host" and host == CODEX_HOST:
                pause = _retry_after_seconds(headers, values.codex_pause_seconds)
                self._codex_until = time.monotonic() + pause
                self._codex_need_probe = True
        logger.warning(
            "provider limit host=%s status=%s acct_id=%s body=%s scope=%s count=%s",
            host,
            status,
            acct,
            body,
            scope,
            count,
        )
        if scope == "host" and host == CODEX_HOST:
            logger.error("chatgpt.com returned non-JSON status=%s acct_id=%s", status, acct)
            return "ChatGPT sign-in from this station is temporarily busy."
        if scope == "account":
            if seconds:
                return "This sign-in is rate limited. Retry after %d seconds." % seconds
            return "This sign-in is rate limited."
        if scope == "host":
            return "The model provider blocked this station address."
        return ""


_limits = ProviderLimits()


async def begin_provider_call(url):
    return await _limits.enter(url)


async def end_provider_call(url):
    await _limits.leave()


async def provider_limit_message(url, resp, data, raw):
    content_type = resp.headers.get("Content-Type") or ""
    return await _limits.note(url, resp.status, resp.headers, data, raw, content_type)
