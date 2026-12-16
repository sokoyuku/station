import base64
import json
import time
from dataclasses import dataclass
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

from station import logger
from station.errors import ExternalError
from station.runtime import values
from station.prototypes.boundary import ext_dict, ext_float, ext_int, ext_str
from station.prototypes.copyfmt import copy_span

XAI_OAUTH_ISSUER = "https://auth.x.ai"
XAI_OAUTH_DISCOVERY_URL = "%s/.well-known/openid-configuration" % XAI_OAUTH_ISSUER
XAI_OAUTH_CLIENT_ID = "b1a00492-073a-47ea-816f-4c329264a828"
XAI_OAUTH_SCOPE = "openid profile email offline_access grok-cli:access api:access"
XAI_OAUTH_REFRESH_SKEW_MS = 60 * 60 * 1000

DEFAULT_TOKEN_ENDPOINT = "https://auth.x.ai/oauth2/token"
DEFAULT_DEVICE_AUTHORIZATION_ENDPOINT = "https://auth.x.ai/oauth2/device/code"
DEVICE_CODE_GRANT_TYPE = "urn:ietf:params:oauth:grant-type:device_code"
DEVICE_CODE_DEFAULT_INTERVAL_MS = 5_000
DEVICE_CODE_MIN_INTERVAL_MS = 1_000
DEVICE_CODE_SLOW_DOWN_INCREMENT_MS = 5_000
DEVICE_CODE_DEFAULT_EXPIRES_MS = 5 * 60 * 1000
OAUTH_POLLING_SAFETY_MARGIN_MS = 3_000


class DeviceLoginLimited(RuntimeError):
    def __init__(self, key, seconds):
        super().__init__("device login rate limited")
        self.key = key
        self.seconds = seconds


def _device_retry_after(headers):
    raw = ""
    if headers is not None:
        raw = headers.get("Retry-After") or ""
    text = str(raw).strip()
    if text.isdigit():
        seconds = int(text)
        if seconds > 0:
            return min(seconds, values.login_device_limit_cap_seconds)
    return values.login_device_limit_seconds

@dataclass(slots=True)
class OAuthCredentials:
    access: str
    refresh: str
    expires: int
    token_endpoint: str = ""
    id_token: str = ""
    token_type: str = "Bearer"
    provider: str = "grok"

    def is_fresh(self, *, now_ms=None):
        current = int(time.time() * 1000) if now_ms is None else now_ms
        return self.access and (not self.expires or self.expires > current)

@dataclass(slots=True)
class PendingDeviceLogin:
    device_code: str
    user_code: str
    verification_uri: str
    verification_uri_complete: str
    expires_in: int
    interval: int
    token_endpoint: str
    device_authorization_endpoint: str

def _validate_xai_endpoint(url):
    url = ext_str('oauth endpoint', url, strip=False)
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or (host != "x.ai" and not host.endswith(".x.ai")):
        raise ExternalError("xAI OAuth discovery returned an unexpected endpoint: %s" % url)
    return url

def _http_json(method, url, *, headers=None, body=None, timeout=30.0):
    status, data, _response_headers = _http_json_status(method, url, headers=headers, body=body, timeout=timeout)
    if status < 200 or status >= 300:
        detail = ""
        if type(data) is dict:
            error_description = data.get("error_description")
            error = data.get("error")
            if error_description is not None:
                error_description = ext_str('error_description', error_description, strip=False)
            if error is not None:
                error = ext_str('error', error, strip=False)
            if error_description:
                detail = error_description
            elif error:
                detail = error
        elif type(data) is str:
            detail = data
        elif data is not None:
            raise ExternalError("oauth error body must be dict or str")
        raise RuntimeError("xAI OAuth HTTP %s%s" % (status, (": " + detail) if detail else ""))
    return data

def _decode_body(headers, raw_bytes):
    raw = raw_bytes.decode("utf-8", errors="replace")
    if not raw:
        return {}
    content_type = (headers.get("Content-Type") or "").split(";")[0].strip().lower()
    if "json" not in content_type:
        return raw
    return json.loads(raw)

def _http_json_status(method, url, *, headers=None, body=None, timeout=30.0):
    sent = {"User-Agent": values.user_agent}
    if headers:
        sent.update(headers)
    req = Request(url, data=body, headers=sent, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.status, _decode_body(resp.headers, resp.read()), resp.headers
    except HTTPError as exc:
        return int(exc.code), _decode_body(exc.headers, exc.read()), exc.headers

def _default_oauth_endpoints():
    return {
        "token_endpoint": DEFAULT_TOKEN_ENDPOINT,
        "device_authorization_endpoint": DEFAULT_DEVICE_AUTHORIZATION_ENDPOINT,
    }

def discover_xai_oauth():
    try:
        data = _http_json("GET", XAI_OAUTH_DISCOVERY_URL, headers={"Accept": "application/json"})
    except (OSError, RuntimeError) as exc:
        logger.info("xAI OAuth discovery failed (%s); using defaults", exc)
        return _default_oauth_endpoints()
    data = ext_dict('oauth discovery response', data)
    token_endpoint = data.get("token_endpoint")
    device_authorization_endpoint = data.get("device_authorization_endpoint")
    if not token_endpoint or not device_authorization_endpoint:
        logger.info("xAI OAuth discovery missing device endpoints; using defaults")
        return _default_oauth_endpoints()
    return {
        "token_endpoint": _validate_xai_endpoint(token_endpoint),
        "device_authorization_endpoint": _validate_xai_endpoint(device_authorization_endpoint),
    }

def _credentials_from_token_payload(data, token_endpoint, fallback_refresh=""):
    data = ext_dict('xAI token response', data)
    access = data.get("access_token")
    access = ext_str('access_token', access, strip=False)
    if not access:
        raise RuntimeError("xAI token response did not include an access token")
    refresh = data.get("refresh_token", fallback_refresh)
    refresh = ext_str('refresh_token', refresh, strip=False)
    if not refresh:
        raise RuntimeError("xAI token response did not include a refresh token")
    expires_in = data.get("expires_in", 3600)
    expires_in = ext_float('expires_in', expires_in)
    expires = int(time.time() * 1000) + int(expires_in) * 1000 - XAI_OAUTH_REFRESH_SKEW_MS
    id_token = data.get("id_token", "")
    token_type = data.get("token_type", "Bearer")
    id_token = ext_str('id_token', id_token, strip=False)
    token_type = ext_str('token_type', token_type, strip=False)
    return OAuthCredentials(
        access=access,
        refresh=refresh,
        expires=expires,
        token_endpoint=token_endpoint,
        id_token=id_token,
        token_type=token_type,
    )

def exchange_xai_token(token_endpoint, body):
    token_endpoint = _validate_xai_endpoint(token_endpoint)
    payload = urlencode(body).encode("utf-8")
    data = _http_json(
        "POST",
        token_endpoint,
        headers={
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        body=payload,
    )
    return _credentials_from_token_payload(data, token_endpoint, fallback_refresh=body.get("refresh_token", ""))

def refresh_xai_credentials(credentials):
    if not credentials.refresh:
        raise RuntimeError("xAI credentials are expired and do not include a refresh token")
    token_endpoint = credentials.token_endpoint
    if not token_endpoint:
        token_endpoint = discover_xai_oauth()["token_endpoint"]
    else:
        token_endpoint = _validate_xai_endpoint(token_endpoint)
    return exchange_xai_token(
        token_endpoint,
        {
            "grant_type": "refresh_token",
            "refresh_token": credentials.refresh,
            "client_id": XAI_OAUTH_CLIENT_ID,
        },
    )

def ensure_fresh_credentials(credentials):
    if credentials.is_fresh():
        return credentials
    return refresh_xai_credentials(credentials)

def _positive_seconds_to_ms(value, default_ms):
    if value <= 0:
        return default_ms
    return int(value * 1000)

def begin_device_login():
    discovery = discover_xai_oauth()
    device_endpoint = discovery["device_authorization_endpoint"]
    token_endpoint = discovery["token_endpoint"]
    payload = urlencode(
        {
            "client_id": XAI_OAUTH_CLIENT_ID,
            "scope": XAI_OAUTH_SCOPE,
        }
    ).encode("utf-8")
    status, data, response_headers = _http_json_status(
        "POST",
        device_endpoint,
        headers={
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        body=payload,
    )
    if status == 429:
        raise DeviceLoginLimited("grok", _device_retry_after(response_headers))
    if status < 200 or status >= 300:
        raise RuntimeError("xAI OAuth HTTP %s" % status)
    data = ext_dict('xAI device code response', data)
    device_code = data.get("device_code")
    user_code = data.get("user_code")
    verification_uri = data.get("verification_uri")
    verification_uri_complete = data.get("verification_uri_complete", "")
    device_code = ext_str("device_code", device_code, default="")
    if not device_code:
        raise RuntimeError("xAI device code response is missing device_code")
    user_code = ext_str("user_code", user_code, default="")
    if not user_code:
        raise RuntimeError("xAI device code response is missing user_code")
    verification_uri = ext_str("verification_uri", verification_uri, default="")
    if not verification_uri:
        raise RuntimeError("xAI device code response is missing verification_uri")
    verification_uri_complete = ext_str("verification_uri_complete", verification_uri_complete, strip=False)
    expires_in = data.get("expires_in", 300)
    expires_in = ext_float('expires_in', expires_in)
    interval = data.get("interval", 5)
    interval = ext_float('interval', interval)
    interval = int(interval)
    if interval <= 0:
        raise ExternalError("interval must be > 0")
    return PendingDeviceLogin(
        device_code=device_code,
        user_code=user_code,
        verification_uri=verification_uri,
        verification_uri_complete=verification_uri_complete,
        expires_in=int(expires_in),
        interval=interval,
        token_endpoint=token_endpoint,
        device_authorization_endpoint=device_endpoint,
    )

def poll_device_code_token(pending, *, sleep=None, now_ms=None):
    sleep_fn = time.sleep if sleep is None else sleep
    now_fn = (lambda: int(time.time() * 1000)) if now_ms is None else now_ms
    expires_in_ms = _positive_seconds_to_ms(pending.expires_in, DEVICE_CODE_DEFAULT_EXPIRES_MS)
    deadline = now_fn() + expires_in_ms
    interval_ms = max(
        _positive_seconds_to_ms(pending.interval, DEVICE_CODE_DEFAULT_INTERVAL_MS),
        DEVICE_CODE_MIN_INTERVAL_MS,
    )
    token_endpoint = _validate_xai_endpoint(pending.token_endpoint)
    body = urlencode(
        {
            "grant_type": DEVICE_CODE_GRANT_TYPE,
            "client_id": XAI_OAUTH_CLIENT_ID,
            "device_code": pending.device_code,
        }
    ).encode("utf-8")

    while now_fn() < deadline:
        status, data, response_headers = _http_json_status(
            "POST",
            token_endpoint,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            body=body,
        )
        if status == 429:
            raise DeviceLoginLimited("grok", _device_retry_after(response_headers))
        if status >= 200 and status < 300:
            return _credentials_from_token_payload(data, token_endpoint)

        error = ""
        error_description = ""
        if type(data) is dict:
            raw_error = data.get("error", "")
            raw_description = data.get("error_description", "")
            raw_error = ext_str('oauth error', raw_error, strip=False)
            raw_description = ext_str('oauth error_description', raw_description, strip=False)
            error = raw_error
            error_description = raw_description
        remaining_ms = max(0, deadline - now_fn())
        if error == "authorization_pending":
            sleep_fn(min((interval_ms + OAUTH_POLLING_SAFETY_MARGIN_MS) / 1000.0, remaining_ms / 1000.0))
            continue
        if error == "slow_down":
            interval_ms += DEVICE_CODE_SLOW_DOWN_INCREMENT_MS
            sleep_fn(min((interval_ms + OAUTH_POLLING_SAFETY_MARGIN_MS) / 1000.0, remaining_ms / 1000.0))
            continue
        if error in {"access_denied", "authorization_denied"}:
            raise RuntimeError("xAI device authorization was denied")
        if error == "expired_token":
            raise RuntimeError("xAI device code expired - please re-run %s" % copy_span("/login"))
        if error_description or error:
            detail = error_description or error
        elif type(data) is str:
            detail = data
        elif data is None:
            detail = ""
        else:
            raise ExternalError("oauth poll error body must be dict or str")
        raise RuntimeError("xAI device token exchange failed (%s)%s" % (status, (": " + detail) if detail else ""))

    raise RuntimeError("xAI device authorization timed out")


OPENAI_ISSUER = "https://auth.openai.com"
OPENAI_CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
OPENAI_DEVICE_USERCODE_URL = "%s/api/accounts/deviceauth/usercode" % OPENAI_ISSUER
OPENAI_DEVICE_TOKEN_URL = "%s/api/accounts/deviceauth/token" % OPENAI_ISSUER
OPENAI_TOKEN_URL = "%s/oauth/token" % OPENAI_ISSUER
OPENAI_DEVICE_VERIFY_URL = "%s/codex/device" % OPENAI_ISSUER
OPENAI_DEVICE_REDIRECT = "%s/deviceauth/callback" % OPENAI_ISSUER
OPENAI_REFRESH_SKEW_MS = 2 * 60 * 1000


@dataclass(slots=True)
class GptPendingDeviceLogin:
    device_auth_id: str
    user_code: str
    verification_uri: str
    interval: int
    expires_in: int


def _jwt_payload(token):
    parts = token.split(".")
    if len(parts) < 2:
        return {}
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode(payload.encode("ascii")).decode("utf-8"))
    except (ValueError, UnicodeError):
        return {}
    if type(data) is not dict:
        return {}
    return data


def _auth_claim(token):
    data = _jwt_payload(token)
    auth = data.get("https://api.openai.com/auth")
    if type(auth) is not dict:
        auth = {}
    return data, auth


def account_id_from_access_token(token):
    data, auth = _auth_claim(token)
    account_id = auth.get("chatgpt_account_id") or data.get("chatgpt_account_id")
    if account_id is None:
        orgs = data.get("organizations")
        if type(orgs) is list and orgs and type(orgs[0]) is dict:
            account_id = orgs[0].get("id")
    if account_id is None:
        return ""
    return ext_str("chatgpt_account_id", account_id)


def residency_from_access_token(token):
    _, auth = _auth_claim(token)
    residency = auth.get("chatgpt_data_residency") or auth.get("chatgpt_compute_residency")
    if residency is None:
        return ""
    return ext_str("chatgpt_residency", residency)


def access_token_expiry_ms(token):
    exp = _jwt_payload(token).get("exp")
    if type(exp) not in {int, float} or isinstance(exp, bool):
        return 0
    return int(exp * 1000)


def gpt_credentials_fresh(credentials, *, now_ms=None):
    current = int(time.time() * 1000) if now_ms is None else now_ms
    expires = credentials.expires or access_token_expiry_ms(credentials.access)
    return bool(credentials.access) and (not expires or expires - OPENAI_REFRESH_SKEW_MS > current)


def _openai_http_json(method, url, *, headers=None, body=None, timeout=30.0):
    sent = {"User-Agent": values.user_agent}
    if headers:
        sent.update(headers)
    request = Request(url, data=body, headers=sent, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:
            status = response.status
            raw = response.read().decode("utf-8")
    except HTTPError as exc:
        status = exc.code
        raw = exc.read().decode("utf-8", errors="replace")
    data = None
    if raw:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            data = raw
    if status < 200 or status >= 300:
        detail = ""
        if type(data) is dict:
            detail = ext_str(
                "error",
                data.get("error_description") or data.get("detail") or data.get("error") or "",
                default="",
            )
        elif type(data) is str:
            detail = data[:300]
        raise RuntimeError("OpenAI auth HTTP %s%s" % (status, (": " + detail) if detail else ""))
    return status, data


def _gpt_credentials_from_token(data):
    data = ext_dict("openai token", data)
    access = ext_str("access_token", data.get("access_token"))
    refresh = ext_str("refresh_token", data.get("refresh_token"))
    if not access:
        raise RuntimeError("OpenAI token response is missing access_token")
    expires_in = ext_int("expires_in", data.get("expires_in", 3600), default=3600, allow_none=True) or 3600
    return OAuthCredentials(
        access=access,
        refresh=refresh,
        expires=int(time.time() * 1000) + expires_in * 1000,
        token_endpoint=OPENAI_TOKEN_URL,
        id_token=ext_str("id_token", data.get("id_token")),
        provider="gpt",
    )


def _openai_int(name, value, default):
    if value is None:
        value = default
    if type(value) is str:
        text = value.strip()
        if not text.isdigit():
            raise ExternalError("%s must be int, got str" % name)
        value = int(text)
    value = ext_int(name, value)
    if value <= 0:
        raise ExternalError("%s must be positive" % name)
    return value


def begin_gpt_device_login():
    body = json.dumps({"client_id": OPENAI_CLIENT_ID}).encode("utf-8")
    headers = {"Accept": "application/json", "Content-Type": "application/json", "User-Agent": values.user_agent}
    request = Request(OPENAI_DEVICE_USERCODE_URL, data=body, headers=headers, method="POST")
    response_headers = None
    try:
        with urlopen(request, timeout=30) as response:
            status = response.status
            raw = response.read().decode("utf-8")
            response_headers = response.headers
    except HTTPError as exc:
        status = exc.code
        raw = exc.read().decode("utf-8", errors="replace")
        response_headers = exc.headers
    if status == 429:
        raise DeviceLoginLimited("gpt", _device_retry_after(response_headers))
    if status < 200 or status >= 300:
        raise RuntimeError("OpenAI device login failed (%s)" % status)
    data = json.loads(raw) if raw else {}
    data = ext_dict("openai device usercode", data)
    device_auth_id = ext_str("device_auth_id", data.get("device_auth_id"))
    user_code = ext_str("user_code", data.get("user_code") or data.get("usercode"))
    if not device_auth_id or not user_code:
        raise RuntimeError("OpenAI device login did not return a user code")
    interval = max(_openai_int("interval", data.get("interval"), 5), 3)
    expires_in = _openai_int("expires_in", data.get("expires_in"), 900)
    return GptPendingDeviceLogin(
        device_auth_id=device_auth_id,
        user_code=user_code,
        verification_uri=OPENAI_DEVICE_VERIFY_URL,
        interval=interval,
        expires_in=expires_in,
    )


def poll_gpt_device_code_token(pending, *, sleep=None):
    sleep_fn = time.sleep if sleep is None else sleep
    deadline = time.time() + max(pending.expires_in, 30)
    interval = max(pending.interval, 1)
    body = json.dumps({"device_auth_id": pending.device_auth_id, "user_code": pending.user_code}).encode("utf-8")
    headers = {"Accept": "application/json", "Content-Type": "application/json", "User-Agent": values.user_agent}
    while time.time() < deadline:
        sleep_fn(min(interval, max(0, deadline - time.time())))
        if time.time() >= deadline:
            break
        request = Request(OPENAI_DEVICE_TOKEN_URL, data=body, headers=headers, method="POST")
        response_headers = None
        try:
            with urlopen(request, timeout=30) as response:
                status = response.status
                raw = response.read().decode("utf-8")
                response_headers = response.headers
        except HTTPError as exc:
            status = exc.code
            raw = exc.read().decode("utf-8", errors="replace")
            response_headers = exc.headers
        if status == 429:
            raise DeviceLoginLimited("gpt", _device_retry_after(response_headers))
        if status in {403, 404}:
            continue
        data = json.loads(raw) if raw else {}
        if type(data) is not dict:
            raise ExternalError("openai device poll body must be dict")
        if status < 200 or status >= 300:
            error = ext_str("error", data.get("error") or "", default="")
            if error in {"authorization_pending", "slow_down"}:
                if error == "slow_down":
                    interval += 5
                continue
            raise RuntimeError("OpenAI device login failed (%s)" % status)
        code = ext_str("authorization_code", data.get("authorization_code"))
        verifier = ext_str("code_verifier", data.get("code_verifier"))
        if not code or not verifier:
            raise RuntimeError("OpenAI device login did not return an authorization code")
        form = urlencode({
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": OPENAI_DEVICE_REDIRECT,
            "client_id": OPENAI_CLIENT_ID,
            "code_verifier": verifier,
        }).encode("utf-8")
        _, token = _openai_http_json(
            "POST",
            OPENAI_TOKEN_URL,
            headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
            body=form,
        )
        return _gpt_credentials_from_token(token)
    raise RuntimeError("OpenAI device login timed out")


def ensure_gpt_credentials(credentials):
    if gpt_credentials_fresh(credentials):
        return credentials
    form = urlencode({
        "grant_type": "refresh_token",
        "refresh_token": credentials.refresh,
        "client_id": OPENAI_CLIENT_ID,
    }).encode("utf-8")
    _, data = _openai_http_json(
        "POST",
        credentials.token_endpoint or OPENAI_TOKEN_URL,
        headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
        body=form,
    )
    fresh = _gpt_credentials_from_token(data)
    if not fresh.refresh:
        fresh.refresh = credentials.refresh
    return fresh
