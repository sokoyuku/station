import json
import sys


def _emit(payload):
    sys.__stdout__.write(json.dumps(payload) + "\n")
    sys.__stdout__.flush()


def _seconds(value, default):
    if type(value) is int and value > 0:
        return value
    if type(value) is str and value.isdigit():
        return int(value)
    return default


def _status(provider):
    from hermes_cli.auth import (
        get_codex_auth_status,
        get_minimax_oauth_auth_status,
        get_nous_auth_status,
        get_xai_oauth_auth_status,
    )
    readers = {
        "nous": get_nous_auth_status,
        "openai-codex": get_codex_auth_status,
        "minimax-oauth": get_minimax_oauth_auth_status,
        "xai-oauth": get_xai_oauth_auth_status,
    }
    reader = readers.get(provider)
    if reader is None:
        raise SystemExit("unsupported Hermes provider %s" % provider)
    state = reader()
    logged_in = False
    if type(state) is dict:
        logged_in = bool(state.get("logged_in"))
    _emit({"logged_in": logged_in})


def _clear(provider):
    from hermes_cli.auth import clear_provider_auth
    clear_provider_auth(provider)
    _emit({"cleared": True})


def _login_nous():
    from hermes_cli.auth import _save_active_provider_state, _update_config_for_provider
    from hermes_cli.auth_nous import _nous_device_code_login

    shown = {"done": False}

    def on_verification(url, code):
        shown["done"] = True
        _emit({
            "user_code": code,
            "verification_uri": url,
            "verification_uri_complete": url,
            "expires_in": 900,
        })

    state = _nous_device_code_login(open_browser=False, on_verification=on_verification)
    if not shown["done"]:
        raise SystemExit("Nous login finished without a device code")
    _save_active_provider_state("nous", state)
    _update_config_for_provider("nous", state["inference_base_url"])
    _emit({"model": ""})


def _login_codex():
    from hermes_cli.auth import _save_codex_tokens, _update_config_for_provider, _utc_now_z
    from hermes_cli.auth_codex import (
        _codex_base_url,
        _codex_exchange_authorization_code,
        _codex_poll_authorization_code,
        _codex_request_device_code,
    )
    from hermes_cli.auth_constants import CODEX_OAUTH_CLIENT_ID

    issuer = "https://auth.openai.com"
    device = _codex_request_device_code(issuer, CODEX_OAUTH_CLIENT_ID)
    _emit({
        "user_code": device["user_code"],
        "verification_uri": "%s/codex/device" % issuer,
        "verification_uri_complete": "",
        "expires_in": _seconds(device.get("expires_in"), 900),
    })
    code = _codex_poll_authorization_code(
        issuer,
        device_auth_id=device["device_auth_id"],
        user_code=device["user_code"],
        poll_interval=device["interval"],
    )
    tokens = _codex_exchange_authorization_code(issuer, CODEX_OAUTH_CLIENT_ID, code)
    saved = {
        "access_token": tokens.get("access_token", ""),
        "refresh_token": tokens.get("refresh_token", ""),
    }
    base_url = _codex_base_url()
    _save_codex_tokens(saved, _utc_now_z())
    _update_config_for_provider("openai-codex", base_url)
    _emit({"model": ""})


def _login_xai():
    import httpx

    from hermes_cli.auth import _update_config_for_provider, unsuppress_credential_source
    from hermes_cli.auth_xai import (
        _save_xai_oauth_tokens,
        _token_pair,
        _xai_oauth_discovery,
        _xai_oauth_inference_base_url,
        _xai_oauth_poll_device_token,
        _xai_oauth_request_device_code,
        _xai_tokens_from_payload,
    )

    discovery = _xai_oauth_discovery(20.0)
    with httpx.Client(timeout=httpx.Timeout(20.0), headers={"Accept": "application/json"}) as client:
        device = _xai_oauth_request_device_code(client)
        interval = int(device["interval"])
        uri = str(device.get("verification_uri_complete") or device["verification_uri"])
        _emit({
            "user_code": str(device["user_code"]),
            "verification_uri": str(device["verification_uri"]),
            "verification_uri_complete": uri,
            "expires_in": _seconds(device.get("expires_in"), 300),
        })
        payload = _xai_oauth_poll_device_token(
            client,
            token_endpoint=discovery["token_endpoint"],
            device_code=str(device["device_code"]),
            expires_in=int(device["expires_in"]),
            poll_interval=interval,
        )
    access_token, refresh_token = _token_pair(payload)
    tokens = _xai_tokens_from_payload(payload, access_token, refresh_token)
    base_url = _xai_oauth_inference_base_url()
    _save_xai_oauth_tokens(tokens, discovery=discovery, last_refresh=None, auth_mode="oauth_device_code")
    unsuppress_credential_source("xai-oauth", "device_code")
    _update_config_for_provider("xai-oauth", base_url)
    _emit({"model": ""})


def _login_minimax():
    import httpx

    from hermes_cli.auth import PROVIDER_REGISTRY, _update_config_for_provider
    from hermes_cli.auth_minimax import (
        _minimax_expiry_fields,
        _minimax_pkce_pair,
        _minimax_poll_token,
        _minimax_request_user_code,
        _minimax_save_auth_state,
    )
    from hermes_cli.auth_constants import MINIMAX_OAUTH_SCOPE

    pconfig = PROVIDER_REGISTRY["minimax-oauth"]
    portal_base_url = pconfig.portal_base_url
    inference_base_url = pconfig.inference_base_url
    verifier, challenge, state = _minimax_pkce_pair()
    with httpx.Client(timeout=httpx.Timeout(15.0), headers={"Accept": "application/json"}, follow_redirects=True) as client:
        code_data = _minimax_request_user_code(
            client,
            portal_base_url=portal_base_url,
            client_id=pconfig.client_id,
            code_challenge=challenge,
            state=state,
        )
        expired = _seconds(code_data.get("expired_in"), 900)
        if expired > 86400:
            expired = 900
        _emit({
            "user_code": str(code_data["user_code"]),
            "verification_uri": str(code_data["verification_uri"]),
            "verification_uri_complete": str(code_data.get("verification_uri_complete") or ""),
            "expires_in": expired,
        })
        interval_raw = code_data.get("interval")
        token_data = _minimax_poll_token(
            client,
            portal_base_url=portal_base_url,
            client_id=pconfig.client_id,
            user_code=str(code_data["user_code"]),
            code_verifier=verifier,
            expired_in=int(code_data["expired_in"]),
            interval_ms=int(interval_raw) if interval_raw is not None else None,
        )
    auth_state = {
        "provider": "minimax-oauth",
        "region": "global",
        "portal_base_url": portal_base_url,
        "inference_base_url": inference_base_url,
        "client_id": pconfig.client_id,
        "scope": MINIMAX_OAUTH_SCOPE,
        "token_type": token_data.get("token_type", "Bearer"),
        "access_token": token_data["access_token"],
        "refresh_token": token_data["refresh_token"],
        "resource_url": token_data.get("resource_url"),
        **_minimax_expiry_fields(token_data["expired_in"]),
    }
    _minimax_save_auth_state(auth_state)
    _update_config_for_provider("minimax-oauth", inference_base_url)
    _emit({"model": ""})


def _login(provider):
    if provider == "nous":
        _login_nous()
        return
    if provider == "openai-codex":
        _login_codex()
        return
    if provider == "xai-oauth":
        _login_xai()
        return
    if provider == "minimax-oauth":
        _login_minimax()
        return
    raise SystemExit("unsupported Hermes provider %s" % provider)


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: provider_auth.py status|clear|login <provider>")
    command = sys.argv[1]
    provider = sys.argv[2]
    sys.stdout = sys.stderr
    if command == "status":
        _status(provider)
        return
    if command == "clear":
        _clear(provider)
        return
    if command == "login":
        _login(provider)
        return
    raise SystemExit("unknown Hermes auth command %s" % command)


if __name__ == "__main__":
    main()
