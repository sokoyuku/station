import asyncio

from station import logger
from station.timeouts import long_io_timeout_s, wait
from station.prototypes.device_auth import PrototypeDeviceAuth, copy_span, delay_login_burst, format_device_login_start

from station.errors import ExternalError

from . import auth_store
from .oauth import (
    DeviceLoginLimited,
    OAuthCredentials,
    begin_device_login,
    begin_gpt_device_login,
    ensure_fresh_credentials,
    ensure_gpt_credentials,
    poll_device_code_token,
    poll_gpt_device_code_token,
)


def key_provider(key):
    value = (key or "").strip()
    if value.startswith("sk-"):
        return "gpt"
    if value.startswith("xai-") or value.startswith("crsr_"):
        return "grok"
    raise ExternalError("Unrecognized API key. Grok keys start with xai- or crsr_. OpenAI keys start with sk-.")


def login_provider(name):
    choice = (name or "").strip().lower()
    if choice in {"grok", "xai"}:
        return "grok"
    if choice in {"gpt", "openai", "chatgpt"}:
        return "gpt"
    return ""


class GrokAuthFlow(PrototypeDeviceAuth):
    def _resolve_api_key(self, settings):
        if settings.api_key:
            return settings.api_key
        return ""

    async def _resolve_access_token(self, *, acct_id, settings):
        api_key = self._resolve_api_key(settings)
        if api_key:
            return api_key
        creds = await self._load_oauth_credentials(acct_id=acct_id, settings=settings)
        if creds is None:
            return ""
        auth_store.save_credentials(self.storage_dir, acct_id, creds)
        return creds.access

    def _copy_credentials(self, creds, provider):
        return OAuthCredentials(
            access=creds.access,
            refresh=creds.refresh,
            expires=creds.expires,
            token_endpoint=creds.token_endpoint,
            id_token=creds.id_token,
            token_type=creds.token_type,
            provider=provider,
        )

    def _login_choices(self):
        return "\n".join([
            "Sign in with one account. That removes the other sign-in and any API key.",
            copy_span("/login grok"),
            copy_span("/login gpt"),
            "Or send %s. A key starting with xai- or crsr_ is Grok. A key starting with sk- is OpenAI." % copy_span("/key"),
        ])

    def _align_model(self, provider, *, oauth):
        return None

    async def _load_oauth_credentials(self, *, acct_id, settings):
        creds = auth_store.load_credentials(self.storage_dir, acct_id)
        if creds is None and settings.reuse_grok_cli_auth:
            creds = auth_store.load_grok_cli_credentials()
            if creds is not None:
                auth_store.save_credentials(self.storage_dir, acct_id, creds)
        if creds is None and settings.reuse_codex_cli_auth:
            imported = auth_store.load_codex_cli_credentials()
            if imported is not None:
                creds = self._copy_credentials(imported, "gpt")
                auth_store.save_credentials(self.storage_dir, acct_id, creds)
        if creds is None:
            return None
        try:
            if creds.provider == "gpt":
                fresh = await wait(
                    asyncio.to_thread(ensure_gpt_credentials, creds),
                    long_io_timeout_s(),
                    "gpt oauth refresh",
                )
                stored = self._copy_credentials(fresh, "gpt")
            else:
                stored = await wait(
                    asyncio.to_thread(ensure_fresh_credentials, creds),
                    long_io_timeout_s(),
                    "grok oauth refresh",
                )
                stored = self._copy_credentials(stored, "grok")
        except (OSError, RuntimeError, TypeError, ValueError) as e:
            logger.error("OAuth refresh failed acct_id=%s provider=%s error=%s", acct_id, creds.provider, e)
            raise
        auth_store.save_credentials(self.storage_dir, acct_id, stored)
        return stored

    async def _start_login(self, *, acct_id, chat_id="", reply_to=None, platform="", chat_type="", provider="grok"):
        gpt = provider == "gpt"

        async def begin():
            try:
                if gpt:
                    return await wait(asyncio.to_thread(begin_gpt_device_login), long_io_timeout_s(), "gpt device login")
                return await wait(asyncio.to_thread(begin_device_login), long_io_timeout_s(), "grok device login")
            except DeviceLoginLimited as exc:
                await delay_login_burst(exc.key, exc.seconds)
                raise RuntimeError("device login rate limited")

        async def poll(pending):
            try:
                if gpt:
                    return await asyncio.to_thread(poll_gpt_device_code_token, pending)
                return await wait(
                    asyncio.to_thread(poll_device_code_token, pending),
                    long_io_timeout_s(),
                    "grok device poll",
                )
            except DeviceLoginLimited as exc:
                await delay_login_burst(exc.key, exc.seconds)
                raise RuntimeError("device login rate limited")

        async def on_success(creds):
            stored = self._copy_credentials(creds, "gpt" if gpt else "grok")
            auth_store.save_credentials(self.storage_dir, acct_id, stored)
            self._align_model(stored.provider, oauth=True)
            if chat_id:
                title = "ChatGPT" if gpt else "Grok"
                await self.send_outbound(
                    text="Signed in to %s. Send a message to get a completion." % title,
                    chat_id=chat_id,
                    acct_id=acct_id,
                    reply_to=reply_to,
                    platform=platform,
                    chat_type=chat_type)

        def start_message(pending):
            if gpt:
                return format_device_login_start(
                    title="Sign in to ChatGPT:",
                    verification_uri=pending.verification_uri,
                    user_code=pending.user_code,
                    verification_uri_complete="",
                    commands="/help · /login grok · /login gpt · /logout · /usage · /settings · /key",
                )
            return format_device_login_start(
                title="Sign in to Grok (xAI device login):",
                verification_uri=pending.verification_uri,
                user_code=pending.user_code,
                verification_uri_complete=pending.verification_uri_complete,
                commands="/help · /login grok · /login gpt · /logout · /usage · /image · /video · /settings · /key",
            )

        return await self._run_device_auth(
            acct_id=acct_id,
            chat_id=chat_id,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type,
            name="ChatGPT" if gpt else "Grok",
            begin=begin,
            poll=poll,
            on_success=on_success,
            start_message=start_message,
            burst_key="gpt" if gpt else "grok",
        )

    async def _handle_auth_command(self, *, cmd, chat_id, acct_id, reply_to=None, platform="", chat_type=""):
        if cmd == "/logout":
            auth_store.delete_credentials(self.storage_dir, acct_id)
            await self._cancel_device_auth(acct_id=acct_id)
            await self.send_outbound(
                text="Signed out for this account.",
                chat_id=chat_id,
                acct_id=acct_id,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type)
            return
        reply = await self._start_login(
            acct_id=acct_id,
            chat_id=chat_id,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type,
        )
        await self.send_outbound(
            text=reply,
            chat_id=chat_id,
            acct_id=acct_id,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type)
