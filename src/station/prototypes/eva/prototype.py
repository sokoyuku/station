from dataclasses import replace

from station.errors import ExternalError
from station.prototypes.attachments import find_audio_attachment, find_image_attachment
from station.prototypes.copyfmt import copy_span, copy_value
from station.prototypes.boundary import validate_inbound_message_fields
from station.prototypes.chat_history import history_sender, note_chat_opened, persisted_attachment_records
from station.prototypes.effort import effort_saved_text, effort_status_text, effort_usage, match_effort
from station.prototypes.model_config import PrototypeModelConfig, load_overlay, overlay_drop, overlay_get, save_overlay
from station.prototypes.prototype import Prototype
from station.timeouts import BoundedLock

from . import auth_store
from station.prototypes.eva.provider_limit import bind_provider_account, reset_provider_account

from .auth_flow import GrokAuthFlow, key_provider, login_provider
from .config import GrokLaunchSettings
from .hermes_supervisor import GrokHermesSupervisor
from .mention import group_starts_turn, inbound_history_text
from .turn import GrokTurn
from .voice_bridge import GrokVoiceBridge

GPT_API_MODELS = (
    "gpt-6.2-sol",
    "gpt-6.2-astra",
    "gpt-6.1-sol",
    "gpt-6.1-sol-pro",
    "gpt-6-sol",
    "gpt-6-sol-pro",
    "gpt-6-luna",
    "gpt-6-luna-pro",
    "gpt-5.6-sol",
    "gpt-5.6-sol-pro",
    "gpt-5.6-terra",
    "gpt-5.6-terra-pro",
    "gpt-5.6-luna",
    "gpt-5.6-luna-pro",
    "gpt-5.5",
    "gpt-5.5-pro",
    "gpt-5.4",
    "gpt-5.4-mini",
    "gpt-5.4-nano",
    "gpt-5-mini",
    "gpt-5.3-codex",
    "gpt-4.1",
    "gpt-4o",
    "gpt-4o-mini",
)
GPT_CODEX_MODELS = (
    "gpt-6-sol",
    "gpt-6-luna",
    "gpt-5.6-sol",
    "gpt-5.6-terra",
    "gpt-5.6-luna",
)
GROK_EFFORTS = ("low", "medium", "high", "xhigh")
GROK_CHAT_MODELS = (
    "grok-4.7",
    "grok-4.6",
    "grok-composer-2.5-fast",
    "grok-build-0.1",
    "grok-4.5",
    "grok-4.3",
    "grok-4.20-0309-reasoning",
    "grok-4.20-0309-non-reasoning",
    "grok-4.20-multi-agent-0309",
)


class EvaPrototype(GrokHermesSupervisor, PrototypeModelConfig, GrokAuthFlow, GrokVoiceBridge, GrokTurn, Prototype):
    def __init__(self, app, prototype_id, model_id, model_settings=None, *, config_file=None, secret_file=None):
        super().__init__(
            app,
            prototype_id,
            model_id,
            model_settings=model_settings,
            config_file=config_file,
            secret_file=secret_file,
        )
        self._turn_active = False
        self._turn_scheduled = False
        self._init_device_auth()
        self._realtime_by_call = {}
        self._realtime_by_chat = {}
        self._realtime_guard = BoundedLock(where="grok realtime")

    def _build_settings(self, model_settings=None):
        raw = self.model_settings if model_settings is None else model_settings
        return GrokLaunchSettings.from_model_settings(
            raw,
            config_file=self.config_file,
            secret_file=self.secret_file,
            overlay=load_overlay(self.storage_dir),
        )

    def _config_api_key_path(self):
        return "model.api_key"

    def _config_base_url_path(self):
        return "model.base_url"

    def _config_accepts_key_message(self, settings):
        return not settings.api_key

    def _config_saved_reply(self, label, *, secret=False):
        text = super()._config_saved_reply(label, secret=secret)
        if label == "API key":
            return text + "\nSign-in was cleared. %s or %s replaces this key." % (
                copy_span("/login grok"),
                copy_span("/login gpt"),
            )
        return text

    def _active_provider(self, settings, acct_id):
        if settings.api_key:
            return key_provider(settings.api_key)
        creds = auth_store.load_credentials(self.storage_dir, acct_id) if acct_id else None
        if creds is None:
            return "grok"
        return creds.provider

    def _allowed_models(self, provider, *, oauth):
        if provider != "gpt":
            return GROK_CHAT_MODELS
        if oauth:
            return GPT_CODEX_MODELS
        return GPT_API_MODELS

    def _default_model(self, provider):
        if provider == "gpt":
            return "gpt-6-sol"
        return "grok-4.7"

    def _provider_settings(self, settings, acct_id):
        if self._active_provider(settings, acct_id) != "gpt":
            if settings.provider == "gpt":
                return replace(settings, provider="")
            return settings
        allowed = self._allowed_models("gpt", oauth=not settings.api_key)
        model = settings.model if settings.model in allowed else self._default_model("gpt")
        return replace(
            settings,
            provider="gpt",
            model=model,
            base_url="https://api.openai.com/v1",
            image_model="gpt-image-1",
            video_model="sora-2",
            realtime_model="gpt-realtime",
        )

    def _align_model(self, provider, *, oauth):
        settings = self._build_settings()
        allowed = self._allowed_models(provider, oauth=oauth)
        if settings.model in allowed:
            return
        self._remember_overlay(self._config_model_path(), self._default_model(provider))

    def _model_list_text(self, current, allowed):
        lines = [
            "Model: %s" % copy_value(current),
            "Set one with %s <name>:" % copy_span("/model"),
        ]
        for name in allowed:
            shown = copy_span(name)
            if name == current:
                lines.append("%s · current" % shown)
            else:
                lines.append(shown)
        return "\n".join(lines)

    def _drop_api_key(self):
        overlay = self._config_overlay()
        current = overlay_get(overlay, self._config_api_key_path())
        if str(current or "").strip():
            overlay_drop(overlay, self._config_api_key_path())
            save_overlay(self.storage_dir, overlay)
            self._settings = None
            return True
        return False

    async def _consume_or_request_secret(self, ctx):
        try:
            return await super()._consume_or_request_secret(ctx)
        except ExternalError as exc:
            await self.send_outbound(
                text=str(exc),
                chat_id=ctx.chat_id,
                acct_id=ctx.acct_id,
                reply_to=ctx.reply_to,
                platform=ctx.platform,
                chat_type=ctx.chat_type,
            )
            return True

    async def _put_overlay_value(self, path, value):
        provider = ""
        if path == self._config_api_key_path() and str(value or "").strip():
            provider = key_provider(value)
        await super()._put_overlay_value(path, value)
        if provider:
            auth_store.delete_all_credentials(self.storage_dir)
            await self._cancel_device_auth()
            self._align_model(provider, oauth=False)

    async def _handle_model_config_command(
        self,
        *,
        cmd,
        args,
        chat_id,
        acct_id,
        reply_to,
        model_settings,
        platform="",
        chat_type="",
    ):
        if cmd == "/key":
            value = (args or "").strip()
            if not value:
                return await super()._handle_model_config_command(
                    cmd=cmd,
                    args=args,
                    chat_id=chat_id,
                    acct_id=acct_id,
                    reply_to=reply_to,
                    model_settings=model_settings,
                    platform=platform,
                    chat_type=chat_type,
                )
            try:
                provider = key_provider(value)
            except ExternalError as exc:
                await self.send_outbound(
                    text=str(exc),
                    chat_id=chat_id,
                    acct_id=acct_id,
                    reply_to=reply_to,
                    platform=platform,
                    chat_type=chat_type,
                )
                return True
            await self._put_overlay_value(self._config_api_key_path(), value)
            name = "an OpenAI" if provider == "gpt" else "a Grok"
            await self.send_outbound(
                text=self._config_saved_reply("API key", secret=True) + "\nDetected %s key." % name,
                chat_id=chat_id,
                acct_id=acct_id,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
            return True
        if cmd != "/model":
            return await super()._handle_model_config_command(
                cmd=cmd,
                args=args,
                chat_id=chat_id,
                acct_id=acct_id,
                reply_to=reply_to,
                model_settings=model_settings,
                platform=platform,
                chat_type=chat_type,
            )
        settings = self._build_settings(model_settings)
        provider = self._active_provider(settings, acct_id)
        allowed = self._allowed_models(provider, oauth=provider == "gpt" and not settings.api_key)
        value = (args or "").strip()
        current = settings.model or ""
        if not value:
            text = self._model_list_text(current, allowed)
        elif value not in allowed:
            text = "Unknown model %s.\n%s" % (value, self._model_list_text(current, allowed))
        else:
            await self._put_overlay_value(self._config_model_path(), value)
            text = self._config_saved_reply("Model %s" % value) + "\n" + self._model_list_text(value, allowed)
        await self.send_outbound(
            text=text,
            chat_id=chat_id,
            acct_id=acct_id,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type,
        )
        return True

    async def _handle_auth_command(self, *, cmd, args="", chat_id, acct_id, reply_to=None, platform="", chat_type=""):
        if cmd == "/logout":
            await super()._handle_auth_command(
                cmd=cmd,
                chat_id=chat_id,
                acct_id=acct_id,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
            return
        provider = login_provider(args)
        if not provider:
            await self.send_outbound(
                text=self._login_choices() if not (args or "").strip() else "Use %s or %s." % (
                    copy_span("/login grok"),
                    copy_span("/login gpt"),
                ),
                chat_id=chat_id,
                acct_id=acct_id,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
            return
        if self._drop_api_key():
            other = "ChatGPT" if provider == "gpt" else "Grok"
            await self.send_outbound(
                text="API key removed. %s sign-in replaces it. %s sets a key again and signs out." % (
                    other,
                    copy_span("/key"),
                ),
                chat_id=chat_id,
                acct_id=acct_id,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
        reply = await self._start_login(
            acct_id=acct_id,
            chat_id=chat_id,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type,
            provider=provider,
        )
        await self.send_outbound(
            text=reply,
            chat_id=chat_id,
            acct_id=acct_id,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type,
        )

    def _note_arrived_chat(self, data, chat_id, acct_id):
        if not acct_id or not chat_id:
            return
        fields = validate_inbound_message_fields(data)
        note_chat_opened(
            self.storage_dir,
            acct_id,
            chat_id,
            platform=fields["platform"],
            chat_type=fields["chat_type"],
            user_id=fields["user_id"],
            sender=fields["sender"],
        )

    async def _handle_command_impl(self, data, model_id, model_settings, chat_id=None, acct_id=None, request_id=None):
        self._note_arrived_chat(data, chat_id, acct_id)
        token = bind_provider_account(acct_id)
        try:
            return await super()._handle_command_impl(
                data,
                model_id,
                model_settings,
                chat_id=chat_id,
                acct_id=acct_id,
                request_id=request_id,
            )
        finally:
            reset_provider_account(token)

    async def _handle_message_impl(self, data, model_id, model_settings, chat_id=None, acct_id=None, request_id=None):
        self._note_arrived_chat(data, chat_id, acct_id)
        token = bind_provider_account(acct_id)
        try:
            return await super()._handle_message_impl(
                data,
                model_id,
                model_settings,
                chat_id=chat_id,
                acct_id=acct_id,
                request_id=request_id,
            )
        finally:
            reset_provider_account(token)

    def _effort_supported(self):
        return True

    def _grok_effort_current(self):
        return self._build_settings().reasoning_effort or "high"

    def _settings_extra_lines(self):
        lines = list(super()._settings_extra_lines())
        lines.append("Thinking effort: %s" % copy_value(self._grok_effort_current()))
        return lines

    async def _effort_status(self, *, chat_id, acct_id):
        return effort_status_text(self._grok_effort_current(), GROK_EFFORTS)

    async def _effort_apply(self, level, *, chat_id, acct_id):
        chosen = match_effort(level, GROK_EFFORTS)
        if not chosen:
            raise ExternalError(effort_usage(GROK_EFFORTS))
        level = chosen
        self._remember_overlay("model.reasoning_effort", level)
        return effort_saved_text(level)

    def _kind_help_commands(self):
        return [
            ("/login grok", "Sign in to Grok"),
            ("/login gpt", "Sign in to ChatGPT"),
            ("/logout", "Sign out"),
            ("/usage", "Show Grok usage"),
            ("/image", "Generate an image"),
            ("/video", "Generate a video"),
        ]

    async def _handle_kind_command(self, *, cmd, args, chat_id, acct_id, reply_to, model_settings, platform="", chat_type=""):
        if cmd == "/start":
            return True
        if cmd not in {"/login", "/logout", "/image", "/video", "/usage"}:
            return False
        if cmd in {"/login", "/logout"}:
            await self._handle_auth_command(
                cmd=cmd,
                args=args,
                chat_id=chat_id,
                acct_id=acct_id,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
            return True
        settings = self._build_settings(model_settings)
        if cmd == "/usage":
            await self._handle_usage_command(
                chat_id=chat_id,
                acct_id=acct_id,
                settings=settings,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
            return True
        if cmd == "/video":
            await self._handle_generate_video_command(
                prompt=args.strip(),
                chat_id=chat_id,
                acct_id=acct_id,
                settings=settings,
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
            return True
        await self._handle_generate_command(
            prompt=args.strip(),
            chat_id=chat_id,
            acct_id=acct_id,
            settings=settings,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type,
        )
        return True

    async def _feed_live_text(self, ctx):
        text = (ctx.text or "").strip()
        if not text:
            return
        state = await self._active_realtime_for_chat(ctx.chat_id)
        if state is None:
            return
        await state.session.send_text(text)

    async def _handle_inbound_setup(self, ctx):
        if not group_starts_turn(ctx):
            return False
        return await super()._handle_inbound_setup(ctx)

    async def _handle_inbound_context(self, ctx):
        photo_attachment = find_image_attachment(ctx.attachments)
        voice_attachment = find_audio_attachment(ctx.attachments)
        attachment_records = persisted_attachment_records(ctx.attachments)
        history_text = inbound_history_text(
            ctx.text,
            attachments=attachment_records,
            photo=photo_attachment is not None,
            audio=voice_attachment is not None,
        )
        starts_turn = group_starts_turn(ctx)
        if history_text:
            async with self._queue_lock():
                self._append_user_turn(
                    acct_id=ctx.acct_id,
                    chat_id=ctx.chat_id,
                    user_text=history_text,
                    attachments=attachment_records,
                    sender=history_sender(ctx.user_id, ctx.sender),
                    platform=ctx.platform,
                    chat_type=ctx.chat_type,
                    unread=True,
                    starts_turn=starts_turn,
                )
        if not starts_turn:
            await self._feed_live_text(ctx)
            return
        await self._run_chat_turn(
            chat_id=ctx.chat_id,
            acct_id=ctx.acct_id,
            settings=self._build_settings(ctx.model_settings),
            text=ctx.text,
            photo_attachment=photo_attachment,
            voice_attachment=voice_attachment,
            reply_to=ctx.reply_to,
            platform=ctx.platform,
            chat_type=ctx.chat_type,
            user_id=ctx.user_id,
            sender=ctx.sender,
            user_recorded=bool(history_text),
            attachment_records=attachment_records,
            from_queue=True,
        )
