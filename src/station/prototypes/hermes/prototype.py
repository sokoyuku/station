import json
import os
from pathlib import Path

from station import logger
from station.config.config import merge_nested
from station.errors import ExternalError
from station.prototypes.chat_history import load_session_id
from station.prototypes.copyfmt import copy_value
from station.prototypes.effort import effort_saved_text, effort_status_text, effort_usage, match_effort
from station.prototypes.gateway_lifecycle import PrototypeGateway
from station.prototypes.model_config import PrototypeModelConfig, load_overlay
from station.prototypes.prototype import Prototype

from .auth_flow import HermesAuthFlow
from .config import HermesLaunchSettings, hermes_home_path
from .gateway_client import HermesGatewayProcess
from .worker import HermesWorker

HERMES_EFFORTS = ("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra")


def _hermes_thinking_flag(settings):
    effort = (settings.reasoning_effort or "").strip().lower()
    if not effort:
        return None
    if effort == "none":
        return False
    return True


class HermesPrototype(PrototypeModelConfig, HermesAuthFlow, HermesWorker, PrototypeGateway, Prototype):
    def __init__(self, app, prototype_id, model_id, model_settings=None, *, config_file=None, secret_file=None):
        super().__init__(
            app,
            prototype_id,
            model_id,
            model_settings=model_settings,
            config_file=config_file,
            secret_file=secret_file,
        )
        self._init_gateway_lifecycle()
        self._init_bridge_worker(worker_name="hermes-worker")
        self._init_auth_flow()
        self._hermes_home = None

    def _gateway_label(self):
        return "Hermes"

    def _clear_gateway_state(self):
        self._hermes_home = None

    def _build_settings(self):
        return HermesLaunchSettings.from_model_settings(
            self.model_settings,
            default_workspace=self.storage_dir,
            config_file=self.config_file,
            secret_file=self.secret_file,
            overlay=load_overlay(self.storage_dir),
        )

    def _config_api_key_path(self):
        settings = self._launch_settings()
        if settings.uses_local_llm():
            return "local_llm.api_key"
        provider = (settings.provider or "").strip().lower()
        mapping = {
            "openrouter": "keys.openrouter_api_key",
            "openai": "keys.openai_api_key",
            "anthropic": "keys.anthropic_api_key",
            "groq": "keys.groq_api_key",
            "xai": "keys.xai_api_key",
            "xai-oauth": "keys.xai_api_key",
            "mistral": "keys.mistral_api_key",
            "google": "keys.google_api_key",
            "gemini": "keys.gemini_api_key",
        }
        return mapping.get(provider, "keys.openai_api_key")

    def _config_accepts_key_message(self, settings):
        if settings.uses_local_llm():
            return False
        return not self._has_cloud_api_key(settings)

    def _workspace_root(self):
        return os.path.expanduser(self._launch_settings().workspace_dir)

    async def _start_gateway_locked(self):
        settings = self._build_settings()
        Path(settings.workspace_dir).expanduser().mkdir(parents=True, exist_ok=True)
        if not settings.hermes_root.exists():
            raise FileNotFoundError("Hermes root not found: %s" % settings.hermes_root)
        hermes_home = hermes_home_path(self.storage_dir)
        await self._prepare_hermes_home(hermes_home=hermes_home, settings=settings)
        self._write_hermes_config(hermes_home=hermes_home, settings=settings)
        if settings.uses_local_llm():
            logger.info(
                "Hermes local llm config written path=%s base_url=%s model=%s provider=%s",
                hermes_home / "config.yaml",
                settings.local_llm_base_url,
                settings.model,
                settings.gateway_provider(),
            )

        gateway = HermesGatewayProcess(settings=settings, hermes_home=hermes_home)
        await gateway.start()
        self._settings = settings
        self._hermes_home = hermes_home
        logger.info(
            "Hermes gateway started model_id=%s provider=%s model=%s workspace=%s",
            self.model_id,
            settings.gateway_provider(),
            settings.model,
            settings.workspace_dir,
        )
        return gateway

    async def _prepare_hermes_home(self, *, hermes_home, settings):
        return

    def _hermes_config_payload(self, settings):
        hermes_approvals = settings.approvals_mode or "off"
        if hermes_approvals == "always":
            hermes_approvals = "off"
        config = {
            "approvals": {"mode": hermes_approvals},
            "terminal": {"cwd": settings.workspace_dir},
            "compression": {
                "enabled": True,
                "threshold": 0.50,
                "protect_last_n": 20,
                "in_place": True,
            },
        }
        model_cfg = {}
        provider = settings.gateway_provider()
        model_name = settings.model
        if provider:
            model_cfg["provider"] = provider
        if model_name:
            model_cfg["default"] = model_name
        if settings.uses_local_llm():
            if settings.local_llm_base_url:
                model_cfg["base_url"] = settings.local_llm_base_url
            if settings.local_llm_api_key:
                model_cfg["api_key"] = settings.local_llm_api_key
            model_cfg["context_length"] = max(settings.local_llm_context_window or 0, 65536)
            if settings.local_llm_max_output:
                model_cfg["max_tokens"] = settings.local_llm_max_output
            if settings.reasoning_effort:
                model_cfg["reasoning_effort"] = settings.reasoning_effort
            config["auxiliary"] = {"title_generation": {"enabled": False}}
            if settings.local_llm_base_url:
                provider = {
                    "name": settings.gateway_provider(),
                    "base_url": settings.local_llm_base_url,
                    "api_key": settings.local_llm_api_key or "local",
                    "model": model_name,
                }
                thinking = _hermes_thinking_flag(settings)
                if thinking is not None:
                    provider["extra_body"] = {"chat_template_kwargs": {"enable_thinking": thinking}}
                config["custom_providers"] = [provider]
        if model_cfg:
            config["model"] = model_cfg
        return merge_nested(config, settings.config_overrides)

    def _write_hermes_config(self, *, hermes_home, settings):
        hermes_home.mkdir(parents=True, exist_ok=True)
        (hermes_home / "config.yaml").write_text(
            json.dumps(self._hermes_config_payload(settings), indent=2),
            encoding="utf-8",
        )

    def _effort_supported(self):
        return True

    def _settings_extra_lines(self):
        lines = list(super()._settings_extra_lines())
        lines.append("Thinking effort: %s" % copy_value(self._hermes_effort_current() or "(provider default)"))
        return lines

    def _hermes_effort_current(self):
        settings = self._build_settings()
        if settings.reasoning_effort:
            return settings.reasoning_effort
        return ""

    async def _effort_status(self, *, chat_id, acct_id):
        return effort_status_text(self._hermes_effort_current() or "(provider default)", HERMES_EFFORTS)

    async def _effort_apply(self, level, *, chat_id, acct_id):
        chosen = match_effort(level, HERMES_EFFORTS)
        if not chosen:
            raise ExternalError(effort_usage(HERMES_EFFORTS))
        level = chosen
        previous = self._build_settings()
        self._remember_overlay("model.reasoning_effort", level)
        nxt = self._build_settings()
        thinking_changed = previous.uses_local_llm() and _hermes_thinking_flag(previous) is not _hermes_thinking_flag(nxt)
        if thinking_changed and self._gateway is not None:
            await self._restart_gateway()
        await self._push_hermes_effort(level, chat_id=chat_id, acct_id=acct_id)
        return effort_saved_text(level)

    async def _push_hermes_effort(self, level, *, chat_id, acct_id):
        gateway = self._gateway
        if gateway is None:
            return
        settings = self._build_settings()
        self._settings = settings
        gateway.settings = settings
        if settings.uses_local_llm() and self._hermes_home is not None:
            self._write_hermes_config(hermes_home=self._hermes_home, settings=settings)
        session_id = load_session_id(self.storage_dir, acct_id, chat_id)
        if not session_id:
            return
        resumed = await gateway.session_resume(session_id)
        target = resumed or session_id
        await gateway.request("config.set", {"key": "reasoning", "value": level, "session_id": target})

    def _kind_help_commands(self):
        return [
            ("/login", "Sign in"),
            ("/logout", "Sign out"),
        ]

    async def _handle_kind_command(self, *, cmd, args, chat_id, acct_id, reply_to, model_settings, platform="", chat_type=""):
        if cmd == "/start":
            await self._ensure_provider_auth(
                acct_id=acct_id,
                chat_id=chat_id,
                text="",
                reply_to=reply_to,
                platform=platform,
                chat_type=chat_type,
            )
            return True
        if cmd not in {"/login", "/logout"}:
            return False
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

    async def _handle_inbound_context(self, ctx):
        if not await self._ensure_provider_auth(
            acct_id=ctx.acct_id,
            chat_id=ctx.chat_id,
            text=ctx.text,
            reply_to=ctx.reply_to,
            platform=ctx.platform,
            chat_type=ctx.chat_type,
        ):
            return

        remaining, transcript, had_audio = await self._prepare_voice_input(attachments=ctx.attachments)
        combined_text = self._combine_user_text(text=ctx.text, transcript_text=transcript)
        reply_with_voice = self._should_send_voice_reply(incoming_had_audio=had_audio)

        if not combined_text and not remaining:
            if had_audio:
                await self.send_outbound(
                    text="Hermes could not transcribe the audio message. Check the STT provider or send a clearer recording.",
                    chat_id=ctx.chat_id,
                    acct_id=ctx.acct_id,
                    platform=ctx.platform,
                    chat_type=ctx.chat_type)
            return

        await self._enqueue_message(
            raw_text=ctx.text,
            combined_text=combined_text,
            attachments=remaining,
            reply_with_voice=reply_with_voice,
            chat_id=ctx.chat_id,
            acct_id=ctx.acct_id,
            platform=ctx.platform,
            chat_type=ctx.chat_type,
            message_id=ctx.reply_to,
            user_id=ctx.user_id,
        )
