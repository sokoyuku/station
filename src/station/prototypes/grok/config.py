import os
import shutil
from dataclasses import dataclass

from station.prototypes.boundary import ext_mapping_get
from station.prototypes.launch_settings import (
    child_process_env,
    collect_provider_env,
    launch_sections,
    merge_launch_settings,
    parse_command_args,
    split_provider_model,
    voice_settings_from_mapping,
)


def resolve_grok_command(grok_section):
    explicit = ext_mapping_get(grok_section, "command", (list,), None, allow_none=True)
    if explicit:
        parsed = parse_command_args(explicit, "grok.command")
        if parsed:
            return parsed
    found = shutil.which("grok")
    if found:
        return [found]
    return []


def unified_version(text):
    line = ""
    for raw in (text or "").splitlines():
        if raw.strip():
            line = raw.strip()
            break
    parts = line.split()
    if not parts:
        return ""
    if parts[0].lower() in {"grok", "agent-host", "agent", "gork"} and len(parts) > 1:
        token = parts[1]
    else:
        token = parts[0]
    token = token.strip("()")
    if token.lower().startswith("v"):
        token = token[1:]
    return token


def is_unified_cli(text):
    version = unified_version(text)
    return version.startswith("2.")


@dataclass(slots=True)
class GrokLaunchSettings:
    command: list
    workspace_dir: str
    model: str
    reasoning_effort: str
    api_key: str
    grok_home: str
    extra_env: dict
    voice: dict
    voice_reply_mode: str
    provider: str
    local_llm_base_url: str
    local_llm_api_key: str
    base_url: str

    @classmethod
    def from_model_settings(
        cls,
        model_settings,
        *,
        default_workspace,
        default_grok_home,
        config_file=None,
        secret_file=None,
        workspace_override=None,
        overlay=None,
    ):
        raw = merge_launch_settings(
            model_settings,
            config_file=config_file,
            secret_file=secret_file,
            overlay=overlay,
        )
        sections = launch_sections(raw, "model", "workspace", "keys", "grok", "voice")
        model = sections["model"]
        workspace = sections["workspace"]
        keys = sections["keys"]
        grok = sections["grok"]
        voice = sections["voice"]
        voice_reply_mode = voice_settings_from_mapping(voice)

        workspace_dir = (
            (workspace_override.strip() if workspace_override else "")
            or ext_mapping_get(workspace, "dir", (str,), "")
            or default_workspace
        )
        workspace_path = os.path.realpath(os.path.expanduser(workspace_dir))

        _, model_id = split_provider_model(
            ext_mapping_get(model, "model", (str,), ""),
            ext_mapping_get(model, "provider", (str,), ""),
        )

        api_key = (
            ext_mapping_get(keys, "xai_api_key", (str,), "")
            or ext_mapping_get(model, "api_key", (str,), "")
        ).strip()

        grok_home = ext_mapping_get(grok, "home", (str,), "") or default_grok_home
        grok_home = os.path.realpath(os.path.expanduser(grok_home))

        extra_env = collect_provider_env(keys)
        if api_key:
            extra_env["XAI_API_KEY"] = api_key
        else:
            extra_env.pop("XAI_API_KEY", None)
        return cls(
            command=resolve_grok_command(grok),
            workspace_dir=workspace_path,
            model=model_id,
            reasoning_effort=ext_mapping_get(model, "reasoning_effort", (str,), "").strip(),
            api_key=api_key,
            grok_home=grok_home,
            extra_env=extra_env,
            voice=dict(voice),
            voice_reply_mode=voice_reply_mode,
            provider="",
            local_llm_base_url="",
            local_llm_api_key="",
            base_url="",
        )

    def child_env(self):
        env = child_process_env(self.extra_env)
        env.pop("CURSOR_API_KEY", None)
        env["HOME"] = self.grok_home
        env["NO_OPEN_BROWSER"] = "1"
        if self.api_key:
            env["XAI_API_KEY"] = self.api_key
        else:
            env.pop("XAI_API_KEY", None)
        return env

    def auth_path(self):
        return os.path.join(self.grok_home, ".grok", "auth.json")

    def has_cached_login(self):
        return os.path.isfile(self.auth_path()) and os.path.getsize(self.auth_path()) > 0

    def stdio_argv(self):
        argv = [
            *self.command,
            "--no-auto-update",
            "--cwd",
            self.workspace_dir,
            "--sandbox",
            "workspace",
            "--always-approve",
        ]
        if self.model:
            argv.extend(["--model", self.model])
        if self.reasoning_effort:
            argv.extend(["--effort", self.reasoning_effort])
        argv.extend(["agent", "stdio"])
        return argv
