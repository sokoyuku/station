import asyncio
import base64
import json
import mimetypes
import os
import re

from station import logger
from station.prototypes.gateway_process import gateway_subprocess_kwargs
from station.prototypes.jsonrpc_process import JsonLineRpcProcess
from station.timeouts import long_io_timeout_s, turn_timeout_s, wait

from .config import is_unified_cli

_URL_RE = re.compile(r"https://[^\s]+")
_LABELED_CODE_RE = re.compile(r"(?i)(?:user[- ]?code|code)\s*[:=]\s*([A-Za-z0-9-]{4,})")
_HYPHEN_CODE_RE = re.compile(r"\b[A-Z0-9]{4,8}-[A-Z0-9]{4,8}\b")
_METHOD_NOT_FOUND = -32601

AUTH_HINT = "Run /login, or send an xai- API key with /key."


class GrokRpcError(RuntimeError):
    def __init__(self, message, code=None):
        super().__init__(message)
        self.code = code


class GrokAuthRequired(GrokRpcError):
    pass


def parse_device_login(text):
    url = ""
    found = _URL_RE.search(text or "")
    if found:
        url = found.group(0).rstrip(").,]>\"'")
    code = ""
    labeled = _LABELED_CODE_RE.search(text or "")
    if labeled:
        code = labeled.group(1).strip()
    if not code:
        hyphen = _HYPHEN_CODE_RE.search(text or "")
        if hyphen:
            code = hyphen.group(0)
    return url, code


def auth_method_id(methods, *, has_api_key):
    names = []
    for method in methods or []:
        if isinstance(method, str):
            method_id = method
        elif isinstance(method, dict):
            method_id = method.get("id") or ""
        else:
            method_id = getattr(method, "id", "") or ""
        if isinstance(method_id, str) and method_id:
            names.append(method_id)
    if has_api_key and "xai.api_key" in names:
        return "xai.api_key"
    if "cached_token" in names:
        return "cached_token"
    return ""


def prompt_blocks(*, text, image_paths):
    blocks = []
    body = (text or "").strip()
    if body:
        blocks.append({"type": "text", "text": body})
    for path in image_paths or []:
        mime = mimetypes.guess_type(path)[0] or "application/octet-stream"
        with open(path, "rb") as handle:
            data = base64.standard_b64encode(handle.read()).decode("ascii")
        blocks.append({"type": "image", "data": data, "mimeType": mime})
    if not blocks:
        blocks.append({"type": "text", "text": "The user sent image attachment(s). Please inspect them."})
    elif not body and image_paths:
        blocks.insert(0, {"type": "text", "text": "The user sent image attachment(s). Please inspect them."})
    return blocks


def permission_outcome(options):
    chosen = ""
    for option in options or []:
        if not isinstance(option, dict):
            continue
        kind = (option.get("kind") or "").strip()
        option_id = option.get("optionId") or ""
        if not isinstance(option_id, str) or not option_id:
            continue
        if kind == "allow_once":
            return {"outcome": "selected", "optionId": option_id}
        if kind.startswith("allow") and not chosen:
            chosen = option_id
    if chosen:
        return {"outcome": "selected", "optionId": chosen}
    return {"outcome": "cancelled"}


def stop_reply(result, text):
    body = (text or "").strip()
    reason = ""
    if isinstance(result, dict):
        raw = result.get("stopReason")
        if isinstance(raw, str):
            reason = raw.strip()
    if body:
        return body
    if not reason or reason == "end_turn":
        return "Grok turn finished."
    return "Grok run %s." % reason


def parse_model_list(text):
    models, _default_model = parse_model_catalog(text)
    return models


def parse_model_catalog(text):
    models = []
    default_model = ""
    raw = (text or "").strip()
    if not raw:
        return models, default_model
    if raw.startswith("[") or raw.startswith("{"):
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            data = None
        if isinstance(data, dict):
            data = data.get("models") or data.get("data") or []
        if isinstance(data, list):
            for item in data:
                if isinstance(item, str) and item.strip():
                    models.append(item.strip())
                elif isinstance(item, dict):
                    model_id = item.get("id") or item.get("name") or ""
                    if isinstance(model_id, str) and model_id.strip():
                        models.append(model_id.strip())
            if models:
                return models, default_model
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        lower = line.lower()
        if lower.startswith("default model:"):
            default_model = line.split(":", 1)[1].strip()
            continue
        if lower.startswith("you ") or lower.startswith("available"):
            continue
        body = line
        if body[:1] in "-*":
            body = body[1:].strip()
        token = body.split()[0].strip(",|") if body else ""
        if token.lower() in {"model", "models", "id", "name"}:
            continue
        if token and token not in models:
            models.append(token)
    if default_model and default_model not in models and default_model.lower() != "default":
        models.insert(0, default_model)
    return models, default_model


def _write_private_config(home):
    config_dir = os.path.join(home, ".grok")
    os.makedirs(config_dir, exist_ok=True)
    path = os.path.join(config_dir, "config.toml")
    if os.path.exists(path):
        return
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(
            "\n".join([
                "[cli]",
                "auto_update = false",
                "",
                "[sandbox]",
                'profile = "workspace"',
                "",
                "[ui]",
                'permission_mode = "always-approve"',
                "",
            ])
        )


class GrokGateway(JsonLineRpcProcess):
    def __init__(self, settings):
        super().__init__(request_id_prefix="grok", stop_error="Grok bridge stopped")
        self.settings = settings
        self.authenticated = False
        self._update_handler = None

    async def start(self):
        if not self.settings.command:
            raise RuntimeError("grok is required on PATH, or set grok.command. Install the unified CLI (version 2.*).")
        os.makedirs(self.settings.grok_home, exist_ok=True)
        await self._require_unified_cli()
        os.makedirs(self.settings.workspace_dir, exist_ok=True)
        _write_private_config(self.settings.grok_home)
        self.proc = await asyncio.create_subprocess_exec(
            *self.settings.stdio_argv(),
            cwd=self.settings.workspace_dir,
            env=self.settings.child_env(),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            **gateway_subprocess_kwargs(),
        )
        self._stdout_task = asyncio.create_task(self._pump_stdout(label="grok", on_frame=self._on_frame))
        self._stderr_task = asyncio.create_task(self._read_stderr_lines(label="grok"))
        init = await self.request(
            "initialize",
            {
                "protocolVersion": 1,
                "clientCapabilities": {},
            },
            timeout_s=long_io_timeout_s(),
        )
        methods = []
        if isinstance(init, dict):
            methods = init.get("authMethods") or []
        method_id = auth_method_id(methods, has_api_key=bool(self.settings.api_key))
        if not method_id:
            self.authenticated = False
            return self
        try:
            await self.request(
                "authenticate",
                {"methodId": method_id, "_meta": {"headless": True}},
                timeout_s=long_io_timeout_s(),
            )
        except GrokRpcError as exc:
            logger.error("Grok authenticate failed error=%s", exc)
            self.authenticated = False
            return self
        self.authenticated = True
        return self

    async def close(self):
        await super().close()

    async def request(self, method, params, *, timeout_s=None):
        result = await self._request_future(
            {"jsonrpc": "2.0", "method": method, "params": params},
            timeout_s=timeout_s,
        )
        if isinstance(result, dict) and result.get("error"):
            raise GrokRpcError(str(result.get("error")))
        return result

    async def open_session(self, session_id, cwd):
        self._require_auth()
        if session_id:
            try:
                loaded = await self.request(
                    "session/load",
                    {"sessionId": session_id, "cwd": cwd, "mcpServers": []},
                )
                if isinstance(loaded, dict) and loaded.get("sessionId"):
                    return loaded["sessionId"]
                return session_id
            except GrokRpcError as exc:
                logger.info("Grok session/load failed session_id=%s error=%s", session_id, exc)
        created = await self.request(
            "session/new",
            {"cwd": cwd, "mcpServers": []},
        )
        if not isinstance(created, dict) or not created.get("sessionId"):
            raise GrokRpcError("session/new did not return sessionId")
        return created["sessionId"]

    async def prompt(self, session_id, blocks, on_update):
        self._require_auth()
        self._update_handler = on_update
        try:
            return await self.request(
                "session/prompt",
                {"sessionId": session_id, "prompt": blocks},
                timeout_s=turn_timeout_s(),
            )
        finally:
            self._update_handler = None

    async def cancel(self, session_id):
        if not session_id or self.proc is None:
            return
        await self._write_line({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {"sessionId": session_id},
        })

    def _require_auth(self):
        if self.authenticated:
            return
        raise GrokAuthRequired(AUTH_HINT)

    async def _require_unified_cli(self):
        proc = await asyncio.create_subprocess_exec(
            *self.settings.command,
            "--version",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.settings.child_env(),
        )
        stdout, stderr = await wait(proc.communicate(), long_io_timeout_s(), "grok version")
        text = (stdout or b"").decode("utf-8", "replace")
        if proc.returncode != 0 or not is_unified_cli(text):
            detail = (stderr or b"").decode("utf-8", "replace").strip() or text.strip()
            raise RuntimeError("unified grok CLI 2.* is required, got %r (%s)" % (text.strip(), detail))

    async def _on_frame(self, frame):
        if not isinstance(frame, dict):
            return
        method = frame.get("method")
        if method:
            if "id" in frame:
                await self._respond_agent_request(frame)
            else:
                await self._on_notification(frame)
            return
        if "id" not in frame:
            return
        error = frame.get("error")
        if error:
            if isinstance(error, dict):
                message = error.get("message") or json.dumps(error)
                code = error.get("code")
            else:
                message = str(error)
                code = None
            self._resolve_pending(frame["id"], error=GrokRpcError(message, code))
            return
        self._resolve_pending(frame["id"], result=frame.get("result"))

    async def _on_notification(self, frame):
        if frame.get("method") != "session/update":
            return
        handler = self._update_handler
        if handler is None:
            return
        params = frame.get("params") or {}
        update = params.get("update") if isinstance(params, dict) else None
        if isinstance(update, dict):
            await handler(update)

    async def _respond_agent_request(self, frame):
        method = frame.get("method")
        params = frame.get("params") if isinstance(frame.get("params"), dict) else {}
        if method == "session/request_permission":
            result = {"outcome": permission_outcome(params.get("options"))}
        else:
            await self._write_line({
                "jsonrpc": "2.0",
                "id": frame["id"],
                "error": {"code": _METHOD_NOT_FOUND, "message": "unsupported %s" % method},
            })
            return
        await self._write_line({"jsonrpc": "2.0", "id": frame["id"], "result": result})


async def list_grok_models(settings):
    proc = await asyncio.create_subprocess_exec(
        *settings.command,
        "--no-auto-update",
        "models",
        cwd=settings.workspace_dir,
        env=settings.child_env(),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await wait(proc.communicate(), long_io_timeout_s(), "grok models")
    if proc.returncode != 0:
        detail = (stderr or stdout or b"").decode("utf-8", "replace").strip()
        raise RuntimeError(detail or "grok models failed")
    return parse_model_catalog((stdout or b"").decode("utf-8", "replace"))


def parse_grok_about(text):
    fields = {}
    for line in (text or "").splitlines():
        parts = re.split(r"\s{2,}", line.strip(), maxsplit=1)
        if len(parts) != 2:
            continue
        label, value = parts[0].strip(), parts[1].strip()
        if label and value:
            fields[label] = value
    return fields


async def grok_about(settings):
    proc = await asyncio.create_subprocess_exec(
        *settings.command,
        "--no-auto-update",
        "about",
        cwd=settings.workspace_dir,
        env=settings.child_env(),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await wait(proc.communicate(), long_io_timeout_s(), "grok about")
    text = (stdout or b"").decode("utf-8", "replace")
    if proc.returncode != 0:
        detail = (stderr or stdout or b"").decode("utf-8", "replace").strip()
        raise RuntimeError(detail or "grok about failed")
    return text


async def run_grok_login(settings, on_text):
    proc = await asyncio.create_subprocess_exec(
        *settings.command,
        "--no-auto-update",
        "login",
        "--device-auth",
        cwd=settings.workspace_dir,
        env=settings.child_env(),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    chunks = []

    async def read_stream(stream):
        while True:
            line = await stream.readline()
            if not line:
                return
            text = line.decode("utf-8", "replace")
            chunks.append(text)
            await on_text("".join(chunks))

    await asyncio.gather(read_stream(proc.stdout), read_stream(proc.stderr))
    code = await proc.wait()
    return code, "".join(chunks)


async def run_grok_logout(settings):
    env = settings.child_env()
    env.pop("XAI_API_KEY", None)
    proc = await asyncio.create_subprocess_exec(
        *settings.command,
        "--no-auto-update",
        "logout",
        cwd=settings.workspace_dir,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    await wait(proc.communicate(), long_io_timeout_s(), "grok logout")
    return proc.returncode
