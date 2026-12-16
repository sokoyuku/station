import json
import os

from station import logger
from station.prototypes.fs_paths import write_atomic
from station.runtime import values

TRANSCRIPT_FLAG_NAME = "transcript.json"


def transcript_flag_path(storage_dir):
    return os.path.join(storage_dir, TRANSCRIPT_FLAG_NAME)


def load_transcript_enabled(storage_dir):
    path = transcript_flag_path(storage_dir)
    if not os.path.isfile(path):
        return False
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = f.read()
    except OSError as exc:
        logger.info("transcript flag unreadable path=%s error=%s", path, exc)
        return False
    if not raw.strip():
        return False
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        logger.info("transcript flag unreadable path=%s error=%s", path, exc)
        return False
    if not isinstance(data, dict):
        return False
    return data.get("enabled") is True


def save_transcript_enabled(storage_dir, enabled):
    write_atomic(
        transcript_flag_path(storage_dir),
        json.dumps({"enabled": bool(enabled)}) + "\n",
    )


def turn_reply_to(value):
    if value is None:
        return ""
    text = str(value).strip()
    if not text or text.startswith("callback:"):
        return ""
    return text


def transcript_body(value, limit=None):
    if limit is None:
        limit = values.transcript_chars
    if value is None:
        return ""
    if type(value) is str:
        text = value.strip()
    else:
        try:
            text = json.dumps(value, ensure_ascii=False, default=str)
        except TypeError:
            text = str(value)
        text = text.strip()
    if not text:
        return ""
    if len(text) <= limit:
        return text
    return text[:limit].rstrip() + "..."


def transcript_code(value, limit=None):
    if type(value) is str:
        stripped = value.strip()
        if stripped[:1] in "{[":
            try:
                value = json.loads(stripped)
            except json.JSONDecodeError:
                return transcript_body(stripped, limit)
        else:
            return transcript_body(stripped, limit)
    if value is None:
        return ""
    try:
        text = json.dumps(value, ensure_ascii=False, indent=2, default=str)
    except TypeError:
        text = str(value)
    return transcript_body(text, limit)


def activity_text(label, body="", *, code=False):
    lines = ["> **%s**" % (label or "note").strip()]
    body = (body or "").strip()
    if not body:
        return lines[0]
    if code:
        safe = body.replace("```", "'''")
        return "%s\n```\n%s\n```" % (lines[0], safe)
    for line in body.splitlines():
        lines.append("> %s" % line if line else "> \u200b")
    return "\n".join(lines)


def _absorb_thinking(current, text):
    if not isinstance(text, str) or not text:
        return current
    if not current:
        return text
    if text.startswith(current):
        return text
    if current.startswith(text):
        return current
    if current.endswith((" ", "\n")) or text.startswith((" ", "\n", ".", ",", "!", "?", ";", ":", "'", '"', ")", "]")):
        return current + text
    if current[-1].isalnum() and text[0].isalnum():
        return current + " " + text
    return current + text


class TurnTranscript:
    def __init__(self, proto, *, chat_id, acct_id, platform="", chat_type=""):
        self._proto = proto
        self._chat_id = chat_id or ""
        self._acct_id = acct_id or ""
        self._platform = platform or ""
        self._chat_type = chat_type or ""
        self.enabled = load_transcript_enabled(proto.storage_dir)
        self._seen = set()
        self._thinking = ""
        self._replaced = {}

    def note_thinking(self, text):
        if not self.enabled or not isinstance(text, str) or not text:
            return
        self._thinking = _absorb_thinking(self._thinking, text)

    def replace_thinking(self, key, text):
        if not self.enabled or not key:
            return
        body = text if type(text) is str else ""
        if not body.strip():
            return
        self._replaced[key] = body

    async def flush_thinking(self):
        body_src = ""
        for text in self._replaced.values():
            body_src = _absorb_thinking(body_src, text)
        self._replaced = {}
        body_src = _absorb_thinking(body_src, self._thinking)
        self._thinking = ""
        body = transcript_body(body_src)
        if not body:
            return
        key = ("thinking", body)
        if key in self._seen:
            return
        self._seen.add(key)
        await self._send(activity_text("Thinking", body))

    async def thinking(self, text):
        self.note_thinking(text)

    async def tool_call(self, name, detail="", call_id=""):
        if not self.enabled:
            return
        await self.flush_thinking()
        name = str(name or "tool").strip() or "tool"
        call_id = "" if call_id is None else str(call_id).strip()
        detail = transcript_code(detail)
        key = ("call", call_id) if call_id else ("call", name, detail)
        if key in self._seen:
            return
        self._seen.add(key)
        await self._send(activity_text(name, detail, code=bool(detail)))

    async def tool_result(self, name, detail="", call_id="", error=False):
        if not self.enabled:
            return
        name = str(name or "tool").strip() or "tool"
        call_id = "" if call_id is None else str(call_id).strip()
        if call_id and ("call", call_id) not in self._seen:
            await self.tool_call(name, "", call_id=call_id)
        detail = transcript_code(detail)
        key = ("result", call_id) if call_id else ("result", name, detail)
        if key in self._seen:
            return
        self._seen.add(key)
        label = "%s error" % name if error else "%s result" % name
        await self._send(activity_text(label, detail, code=bool(detail)))

    async def _send(self, text):
        if not self._chat_id or not self._acct_id or not text:
            return
        try:
            await self._proto.send_outbound(
                text=text,
                chat_id=self._chat_id,
                acct_id=self._acct_id,
                platform=self._platform,
                chat_type=self._chat_type,
            )
        except Exception as exc:
            logger.error(
                "transcript send failed model_id=%s acct_id=%s chat_id=%s error=%s",
                getattr(self._proto, "model_id", ""),
                self._acct_id,
                self._chat_id,
                exc,
            )
