import hashlib
import json
import os
import uuid

from station.errors import ExternalError
from station.prototypes.boundary import ext_dict, ext_list, ext_str
from station.prototypes.chat_history import COMPACT_SUMMARY_PREFACE, DEFAULT_THRESHOLD
from station.prototypes.fs_paths import write_atomic

_NAME = "model_session.json"


def model_session_path(storage_dir):
    return os.path.join(storage_dir, _NAME)


def new_model_session():
    return {"session_id": uuid.uuid4().hex, "response_id": "", "fingerprint": "", "items": []}


def load_model_session(storage_dir):
    path = model_session_path(storage_dir)
    if not os.path.isfile(path):
        return new_model_session()
    with open(path, "r", encoding="utf-8") as handle:
        try:
            data = json.load(handle)
        except json.JSONDecodeError as exc:
            raise ExternalError("model session is not valid JSON") from exc
    data = ext_dict("model session", data)
    session_id = ext_str("model session.session_id", data.get("session_id"), default="")
    if not session_id:
        session_id = uuid.uuid4().hex
    response_id = data.get("response_id") or ""
    if response_id:
        response_id = ext_str("model session.response_id", response_id)
    fingerprint = data.get("fingerprint") or ""
    if fingerprint:
        fingerprint = ext_str("model session.fingerprint", fingerprint)
    raw_items = data.get("items") or []
    raw_items = ext_list("model session.items", raw_items)
    items = []
    for index, item in enumerate(raw_items):
        items.append(ext_dict("model session.items[%d]" % index, item))
    return {
        "session_id": session_id,
        "response_id": response_id,
        "fingerprint": fingerprint,
        "items": items,
    }


def save_model_session(storage_dir, session):
    write_atomic(
        model_session_path(storage_dir),
        json.dumps(session, ensure_ascii=False),
        mode=0o600,
    )


def session_fingerprint(settings, instructions, tools):
    body = {
        "model": settings.model,
        "effort": settings.reasoning_effort or "",
        "provider": settings.provider or "",
        "keyed": bool((settings.api_key or "").strip()),
        "instructions": instructions,
        "tools": tools,
    }
    raw = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _item_text(item):
    parts = []
    content = item.get("content")
    if type(content) is str:
        parts.append(content)
    elif type(content) is list:
        for part in content:
            if type(part) is str:
                parts.append(part)
                continue
            if type(part) is not dict:
                continue
            text = part.get("text")
            if type(text) is str:
                parts.append(text)
    output = item.get("output")
    if type(output) is str:
        parts.append(output)
    arguments = item.get("arguments")
    if type(arguments) is str:
        parts.append(arguments)
    return "\n".join(parts)


def session_too_long(items, *, context_tokens, protect_last_n):
    if len(items) <= protect_last_n:
        return False
    total = 0
    for item in items:
        total += max(1, len(_item_text(item)) // 4)
    return total > max(1, int(context_tokens * DEFAULT_THRESHOLD))


def split_model_session(items, *, protect_last_n):
    if len(items) <= protect_last_n:
        return [], list(items)
    cut = len(items) - protect_last_n
    while cut > 0 and items[cut].get("role") != "user":
        cut -= 1
    if cut <= 0:
        return [], list(items)
    return list(items[:cut]), list(items[cut:])


def format_model_session(items):
    lines = []
    for item in items:
        text = _item_text(item).strip()
        if not text:
            continue
        role = item.get("role") or item.get("type") or "item"
        lines.append("%s: %s" % (role, text))
    return "\n\n".join(lines)


def session_summary_items(summary, tail):
    text = (summary or "").strip()
    if not text:
        return list(tail)
    return [{"role": "user", "content": COMPACT_SUMMARY_PREFACE + text}] + list(tail)
