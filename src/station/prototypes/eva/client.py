import asyncio
import base64
import contextvars
import json
import time
import uuid
from urllib.parse import urlparse

import aiohttp

from station import logger
from station.runtime import values
from station.client.retry import client_connector, client_session
from station.errors import ExternalError
from station.prototypes.boundary import ext_dict, ext_float, ext_list, ext_str
from station.prototypes.copyfmt import copy_span
from station.prototypes.chat_history import prefix_content
from station.prototypes.cli_tools import redact_tool_text
from station.prototypes.eva.oauth import account_id_from_access_token, residency_from_access_token
from station.prototypes.eva.provider_limit import (
    begin_provider_call,
    end_provider_call,
    provider_limit_message,
)
from station.prototypes.eva.tools import (
    GPT_RESPONSE_TOOLS,
    SERVER_SIDE_CALL_TYPES,
    function_tool_names,
    parse_response_function_calls,
    response_tools,
    turn_instructions,
)

OPENAI_API_URL = "https://api.openai.com/v1"
CODEX_USAGE_URL = "https://chatgpt.com/backend-api/wham/usage"
CODEX_ORIGINATOR = "station"
OPENAI_VOICES = {"alloy", "ash", "ballad", "coral", "echo", "sage", "shimmer", "verse", "marin", "cedar"}
OPENAI_STT_MODEL = "gpt-4o-mini-transcribe"
OPENAI_TTS_MODEL = "gpt-4o-mini-tts"

PROVIDER_RETRY_TEXT = "The model provider had a network error. Retrying."
PROVIDER_STOP_TEXT = "The model provider network error could not be fixed. Stopping."
grok_round_deadline = contextvars.ContextVar("grok_round_deadline", default=None)
SUMMARY_CHARS = 2000
ANSWER_NUDGE = (
    "You executed tool calls but did not write a reply. "
    "Use the tool results above and answer now in a normal assistant message with no tool calls."
)
FINISH_STOP = "stop"
FINISH_TOOL_CALLS = "tool_calls"
FINISH_FUNCTION_CALL = "function_call"
FINISH_LENGTH = "length"
FINISH_CONTENT_FILTER = "content_filter"
FINISH_TOOL_REASONS = frozenset({FINISH_TOOL_CALLS, FINISH_FUNCTION_CALL})

def _extract_message_content_text(content):
    if type(content) is str:
        return content.strip()
    content = ext_list("message content", content)
    parts = []
    for item in content:
        item = ext_dict("message content item", item)
        if item.get("type") in ("text", "output_text"):
            text = item.get("text")
            if text is None:
                continue
            text = ext_str("message content text", text)
            if text.strip():
                parts.append(text.strip())
    return "\n".join(parts).strip()

def _format_request_error(exc):
    parts = [type(exc).__name__]
    msg = str(exc).strip()
    if msg:
        parts.append(msg)
    cause = exc.__cause__ or exc.__context__
    if cause is not None and cause is not exc:
        parts.append("cause=%s: %s" % (type(cause).__name__, cause))
    return " | ".join(parts)

def _is_provider_network_error(exc):
    return isinstance(
        exc,
        (
            aiohttp.ServerTimeoutError,
            aiohttp.ClientConnectorError,
            aiohttp.ClientConnectorSSLError,
            aiohttp.ServerDisconnectedError,
            aiohttp.ClientOSError,
            asyncio.TimeoutError,
            ConnectionResetError,
            ConnectionError,
            TimeoutError,
        ),
    )


def _is_retryable_transport_error(exc):
    if isinstance(exc, aiohttp.ServerTimeoutError) and not isinstance(exc, aiohttp.ConnectionTimeoutError):
        return False
    return isinstance(
        exc,
        (
            aiohttp.ClientConnectorError,
            aiohttp.ClientConnectorSSLError,
            aiohttp.ServerDisconnectedError,
            aiohttp.ClientOSError,
            asyncio.TimeoutError,
            ConnectionResetError,
            ConnectionError,
            TimeoutError,
        ),
    )

def _auth_headers(token, *, content_type="application/json"):
    headers = {
        "Authorization": "Bearer %s" % token,
        "Accept": "application/json",
    }
    if content_type:
        headers["Content-Type"] = content_type
    return headers

def _loopback_host(host):
    text = (host or "").strip().lower().strip("[]")
    return text in {"127.0.0.1", "localhost", "::1"} or text.startswith("127.")

def _trust_env_for_url(url):
    return not _loopback_host(urlparse(url).hostname)

async def _open_session(session, timeout, *, url=""):
    trust_env = True if not url else _trust_env_for_url(url)
    if session is not None and not session.closed and trust_env:
        return session, False
    active = client_session(
        timeout=timeout,
        trust_env=trust_env,
        request_retry=False,
        connector=client_connector(ssl=True, force_close=True, limit=8),
    )
    return active, True

async def _read_json_body(resp):
    raw = await resp.text()
    content_type = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
    if not raw or "json" not in content_type:
        return None, raw
    return json.loads(raw), raw

def _error_message(data, raw, resp):
    def _fallback():
        if raw is not None:
            text = ext_str("error raw body", raw, strip=False).strip()
            if text:
                return text
        reason = resp.reason
        if reason is None:
            return "Request failed"
        text = ext_str("response reason", reason, strip=False).strip()
        return text if text else "Request failed"

    if data is None:
        return _fallback()
    data = ext_dict("error response body", data)
    err = data.get("error")
    if err is None:
        return _fallback()
    if type(err) is dict:
        msg = err.get("message")
        if msg is None:
            msg = err.get("code")
        if msg is None:
            msg = err.get("error")
        if msg is None:
            return _fallback()
        return ext_str("error message", msg, strip=False).strip()
    if type(err) is str:
        return err.strip()
    raise ExternalError("error must be dict or str")

async def complete_chat(
    *,
    session,
    settings,
    access_token,
    user_text="",
    user_content=None,
    history=None,
    sender=None,
    tools=None,
    run_tool=None,
    on_image=None,
    unread_notice=None,
    on_provider=None,
    on_transcript=None,
    max_attempts=4,
    session_id="",
    prior_items=None,
    prior_response_id="",
    capture=None,
):
    token = access_token or settings.api_key
    if not token:
        return "Grok not configured (missing OAuth access token or api_key)."

    content = user_text if user_content is None else user_content
    if type(content) is str:
        content = content.strip()
        if not content:
            return "Grok request failed: empty prompt."
    elif type(content) is list:
        if not content:
            return "Grok request failed: empty prompt."
    else:
        raise ExternalError("user_content must be str or list")

    messages = []
    system_parts = []
    if tools is not None:
        system_parts.append(turn_instructions(tools))
    if settings.system_prompt:
        system_parts.append(settings.system_prompt)
    if system_parts:
        messages.append({"role": "system", "content": "\n\n".join(system_parts)})
    if history:
        history = ext_list("chat history", history)
        for index, item in enumerate(history):
            item = ext_dict("chat history[%d]" % index, item)
            role = ext_str("chat history[%d].role" % index, item.get("role"))
            if role not in {"user", "assistant"}:
                raise ExternalError("chat history[%d].role must be user or assistant" % index)
            text = item.get("content")
            if type(text) is str:
                text = text.strip()
                if not text:
                    raise ExternalError("chat history[%d].content must be non-empty" % index)
            elif type(text) is list:
                if not text:
                    raise ExternalError("chat history[%d].content must be non-empty" % index)
            else:
                raise ExternalError("chat history[%d].content must be str or list" % index)
            item_sender = item.get("sender")
            if item_sender is not None:
                item_sender = ext_dict("chat history[%d].sender" % index, item_sender)
            messages.append({"role": role, "content": prefix_content(text, item_sender)})
    messages.append({"role": "user", "content": prefix_content(content, sender)})

    if _gpt_provider(settings) or (tools is not None and run_tool is not None):
        server_tools = None
        call_tools = tools
        call_run = run_tool
        if _gpt_provider(settings) and (tools is None or run_tool is None):
            server_tools = []
            call_tools = []
            call_run = None
        return await _complete_responses(
            session=session,
            settings=settings,
            token=token,
            messages=messages,
            tools=call_tools,
            run_tool=call_run,
            on_image=on_image,
            unread_notice=unread_notice,
            on_provider=on_provider,
            on_transcript=on_transcript,
            max_attempts=max_attempts,
            server_tools=server_tools,
            session_id=session_id,
            prior_items=prior_items,
            prior_response_id=prior_response_id,
            capture=capture,
        )

    url = "%s/chat/completions" % settings.base_url.rstrip("/")
    headers = _auth_headers(token)
    timeout = aiohttp.ClientTimeout(total=300, connect=20, sock_connect=20, sock_read=240)
    payload = {
        "model": settings.model,
        "messages": messages,
    }
    if settings.temperature is not None:
        payload["temperature"] = settings.temperature
    if settings.max_tokens is not None:
        payload["max_tokens"] = settings.max_tokens
    _apply_grok_effort(payload, settings, responses=False)
    if tools is not None:
        payload["tools"] = tools
    message, finish_reason, failed = await _post_chat_message(
        session=session,
        url=url,
        headers=headers,
        payload=payload,
        timeout=timeout,
        max_attempts=max_attempts,
    )
    if failed:
        return failed
    logger.info("Grok completion finish_reason=%s", finish_reason)
    blocked = _finish_reason_failure(finish_reason)
    if finish_reason in FINISH_TOOL_REASONS:
        return "Grok request failed: model requested tools but none were provided."
    if blocked:
        logger.error("Grok completion rejected finish_reason=%s", finish_reason)
        return blocked
    text = _message_text(message)
    if text:
        return text
    return "Grok returned no content."


def openai_voice(name):
    voice = (name or "").strip().lower()
    if voice in OPENAI_VOICES:
        return voice
    return "marin"


def _gpt_provider(settings):
    return getattr(settings, "provider", "") == "gpt"


def _gpt_codex(settings):
    return _gpt_provider(settings) and not (settings.api_key or "").strip()


def _responses_endpoint(settings):
    if _gpt_codex(settings):
        return "https://chatgpt.com/backend-api/codex/responses"
    return "%s/responses" % settings.base_url.rstrip("/")


def _codex_headers(access_token, *, session_id=""):
    headers = {
        "Authorization": "Bearer %s" % access_token,
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": values.user_agent,
        "originator": CODEX_ORIGINATOR,
    }
    account_id = account_id_from_access_token(access_token)
    if account_id:
        headers["ChatGPT-Account-ID"] = account_id
    residency = residency_from_access_token(access_token)
    if residency:
        headers["x-openai-internal-codex-residency"] = residency
    if session_id:
        headers["session_id"] = session_id
        headers["session-id"] = session_id
    return headers


def _responses_headers(settings, token, session_id=""):
    if _gpt_codex(settings):
        return _codex_headers(token, session_id=session_id)
    headers = _auth_headers(token)
    if session_id and not _gpt_provider(settings):
        headers["x-grok-conv-id"] = session_id
    return headers


def _gpt_image_size(aspect):
    value = (aspect or "").strip()
    if value in {"9:16", "2:3", "3:4"}:
        return "1024x1536"
    if value in {"16:9", "3:2", "4:3"}:
        return "1536x1024"
    return "1024x1024"


def _gpt_video_size(aspect):
    if (aspect or "").strip() in {"9:16", "2:3", "3:4"}:
        return "720x1280"
    return "1280x720"


def _gpt_video_seconds(value):
    duration = _clamp_video_duration(value)
    if duration <= 4:
        return "4"
    if duration <= 8:
        return "8"
    return "12"


def _response_from_sse(raw):
    completed = None
    output_items = []
    text_parts = []
    for block in raw.replace("\r\n", "\n").split("\n\n"):
        data_lines = []
        for line in block.split("\n"):
            if line.startswith("data:"):
                data_lines.append(line[5:].strip())
        data = "\n".join(data_lines)
        if not data or data == "[DONE]":
            continue
        try:
            event = json.loads(data)
        except json.JSONDecodeError:
            continue
        if type(event) is not dict:
            continue
        kind = event.get("type")
        if kind in {"response.completed", "response.done"}:
            response = event.get("response")
            if type(response) is dict:
                completed = response
            continue
        if kind == "error":
            err = event.get("error")
            if type(err) is not dict:
                err = {"message": err if type(err) is str else "responses stream failed"}
            return {"status": "failed", "error": err, "output": []}
        if kind == "response.output_item.done":
            item = event.get("item")
            if type(item) is dict:
                output_items.append(item)
            continue
        if kind == "response.output_text.delta":
            delta = event.get("delta")
            if type(delta) is str:
                text_parts.append(delta)
    if completed is not None:
        return completed
    if text_parts:
        output_items.append({
            "type": "message",
            "content": [{"type": "output_text", "text": "".join(text_parts)}],
        })
    if output_items:
        return {"id": "", "status": "completed", "output": output_items}
    raise ExternalError("responses stream had no completed response")


def _followup_payload(*, settings, tools, sampling, instructions, conversation, response_id, new_input, stateless):
    payload = {"model": settings.model, "tools": tools}
    payload.update(sampling)
    if not tools:
        payload.pop("tools", None)
    elif _gpt_provider(settings):
        payload["parallel_tool_calls"] = True
    if stateless:
        payload["input"] = conversation
        payload["store"] = False
        payload["stream"] = True
        if instructions:
            payload["instructions"] = instructions
        return payload
    payload["previous_response_id"] = response_id
    payload["input"] = new_input
    payload["store"] = True
    return payload


def _extend_conversation(conversation, output, new_input):
    for item in output:
        if type(item) is dict:
            conversation.append(item)
    for item in new_input:
        conversation.append(item)


def _stored_response_rejected(failed):
    text = failed or ""
    return text.startswith("Grok request failed: 400") or text.startswith("Grok request failed: 404")


def _session_items(items):
    saved = []
    for item in items:
        if type(item) is not dict:
            continue
        if item.get("type") == "image_generation_call":
            copied = dict(item)
            copied.pop("result", None)
            saved.append(copied)
            continue
        content = item.get("content")
        if type(content) is not list:
            saved.append(item)
            continue
        kept = []
        for part in content:
            if type(part) is not dict:
                kept.append(part)
                continue
            if part.get("type") in {"input_image", "image_url"}:
                continue
            url = part.get("image_url")
            if type(url) is dict:
                url = url.get("url")
            if type(url) is str and url.startswith("data:"):
                continue
            kept.append(part)
        copied = dict(item)
        if kept:
            copied["content"] = kept
        else:
            copied["content"] = "Attachment file_id was sent in that turn. File bytes are not kept in the session."
        saved.append(copied)
    return saved


def _gpt_rejects_reasoning(model):
    name = (model or "").strip().lower()
    return name.startswith("gpt-4") or name.startswith("gpt-3.5") or name.startswith("chatgpt-")


def _apply_grok_effort(payload, settings, *, responses):
    effort = (settings.reasoning_effort or "").strip()
    if not effort:
        return
    if _gpt_provider(settings) and _gpt_rejects_reasoning(settings.model):
        return
    if responses:
        payload["reasoning"] = {"effort": effort}
        return
    payload["reasoning_effort"] = effort


def _response_sampling(settings):
    payload = {}
    if not _gpt_provider(settings):
        if settings.temperature is not None:
            payload["temperature"] = settings.temperature
        if settings.max_tokens is not None:
            payload["max_output_tokens"] = settings.max_tokens
    _apply_grok_effort(payload, settings, responses=True)
    return payload


def _responses_input(messages):
    instructions = []
    items = []
    for index, message in enumerate(messages):
        message = ext_dict("responses message[%d]" % index, message)
        role = ext_str("responses message[%d].role" % index, message.get("role"))
        content = message.get("content")
        if role == "system":
            if type(content) is str and content.strip():
                instructions.append(content.strip())
            continue
        if role not in {"user", "assistant"}:
            raise ExternalError("responses message[%d].role must be user or assistant" % index)
        items.append({"role": role, "content": _responses_content(content, role)})
    return "\n\n".join(instructions), items


def _responses_content(content, role):
    if content is None:
        return ""
    if type(content) is str:
        return content
    content = ext_list("message content", content)
    parts = []
    text_type = "input_text" if role == "user" else "output_text"
    for item in content:
        item = ext_dict("message content item", item)
        kind = item.get("type")
        if kind in {"text", "input_text", "output_text"}:
            text = item.get("text")
            if text is None:
                continue
            text = ext_str("message content text", text)
            if text:
                parts.append({"type": text_type, "text": text})
            continue
        if kind in {"image_url", "input_image"}:
            url = _responses_image_url(item)
            if url:
                parts.append({"type": "input_image", "image_url": url})
            continue
        raise ExternalError("unsupported message content type")
    return parts


def _responses_image_url(item):
    if item.get("type") == "input_image":
        url = item.get("image_url")
        if type(url) is str:
            return url.strip()
        return ""
    image_url = item.get("image_url")
    image_url = ext_dict("image_url", image_url)
    return ext_str("image_url.url", image_url.get("url"))


def _response_text(data):
    output = data.get("output")
    if output is None:
        return ""
    output = ext_list("response output", output)
    parts = []
    for index, item in enumerate(output):
        item = ext_dict("response output[%d]" % index, item)
        if item.get("type") != "message":
            continue
        content = item.get("content")
        if content is None:
            continue
        text = _extract_message_content_text(content)
        if text:
            parts.append(text)
    return "\n".join(parts).strip()


def _response_status(data):
    raw = data.get("status")
    if raw is None:
        return ""
    return ext_str("response status", raw).strip().lower()


def _response_failure(data):
    status = _response_status(data)
    err = data.get("error")
    if status == "failed" or (err not in (None, "") and status not in {"completed", "incomplete"}):
        if type(err) is dict:
            msg = err.get("message")
            if msg is None:
                msg = err.get("code")
            if msg is None:
                msg = "response failed"
            msg = ext_str("response error", msg, strip=False).strip() or "response failed"
        elif type(err) is str and err.strip():
            msg = err.strip()
        else:
            msg = "response failed"
        return "Grok request failed: %s" % msg
    if status == "incomplete":
        reason = ""
        details = data.get("incomplete_details")
        if type(details) is dict and details.get("reason") is not None:
            reason = ext_str("incomplete_details.reason", details.get("reason")).strip().lower()
        if reason in {"max_output_tokens", "length"}:
            return "Grok request failed: reply truncated (max_tokens)."
        if reason == "content_filter":
            return "Grok request failed: content filtered."
    if status not in {"completed", "incomplete", "in_progress", ""}:
        return "Grok request failed: unexpected status %s." % status
    return ""


def _clip_tool_summary(outputs):
    chunks = []
    for item in outputs or []:
        if type(item) is not dict or item.get("type") != "function_call_output":
            continue
        text = item.get("output")
        if type(text) is not str or not text.strip():
            continue
        cleaned = redact_tool_text(text).strip()
        if cleaned:
            chunks.append(cleaned)
    if not chunks:
        return ""
    body = "\n\n".join(chunks)
    if len(body) > SUMMARY_CHARS:
        return body[:SUMMARY_CHARS].rstrip() + "..."
    return body


def _unsummarized_tool_reply(outputs):
    summary = _clip_tool_summary(outputs)
    if summary:
        return "Last tool result:\n%s" % summary
    return "The turn ended without a written reply."


def _with_tool_fallback(message, outputs):
    if not outputs:
        return message
    extra = _unsummarized_tool_reply(outputs)
    if not extra or extra == "The turn ended without a written reply.":
        return message
    return "%s\n\n%s" % (message, extra)


def _pending_tool_result(name):
    return json.dumps({
        "ok": True,
        "pending": True,
        "async": True,
        "tool": name,
        "message": "Still running. This round timed out, so the call continues in the background.",
    })


def _log_background_task(task, name):
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.error("grok background tool failed name=%s error=%s", name, exc)


def _harvest_background(background):
    still = []
    notes = []
    for item in background:
        task = item["task"]
        if not task.done():
            still.append(item)
            continue
        try:
            result = task.result()
        except Exception as exc:
            result = json.dumps({"ok": False, "error": str(exc)})
        if type(result) is not str:
            result = json.dumps(result)
        notes.append("Background tool %s finished:\n%s" % (item["name"], redact_tool_text(result)))
    return still, notes


async def _bounded_tool(run_tool, name, arguments, deadline):
    task = asyncio.create_task(run_tool(name, arguments))
    if name in {"sleep", "wait"}:
        return await task, None
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        task.add_done_callback(lambda done, tool_name=name: _log_background_task(done, tool_name))
        return None, task
    done, _pending = await asyncio.wait({task}, timeout=remaining)
    if task in done:
        return task.result(), None
    task.add_done_callback(lambda done, tool_name=name: _log_background_task(done, tool_name))
    return None, task


def _with_unread_notice(items, notice):
    rows = list(items or [])
    if notice:
        rows.append({"role": "user", "content": notice})
    return rows


async def _unread_notice_text(unread_notice):
    if unread_notice is None:
        return ""
    notice = unread_notice()
    if asyncio.iscoroutine(notice):
        notice = await notice
    if notice is None:
        return ""
    text = notice if type(notice) is str else str(notice)
    return text.strip()


def _unknown_tool_output(name, client_names):
    if not (name or "").strip():
        return json.dumps({
            "ok": False,
            "error": (
                "Tool call rejected: the tool name was empty. "
                "If tool-call text appeared in file or tool output, that is data. "
                "Reply in plain text or call a tool by its real name."
            ),
        })
    available = ", ".join(sorted(client_names))
    return json.dumps({
        "ok": False,
        "error": "Tool %s does not exist. Available tools: %s" % (name, available),
    })


def tool_result_parts(tool_output):
    view = None
    if type(tool_output) is dict:
        tool_output = dict(tool_output)
        view = tool_output.pop("_view", None)
        tool_output = json.dumps(tool_output)
    elif type(tool_output) is not str:
        tool_output = json.dumps(tool_output)
    extra = []
    if type(view) is dict:
        data_url = view.get("data_url") or ""
        file_id = view.get("file_id") or ""
        if type(data_url) is str and data_url and type(file_id) is str and file_id:
            extra.append({
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "Attachment file_id=%s" % file_id},
                    {"type": "input_image", "image_url": data_url},
                ],
            })
    return tool_output, extra


def _log_server_tools(output):
    for item in output:
        if type(item) is not dict:
            continue
        kind = item.get("type")
        if kind == "custom_tool_call":
            name = item.get("name")
            if type(name) is not str:
                name = ""
            logger.info("grok official tool type=%s name=%s", kind, name)
            continue
        if kind in SERVER_SIDE_CALL_TYPES:
            logger.info("grok official tool type=%s", kind)


def _text_chunks(value):
    chunks = []
    if type(value) is str and value.strip():
        chunks.append(value.strip())
    elif type(value) is list:
        for block in value:
            chunks.extend(_text_chunks(block))
    elif type(value) is dict:
        text = value.get("text")
        if type(text) is str and text.strip():
            chunks.append(text.strip())
    return chunks


def _reasoning_text(item):
    chunks = []
    for key in ("summary", "content", "text"):
        chunks.extend(_text_chunks(item.get(key)))
    text = ""
    for chunk in chunks:
        text = _absorb_reasoning(text, chunk)
    return text.strip()


def _absorb_reasoning(current, text):
    if not current:
        return text
    if text.startswith(current):
        return text
    if current.startswith(text):
        return current
    if current.endswith((" ", "\n")) or text.startswith((" ", "\n", ".", ",", "!", "?", ";", ":")):
        return current + text
    if current[-1].isalnum() and text[0].isalnum():
        return current + " " + text
    return current + text


def _server_tool_name(item):
    name = item.get("name")
    if type(name) is str and name.strip():
        return name.strip()
    kind = item.get("type")
    if type(kind) is str and kind.strip():
        return kind.strip()
    return "tool"


def _first_detail(item, keys):
    for key in keys:
        value = item.get(key)
        if value not in (None, "", {}, []):
            return value
    return ""


async def _emit_transcript(on_transcript, item):
    if on_transcript is None:
        return
    result = on_transcript(item)
    if asyncio.iscoroutine(result):
        await result


async def _publish_grok_round(on_transcript, output, calls):
    if on_transcript is None:
        return
    for item in output:
        if type(item) is not dict:
            continue
        kind = item.get("type")
        if kind in {"reasoning", "reasoning_text"}:
            text = _reasoning_text(item)
            if text:
                await _emit_transcript(on_transcript, {"kind": "thinking", "text": text})
            continue
        if kind not in SERVER_SIDE_CALL_TYPES and kind != "custom_tool_call":
            continue
        name = _server_tool_name(item)
        await _emit_transcript(on_transcript, {
            "kind": "tool_call",
            "name": name,
            "detail": _first_detail(item, ("arguments", "action", "input", "query")),
            "call_id": item.get("id") if type(item.get("id")) is str else "",
        })
        result = _first_detail(item, ("output", "result", "results"))
        if result not in ("", None):
            await _emit_transcript(on_transcript, {
                "kind": "tool_result",
                "name": name,
                "detail": result,
                "call_id": item.get("id") if type(item.get("id")) is str else "",
            })
    for call in calls:
        await _emit_transcript(on_transcript, {
            "kind": "tool_call",
            "name": call["name"],
            "detail": call.get("arguments"),
            "call_id": call.get("id") or "",
        })


def _image_mime(raw):
    if raw.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if raw.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if len(raw) >= 12 and raw.startswith(b"RIFF") and raw[8:12] == b"WEBP":
        return "image/webp"
    if raw.startswith(b"GIF87a") or raw.startswith(b"GIF89a"):
        return "image/gif"
    return "image/jpeg"


async def _deliver_generated_images(output, on_image):
    if on_image is None:
        return False
    delivered = False
    for item in output:
        if type(item) is not dict or item.get("type") != "image_generation_call":
            continue
        status = item.get("status")
        if status not in (None, "completed"):
            continue
        result = item.get("result")
        if type(result) is not str or not result.strip():
            continue
        try:
            raw = base64.b64decode(result)
        except Exception:
            logger.warning("grok image_generation result is not base64")
            continue
        if not raw:
            continue
        try:
            pending = on_image(raw, _image_mime(raw))
            if asyncio.iscoroutine(pending):
                await pending
        except Exception as exc:
            logger.error("grok image_generation deliver failed error=%s", _format_request_error(exc))
            continue
        delivered = True
    return delivered


async def _complete_responses(
    *,
    session,
    settings,
    token,
    messages,
    tools,
    run_tool,
    on_image,
    unread_notice,
    on_provider,
    on_transcript,
    max_attempts,
    server_tools=None,
    session_id="",
    prior_items=None,
    prior_response_id="",
    capture=None,
):
    instructions, input_items = _responses_input(messages)
    if not input_items:
        return "Grok request failed: empty prompt."
    if _gpt_provider(settings):
        chosen_server = GPT_RESPONSE_TOOLS if server_tools is None else server_tools
        api_tools = response_tools(tools, server_tools=chosen_server)
    else:
        api_tools = response_tools(tools)
    stateless = _gpt_codex(settings)
    url = _responses_endpoint(settings)
    headers = _responses_headers(settings, token, session_id=session_id)
    timeout = aiohttp.ClientTimeout(total=180, connect=20, sock_connect=20, sock_read=150)
    sampling = _response_sampling(settings)
    kept_prior = []
    for item in prior_items or []:
        if type(item) is dict:
            kept_prior.append(item)
    conversation = kept_prior + list(input_items)
    use_previous = bool((prior_response_id or "").strip()) and not stateless
    payload = {
        "model": settings.model,
        "input": list(input_items) if use_previous else list(conversation),
        "store": not stateless,
    }
    if api_tools:
        payload["tools"] = api_tools
        if _gpt_provider(settings):
            payload["parallel_tool_calls"] = True
    payload.update(sampling)
    if stateless:
        payload["stream"] = True
    if use_previous:
        payload["previous_response_id"] = prior_response_id.strip()
    elif instructions:
        payload["instructions"] = instructions
    base_payload = dict(payload)
    base_payload["input"] = list(payload["input"])
    previous_id = ""
    held_id = {"value": ""}
    rebuilt = False

    def _keep(output):
        if capture is None:
            return
        if output:
            _extend_conversation(conversation, output, [])
        capture["response_id"] = "" if stateless else held_id["value"]
        capture["items"] = _session_items(conversation)
    rounds = 0
    last_outputs = []
    background = []
    dropped_server_tools = False
    while True:
        background, notes = _harvest_background(background)
        notice = await _unread_notice_text(unread_notice)
        posted = dict(payload)
        items = list(payload.get("input") or [])
        if notes:
            items.append({"role": "user", "content": "\n\n".join(notes)})
        posted["input"] = _with_unread_notice(items, notice)
        data, failed = await _post_responses(
            session=session,
            url=url,
            headers=headers,
            payload=posted,
            timeout=timeout,
            max_attempts=max_attempts,
            on_provider=on_provider,
        )
        if failed:
            if (
                not rebuilt
                and payload.get("previous_response_id")
                and _stored_response_rejected(failed)
            ):
                rebuilt = True
                logger.info("stored response rejected, resending model session")
                payload.pop("previous_response_id", None)
                payload["input"] = list(conversation)
                payload["store"] = not stateless
                base_payload.pop("previous_response_id", None)
                base_payload["input"] = list(conversation)
                if stateless:
                    payload["stream"] = True
                if instructions:
                    payload["instructions"] = instructions
                    base_payload["instructions"] = instructions
                continue
            if (
                not dropped_server_tools
                and rounds == 0
                and _gpt_provider(settings)
                and " 400 " in " %s " % failed
            ):
                function_only = [item for item in api_tools if item.get("type") == "function"]
                if len(function_only) != len(api_tools):
                    dropped_server_tools = True
                    api_tools = function_only
                    payload["tools"] = api_tools
                    continue
            if failed == PROVIDER_STOP_TEXT:
                return failed
            return _with_tool_fallback(failed, last_outputs)
        status = _response_status(data)
        failure = _response_failure(data)
        if status == "failed":
            return _with_tool_fallback(failure or "Grok request failed: response failed.", last_outputs)
        output = data.get("output")
        if output is None:
            output = []
        try:
            output = ext_list("response output", output)
            _log_server_tools(output)
            calls = parse_response_function_calls(output)
        except ExternalError as exc:
            return _with_tool_fallback("Grok request failed: %s" % exc, last_outputs)
        await _publish_grok_round(on_transcript, output, calls)
        raw_id = data.get("id")
        response_id = ext_str("response id", raw_id) if raw_id else ""
        if response_id:
            held_id["value"] = response_id
        client_names = function_tool_names(tools)
        client_calls = [call for call in calls if call["name"] in client_names]
        if calls and not client_calls:
            text = _response_text(data)
            if text:
                await _deliver_generated_images(output, on_image)
                _keep(output)
                return text
        if calls:
            if run_tool is None:
                text = _response_text(data)
                await _deliver_generated_images(output, on_image)
                if text:
                    _keep(output)
                    return text
                return "Grok returned no content."
            if failure:
                return _with_tool_fallback(failure, last_outputs)
            if not response_id and not stateless:
                return _with_tool_fallback("Grok request failed: missing response id.", last_outputs)
            await _deliver_generated_images(output, on_image)
            rounds += 1
            deadline = time.monotonic() + float(settings.round_timeout_s)
            deadline_token = grok_round_deadline.set(deadline)
            outputs = []

            async def _one(call):
                if call["name"] not in client_names:
                    return call, _unknown_tool_output(call["name"], client_names), None, []
                logger.info("grok tool name=%s", call["name"])
                try:
                    tool_output, pending_task = await _bounded_tool(
                        run_tool,
                        call["name"],
                        call["arguments"],
                        deadline,
                    )
                except Exception as exc:
                    logger.error("grok tool failed name=%s error=%s", call["name"], exc)
                    return call, json.dumps({"ok": False, "error": str(exc)}), None, []
                if pending_task is not None:
                    return call, _pending_tool_result(call["name"]), pending_task, []
                tool_output, extra = tool_result_parts(tool_output)
                return call, tool_output, None, extra

            try:
                finished = await asyncio.gather(*[_one(call) for call in calls])
            finally:
                grok_round_deadline.reset(deadline_token)
            for call, tool_output, pending_task, extra in finished:
                if pending_task is not None:
                    background.append({"name": call["name"], "task": pending_task})
                tool_output = redact_tool_text(tool_output)
                await _emit_transcript(on_transcript, {
                    "kind": "tool_result",
                    "name": call["name"],
                    "detail": tool_output,
                    "call_id": call.get("id") or "",
                })
                outputs.append({
                    "type": "function_call_output",
                    "call_id": call["id"],
                    "output": tool_output,
                })
                outputs.extend(extra)
            background, notes = _harvest_background(background)
            if notes:
                outputs.append({"role": "user", "content": "\n\n".join(notes)})
            previous_id = response_id
            last_outputs = outputs
            _extend_conversation(conversation, output, outputs)
            payload = _followup_payload(
                settings=settings,
                tools=api_tools,
                sampling=sampling,
                instructions=instructions,
                conversation=conversation,
                response_id=response_id,
                new_input=outputs,
                stateless=stateless,
            )
            continue
        if failure:
            return _with_tool_fallback(failure, last_outputs)
        text = _response_text(data)
        await _deliver_generated_images(output, on_image)
        if text:
            background, notes = _harvest_background(background)
            if notes and (response_id or stateless):
                note_input = [{"role": "user", "content": "\n\n".join(notes)}]
                _extend_conversation(conversation, output, note_input)
                payload = _followup_payload(
                    settings=settings,
                    tools=api_tools,
                    sampling=sampling,
                    instructions=instructions,
                    conversation=conversation,
                    response_id=response_id,
                    new_input=note_input,
                    stateless=stateless,
                )
                continue
            _keep(output)
            return text
        if rounds > 0 and (response_id or stateless):
            background, notes = _harvest_background(background)
            if notes:
                note_input = [{"role": "user", "content": "\n\n".join(notes)}]
                _extend_conversation(conversation, output, note_input)
                payload = _followup_payload(
                    settings=settings,
                    tools=api_tools,
                    sampling=sampling,
                    instructions=instructions,
                    conversation=conversation,
                    response_id=response_id,
                    new_input=note_input,
                    stateless=stateless,
                )
                continue
            return await _responses_final_message(
                session=session,
                url=url,
                headers=headers,
                settings=settings,
                timeout=timeout,
                max_attempts=max_attempts,
                previous_id=response_id,
                base_payload=base_payload,
                on_image=on_image,
                last_outputs=last_outputs,
                unread_notice=unread_notice,
                on_provider=on_provider,
                on_transcript=on_transcript,
                stateless=stateless,
                sampling=sampling,
                instructions=instructions,
                conversation=conversation,
                api_tools=api_tools,
                capture=capture,
            )
        return "Grok returned no content."


async def _responses_final_message(
    *,
    session,
    url,
    headers,
    settings,
    timeout,
    max_attempts,
    previous_id,
    base_payload,
    on_image,
    last_outputs=None,
    closing_input=None,
    unread_notice=None,
    on_provider=None,
    on_transcript=None,
    stateless=False,
    sampling=None,
    instructions="",
    conversation=None,
    api_tools=None,
    capture=None,
):
    payload = {
        "model": settings.model,
        "tool_choice": "none",
        "store": not stateless,
    }
    payload.update(sampling if sampling is not None else _response_sampling(settings))
    if stateless:
        payload["stream"] = True
        if instructions:
            payload["instructions"] = instructions
        if api_tools is not None:
            payload["tools"] = api_tools
    if stateless:
        items = list(conversation or [])
        if closing_input is not None:
            items.extend(closing_input)
        else:
            items.append({"role": "user", "content": ANSWER_NUDGE})
        payload["input"] = items
    elif previous_id:
        payload["previous_response_id"] = previous_id
        if closing_input is not None:
            payload["input"] = closing_input
        else:
            payload["input"] = [{"role": "user", "content": ANSWER_NUDGE}]
    else:
        payload["input"] = base_payload["input"]
        if base_payload.get("instructions"):
            payload["instructions"] = base_payload["instructions"]
    notice = await _unread_notice_text(unread_notice)
    payload["input"] = _with_unread_notice(payload.get("input"), notice)
    data, failed = await _post_responses(
        session=session,
        url=url,
        headers=headers,
        payload=payload,
        timeout=timeout,
        max_attempts=max_attempts,
        on_provider=on_provider,
    )
    if failed == PROVIDER_STOP_TEXT:
        return failed
    if failed:
        if last_outputs:
            return _unsummarized_tool_reply(last_outputs)
        return "I could not complete that."
    if _response_status(data) == "failed":
        failure = _response_failure(data)
        if failure:
            return failure
        if last_outputs:
            return _unsummarized_tool_reply(last_outputs)
        return "I could not complete that."
    output = data.get("output")
    if output is None:
        output = []
    try:
        output = ext_list("response output", output)
    except ExternalError:
        if last_outputs:
            return _unsummarized_tool_reply(last_outputs)
        return "I could not complete that."
    _log_server_tools(output)
    await _publish_grok_round(on_transcript, output, [])
    await _deliver_generated_images(output, on_image)
    text = _response_text(data)
    if text:
        if capture is not None and conversation is not None:
            extra = []
            if stateless or previous_id:
                extra = list(closing_input) if closing_input is not None else [{"role": "user", "content": ANSWER_NUDGE}]
            _extend_conversation(conversation, output, extra)
            raw_id = data.get("id")
            response_id = ext_str("response id", raw_id) if raw_id else ""
            if stateless:
                capture["response_id"] = ""
            elif response_id:
                capture["response_id"] = response_id
            elif "response_id" not in capture:
                capture["response_id"] = ""
            capture["items"] = _session_items(conversation)
        return text
    failure = _response_failure(data)
    if failure:
        return failure
    if last_outputs:
        return _unsummarized_tool_reply(last_outputs)
    return "I could not complete that."


async def _notify_provider(on_provider, text):
    if on_provider is None:
        return
    try:
        result = on_provider(text)
        if asyncio.iscoroutine(result):
            await result
    except Exception as exc:
        logger.error("grok provider notice failed error=%s", exc)


async def _read_responses_post(active, url, headers, payload, timeout):
    plain = None
    body = None
    req_headers = headers
    if url.rstrip("/") == "https://chatgpt.com/backend-api/codex/responses":
        from compression import zstd
        plain = json.dumps(payload).encode("utf-8")
        body = zstd.compress(plain)
        req_headers = dict(headers)
        req_headers["Content-Encoding"] = "zstd"

    async def once(req_headers, body):
        kwargs = {"headers": req_headers, "timeout": timeout}
        if body is None:
            kwargs["json"] = payload
        else:
            kwargs["data"] = body
        async with active.post(url, **kwargs) as resp:
            raw = await resp.text()
            content_type = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
            return resp.status, resp.reason, raw, content_type, dict(resp.headers)

    status, reason, raw, content_type, response_headers = await once(req_headers, body)
    if plain is not None and status == 400:
        try:
            bare = json.loads(raw) == {"detail": "Bad Request"}
        except json.JSONDecodeError:
            bare = False
        if bare:
            logger.warning("Codex rejected a zstd body; resending plain JSON")
            status, reason, raw, content_type, response_headers = await once(headers, plain)

    class _Result:
        pass

    result = _Result()
    result.status = status
    result.reason = reason
    result.raw = raw
    result.content_type = content_type
    result.headers = response_headers
    return result


async def _post_responses(*, session, url, headers, payload, timeout, max_attempts, on_provider=None):
    last_error = ""
    attempts = max(1, max_attempts)
    told_retry = False
    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                return None, blocked
            resp = await _read_responses_post(active, url, headers, payload, timeout)
            raw = resp.raw
            content_type = resp.content_type
            data = None
            if raw and "json" in content_type:
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError:
                    data = None
            elif raw and resp.status < 400 and (
                "event-stream" in content_type
                or raw.lstrip().startswith("data:")
                or raw.lstrip().startswith("event:")
            ):
                data = _response_from_sse(raw)
            if resp.status >= 400:
                msg = _error_message(data, raw, resp)
                network = resp.status in {502, 503, 504}
                if network and attempt < attempts:
                    last_error = "%s %s" % (resp.status, msg)
                    logger.warning(
                        "Grok responses attempt %d/%d failed retryable=True error=%s",
                        attempt,
                        attempts,
                        last_error,
                    )
                    if not told_retry:
                        await _notify_provider(on_provider, PROVIDER_RETRY_TEXT)
                        told_retry = True
                    await asyncio.sleep(0.4 * attempt)
                    continue
                if network:
                    logger.error("Grok responses failed error=%s", last_error or msg)
                    return None, PROVIDER_STOP_TEXT
                if resp.status == 429:
                    limited = await provider_limit_message(url, resp, data, raw)
                    if limited:
                        return None, limited
                    return None, "Grok request failed: %s %s" % (resp.status, msg)
                if resp.status == 500 and attempt < attempts:
                    last_error = "%s %s" % (resp.status, msg)
                    logger.warning(
                        "Grok responses attempt %d/%d failed retryable=True error=%s",
                        attempt,
                        attempts,
                        last_error,
                    )
                    await asyncio.sleep(0.4 * attempt)
                    continue
                return None, "Grok request failed: %s %s" % (resp.status, msg)
            data = ext_dict("responses body", data)
            return data, ""
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            network = _is_provider_network_error(exc)
            logger.warning(
                "Grok responses attempt %d/%d failed network=%s error=%s",
                attempt,
                attempts,
                network,
                last_error,
            )
            if network and attempt < attempts:
                if not told_retry:
                    await _notify_provider(on_provider, PROVIDER_RETRY_TEXT)
                    told_retry = True
                await asyncio.sleep(0.35 * attempt)
                continue
            if network:
                logger.error("Grok responses failed error=%s", last_error)
                return None, PROVIDER_STOP_TEXT
            logger.error("Grok responses failed error=%s", last_error)
            return None, "Grok request failed: %s" % last_error
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()
    return None, "Grok request failed: %s" % (last_error or "error")


def _message_text(message):
    content = message.get("content")
    if content is None:
        return ""
    return _extract_message_content_text(content)


def _choice_finish_reason(choice):
    raw = choice.get("finish_reason")
    if raw is None:
        return ""
    return ext_str("finish_reason", raw).strip().lower()


def _finish_reason_failure(finish_reason):
    if not finish_reason:
        return "Grok request failed: missing finish_reason."
    if finish_reason == FINISH_LENGTH:
        return "Grok request failed: reply truncated (max_tokens)."
    if finish_reason == FINISH_CONTENT_FILTER:
        return "Grok request failed: content filtered."
    if finish_reason == FINISH_STOP or finish_reason in FINISH_TOOL_REASONS:
        return ""
    return "Grok request failed: unexpected finish_reason %s." % finish_reason


async def _post_chat_message(*, session, url, headers, payload, timeout, max_attempts):
    last_error = ""
    attempts = max(1, max_attempts)
    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                return None, "", blocked
            async with active.post(url, headers=headers, json=payload, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            return None, "", limited
                    return None, "", "Grok request failed: %s %s" % (resp.status, msg)
                data = ext_dict("chat completion response", data)
                choices = data.get("choices")
                choices = ext_list("choices", choices)
                if not choices:
                    return None, "", "Grok returned no content."
                first = choices[0]
                first = ext_dict("choice", first)
                message = first.get("message")
                message = ext_dict("choice message", message)
                return message, _choice_finish_reason(first), ""
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            retryable = _is_retryable_transport_error(exc)
            logger.warning(
                "Grok completion attempt %d/%d failed retryable=%s error=%s",
                attempt,
                attempts,
                retryable,
                last_error,
            )
            if not retryable or attempt >= attempts:
                logger.error("Grok completion failed error=%s", last_error)
                return None, "", "Grok request failed: %s" % last_error
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()
    return None, "", "Grok request failed: %s" % (last_error or "error")

async def _transcribe_openai(*, session, settings, token, audio_bytes, filename, max_attempts):
    url = "%s/audio/transcriptions" % OPENAI_API_URL
    headers = _responses_headers(settings, token)
    headers.pop("Content-Type", None)
    timeout = aiohttp.ClientTimeout(total=180, connect=20, sock_connect=20, sock_read=150)
    last_error = ""
    attempts = max(1, max_attempts)
    name = filename or "audio.wav"
    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                raise ExternalError(blocked)
            form = aiohttp.FormData()
            form.add_field("file", audio_bytes, filename=name, content_type="application/octet-stream")
            form.add_field("model", OPENAI_STT_MODEL)
            async with active.post(url, headers=headers, data=form, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    last_error = "%s %s" % (resp.status, _error_message(data, raw, resp))
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            raise ExternalError(limited)
                    raise ExternalError("GPT STT failed: %s" % last_error)
                data = ext_dict("stt response", data)
                text = ext_str("stt text", data.get("text", ""), strip=False)
                return text.strip()
        except asyncio.CancelledError:
            raise
        except ExternalError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            if not _is_retryable_transport_error(exc) or attempt >= attempts:
                raise ExternalError("GPT STT failed: %s" % last_error)
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()
    raise ExternalError("GPT STT failed: %s" % (last_error or "no transcript"))


async def _generate_codex_image(*, session, settings, token, text, max_attempts):
    payload = {
        "model": settings.model,
        "instructions": "Generate the image the user asked for.",
        "input": [{"role": "user", "content": [{"type": "input_text", "text": text}]}],
        "tools": [{"type": "image_generation"}],
        "store": False,
        "stream": True,
    }
    payload.update(_response_sampling(settings))
    data, failed = await _post_responses(
        session=session,
        url=_responses_endpoint(settings),
        headers=_responses_headers(settings, token),
        payload=payload,
        timeout=aiohttp.ClientTimeout(total=180, connect=20, sock_connect=20, sock_read=150),
        max_attempts=max_attempts,
    )
    if failed:
        return b"", "", failed
    output = data.get("output") if type(data) is dict else None
    if output is None:
        output = []
    try:
        output = ext_list("response output", output)
    except ExternalError as exc:
        return b"", "", "Image generation failed: %s" % exc
    for item in output:
        if type(item) is not dict or item.get("type") != "image_generation_call":
            continue
        result = item.get("result")
        if type(result) is not str or not result.strip():
            continue
        try:
            raw = base64.b64decode(result)
        except Exception:
            continue
        if raw:
            return raw, _image_mime(raw), ""
    return b"", "", "Image generation returned no images."


async def _generate_openai_image(*, session, settings, token, text, max_attempts):
    url = "%s/images/generations" % OPENAI_API_URL
    headers = _auth_headers(token)
    payload = {
        "model": settings.image_model or "gpt-image-1",
        "prompt": text,
        "n": 1,
        "size": _gpt_image_size(settings.image_aspect_ratio),
    }
    timeout = aiohttp.ClientTimeout(total=180, connect=20, sock_connect=20, sock_read=150)
    last_error = ""
    attempts = max(1, max_attempts)
    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                return b"", "", blocked
            async with active.post(url, headers=headers, json=payload, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            return b"", "", limited
                    return b"", "", "Image generation failed: %s %s" % (resp.status, msg)
                data = ext_dict("image generation response", data)
                items = ext_list("image generation data", data.get("data"))
                if not items:
                    return b"", "", "Image generation returned no images."
                first = ext_dict("image generation item", items[0])
                b64 = ext_str("b64_json", first.get("b64_json", ""), strip=False)
                if b64:
                    raw_image = base64.b64decode(b64)
                    return raw_image, _image_mime(raw_image), ""
                image_url = ext_str("image url", first.get("url", ""), strip=False).strip()
                if not image_url:
                    return b"", "", "Image generation returned no image data."
            async with active.get(image_url, timeout=timeout) as img_resp:
                img_raw = await img_resp.read()
                if img_resp.status >= 400 or not img_raw:
                    return b"", "", "Image download failed: %s" % img_resp.status
                content_type = (img_resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                return img_raw, content_type or "image/png", ""
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            if not _is_retryable_transport_error(exc) or attempt >= attempts:
                return b"", "", "Image generation failed: %s" % last_error
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()
    return b"", "", "Image generation failed: %s" % (last_error or "error")


async def _generate_openai_video(*, session, settings, token, text, max_attempts):
    url = "%s/videos" % OPENAI_API_URL
    headers = _auth_headers(token)
    payload = {
        "model": settings.video_model or "sora-2",
        "prompt": text,
        "seconds": _gpt_video_seconds(settings.video_duration),
        "size": _gpt_video_size(settings.video_aspect_ratio),
    }
    timeout = aiohttp.ClientTimeout(total=1800, connect=20, sock_connect=20, sock_read=120)
    last_error = ""
    attempts = max(1, max_attempts)
    video_id = ""
    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                return b"", "", blocked
            async with active.post(url, headers=headers, json=payload, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            return b"", "", limited
                    return b"", "", "Video generation failed: %s %s" % (resp.status, msg)
                data = ext_dict("video generation response", data)
                video_id = ext_str("video id", data.get("id", ""), strip=False).strip()
                if not video_id:
                    return b"", "", "Video generation returned no video."
                break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            if not _is_retryable_transport_error(exc) or attempt >= attempts:
                return b"", "", "Video generation failed: %s" % last_error
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()
    else:
        return b"", "", "Video generation failed: %s" % (last_error or "error")

    poll_url = "%s/videos/%s" % (OPENAI_API_URL, video_id)
    content_url = "%s/content" % poll_url
    poll_timeout = settings.video_poll_timeout_s
    poll_interval = settings.video_poll_interval_s
    elapsed = 0.0
    last_status = "queued"
    while elapsed < poll_timeout:
        active, owns_session = await _open_session(session, timeout, url=poll_url)
        try:
            blocked = await begin_provider_call(poll_url)
            if blocked:
                return b"", "", blocked
            async with active.get(poll_url, headers=headers, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status == 429:
                        limited = await provider_limit_message(poll_url, resp, data, raw)
                        if limited:
                            return b"", "", limited
                    return b"", "", "Video generation failed: %s %s" % (resp.status, msg)
                data = ext_dict("video poll response", data)
                last_status = ext_str("video status", data.get("status", ""), strip=False).strip().lower()
                if last_status == "completed":
                    async with active.get(content_url, headers=headers, timeout=timeout) as vid_resp:
                        vid_raw = await vid_resp.read()
                        if vid_resp.status >= 400 or not vid_raw:
                            return b"", "", "Video download failed: %s" % vid_resp.status
                        content_type = (vid_resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                        return vid_raw, content_type or "video/mp4", ""
                if last_status in {"failed", "error", "expired", "cancelled"}:
                    err = data.get("error")
                    msg = ""
                    if type(err) is dict:
                        msg = err.get("message") or err.get("code") or ""
                        if msg is not None:
                            msg = ext_str("video error message", msg, strip=False).strip()
                    elif type(err) is str:
                        msg = err.strip()
                    return b"", "", "Video generation failed: %s" % (msg or last_status)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            if not _is_retryable_transport_error(exc):
                return b"", "", "Video generation failed: %s" % last_error
        finally:
            await end_provider_call(poll_url)
            if owns_session:
                await active.close()
        await asyncio.sleep(poll_interval)
        elapsed += poll_interval
    return b"", "", "Video generation failed: timed out after %ss (status=%s)" % (
        poll_timeout,
        last_status,
    )


async def _synthesize_openai(*, session, settings, token, text, max_attempts):
    url = "%s/audio/speech" % OPENAI_API_URL
    headers = _auth_headers(token)
    payload = {
        "model": OPENAI_TTS_MODEL,
        "input": text[:4096],
        "voice": openai_voice(settings.tts_voice_id),
        "response_format": "mp3",
    }
    timeout = aiohttp.ClientTimeout(total=120, connect=20, sock_connect=20, sock_read=90)
    last_error = ""
    attempts = max(1, max_attempts)
    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                raise ExternalError(blocked)
            async with active.post(url, headers=headers, json=payload, timeout=timeout) as resp:
                raw = await resp.read()
                content_type = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                if resp.status >= 400:
                    last_error = "%s %r" % (resp.status, raw[:400])
                    data = None
                    if "json" in content_type:
                        try:
                            data = json.loads(raw.decode("utf-8"))
                        except json.JSONDecodeError:
                            data = None
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            raise ExternalError(limited)
                    raise ExternalError("GPT TTS failed: %s" % last_error)
                if not raw:
                    raise ExternalError("GPT TTS returned no audio")
                if "application/json" in content_type:
                    data = ext_dict("tts response", json.loads(raw.decode("utf-8")))
                    audio_b64 = ext_str("tts audio", data.get("audio", ""), strip=False)
                    if not audio_b64:
                        raise ExternalError("GPT TTS returned no audio")
                    return base64.b64decode(audio_b64), "audio/mpeg"
                return raw, content_type or "audio/mpeg"
        except asyncio.CancelledError:
            raise
        except ExternalError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            if not _is_retryable_transport_error(exc) or attempt >= attempts:
                raise ExternalError("GPT TTS failed: %s" % last_error)
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()
    raise ExternalError("GPT TTS failed: %s" % (last_error or "no audio"))


async def transcribe_audio(
    *,
    session,
    settings,
    access_token,
    audio_bytes,
    filename="audio.wav",
    max_attempts=3,
):
    token = access_token or settings.api_key
    if not token or not audio_bytes:
        return ""
    if _gpt_provider(settings):
        return await _transcribe_openai(
            session=session,
            settings=settings,
            token=token,
            audio_bytes=audio_bytes,
            filename=filename,
            max_attempts=max_attempts,
        )

    url = "%s/stt" % settings.base_url.rstrip("/")
    headers = _auth_headers(token, content_type=None)
    timeout = aiohttp.ClientTimeout(total=180, connect=20, sock_connect=20, sock_read=150)
    last_error = ""
    attempts = max(1, max_attempts)
    name = filename or "audio.wav"

    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                raise ExternalError(blocked)
            form = aiohttp.FormData()
            form.add_field("file", audio_bytes, filename=name, content_type="application/octet-stream")
            form.add_field("model", "grok-voice-transcribe-2.0")
            async with active.post(url, headers=headers, data=form, timeout=timeout) as resp:
                raw = await resp.read()
                if resp.status >= 400:
                    last_error = "%s %r" % (resp.status, raw[:400])
                    if resp.status == 429:
                        data = None
                        content_type = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                        if "json" in content_type:
                            try:
                                data = json.loads(raw.decode("utf-8"))
                            except json.JSONDecodeError:
                                data = None
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            raise ExternalError(limited)
                    logger.error("Grok STT failed: %s", last_error)
                    raise ExternalError("Grok STT failed: %s" % last_error)
                data = json.loads(raw.decode("utf-8"))
                data = ext_dict('stt response', data)
                text = data.get("text", "")
                text = ext_str('stt text', text, strip=False)
                return text.strip()
        except asyncio.CancelledError:
            raise
        except ExternalError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            retryable = _is_retryable_transport_error(exc)
            logger.warning(
                "Grok STT attempt %d/%d failed retryable=%s error=%s",
                attempt,
                attempts,
                retryable,
                last_error,
            )
            if not retryable or attempt >= attempts:
                logger.error("Grok STT failed error=%s", last_error)
                raise ExternalError("Grok STT failed: %s" % last_error)
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()

    raise ExternalError("Grok STT failed: %s" % (last_error or "no transcript"))

async def generate_image(
    *,
    session,
    settings,
    access_token,
    prompt,
    max_attempts=3,
):
    token = access_token or settings.api_key
    text = prompt.strip()
    if not token:
        return b"", "", "Grok not configured (missing OAuth access token or api_key)."
    if not text:
        return b"", "", "Usage: %s <prompt>" % copy_span("/image")
    if _gpt_provider(settings):
        if _gpt_codex(settings):
            return await _generate_codex_image(
                session=session,
                settings=settings,
                token=token,
                text=text,
                max_attempts=max_attempts,
            )
        return await _generate_openai_image(
            session=session,
            settings=settings,
            token=token,
            text=text,
            max_attempts=max_attempts,
        )

    url = "%s/images/generations" % settings.base_url.rstrip("/")
    headers = _auth_headers(token)
    payload = {
        "model": settings.image_model,
        "prompt": text,
        "n": 1,
        "response_format": "b64_json",
    }
    if settings.image_aspect_ratio:
        payload["aspect_ratio"] = settings.image_aspect_ratio
    if settings.image_resolution:
        payload["resolution"] = settings.image_resolution

    timeout = aiohttp.ClientTimeout(total=180, connect=20, sock_connect=20, sock_read=150)
    last_error = ""
    attempts = max(1, max_attempts)

    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                return b"", "", blocked
            async with active.post(url, headers=headers, json=payload, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            return b"", "", limited
                    return b"", "", "Grok image generation failed: %s %s" % (resp.status, msg)

                data = ext_dict('image generation response', data)
                items = data.get("data")
                try:
                    items = ext_list("image generation data", items)
                except ExternalError:
                    return b"", "", "Grok image generation returned no images."
                if not items:
                    return b"", "", "Grok image generation returned no images."
                first = ext_dict("image generation item", items[0])
                b64 = first.get("b64_json", "")
                mime = first.get("mime_type", "image/png")
                b64 = ext_str('b64_json', b64, strip=False)
                mime = ext_str('mime_type', mime, strip=False)
                mime = mime.strip() or "image/png"
                if b64:
                    return base64.b64decode(b64), mime, ""
                image_url = first.get("url", "")
                image_url = ext_str('image url', image_url, strip=False)
                image_url = image_url.strip()
                if not image_url:
                    return b"", "", "Grok image generation returned no image data."

            async with active.get(image_url, timeout=timeout) as img_resp:
                img_raw = await img_resp.read()
                if img_resp.status >= 400 or not img_raw:
                    return b"", "", "Grok image download failed: %s" % img_resp.status
                content_type = (img_resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                return img_raw, content_type or mime or "image/png", ""
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            retryable = _is_retryable_transport_error(exc)
            logger.warning(
                "Grok image generation attempt %d/%d failed retryable=%s error=%s",
                attempt,
                attempts,
                retryable,
                last_error,
            )
            if not retryable or attempt >= attempts:
                logger.error("Grok image generation failed error=%s", last_error)
                return b"", "", "Grok image generation failed: %s" % last_error
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()

    return b"", "", "Grok image generation failed: %s" % (last_error or "error")

VIDEO_ASPECT_RATIOS = {"1:1", "16:9", "9:16", "4:3", "3:4", "3:2", "2:3"}
VIDEO_RESOLUTIONS = {"480p", "720p"}

def _clamp_video_duration(value):
    if value is None:
        return 8
    if value < 1:
        return 1
    if value > 15:
        return 15
    return value

def _video_output_url(video):
    video = ext_dict("video generation video", video)
    file_output = video.get("file_output")
    stored = ""
    if file_output is not None:
        file_output = ext_dict("video file_output", file_output)
        public_url = file_output.get("public_url", "")
        public_url = ext_str("video public_url", public_url, strip=False)
        stored = public_url.strip()
    temporary = video.get("url", "")
    temporary = ext_str("video url", temporary, strip=False)
    temporary = temporary.strip()
    return stored or temporary

async def generate_video(
    *,
    session,
    settings,
    access_token,
    prompt,
    max_attempts=3,
):
    token = access_token or settings.api_key
    text = prompt.strip()
    if not token:
        return b"", "", "Grok not configured (missing OAuth access token or api_key)."
    if not text:
        return b"", "", "Usage: %s <prompt>" % copy_span("/video")
    if _gpt_provider(settings):
        return await _generate_openai_video(
            session=session,
            settings=settings,
            token=token,
            text=text,
            max_attempts=max_attempts,
        )

    aspect_ratio = (settings.video_aspect_ratio or "").strip() or "16:9"
    if aspect_ratio not in VIDEO_ASPECT_RATIOS:
        aspect_ratio = "16:9"
    resolution = (settings.video_resolution or "").strip().lower() or "720p"
    if resolution not in VIDEO_RESOLUTIONS:
        resolution = "720p"
    duration = _clamp_video_duration(settings.video_duration)

    url = "%s/videos/generations" % settings.base_url.rstrip("/")
    headers = _auth_headers(token)
    headers["x-idempotency-key"] = str(uuid.uuid4())
    payload = {
        "model": settings.video_model,
        "prompt": text,
        "duration": duration,
        "aspect_ratio": aspect_ratio,
        "resolution": resolution,
    }
    timeout = aiohttp.ClientTimeout(total=1800, connect=20, sock_connect=20, sock_read=120)
    last_error = ""
    attempts = max(1, max_attempts)
    request_id = ""

    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                return b"", "", blocked
            async with active.post(url, headers=headers, json=payload, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            return b"", "", limited
                    return b"", "", "Grok video generation failed: %s %s" % (resp.status, msg)
                data = ext_dict("video generation response", data)
                request_id = data.get("request_id", "")
                request_id = ext_str("request_id", request_id, strip=False).strip()
                if not request_id:
                    return b"", "", "Grok video generation returned no request_id."
                break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            retryable = _is_retryable_transport_error(exc)
            logger.warning(
                "Grok video generation attempt %d/%d failed retryable=%s error=%s",
                attempt,
                attempts,
                retryable,
                last_error,
            )
            if not retryable or attempt >= attempts:
                logger.error("Grok video generation failed error=%s", last_error)
                return b"", "", "Grok video generation failed: %s" % last_error
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()
    else:
        return b"", "", "Grok video generation failed: %s" % (last_error or "error")

    poll_url = "%s/videos/%s" % (settings.base_url.rstrip("/"), request_id)
    poll_headers = _auth_headers(token)
    poll_timeout = settings.video_poll_timeout_s
    poll_interval = settings.video_poll_interval_s
    elapsed = 0.0
    last_status = "queued"
    while elapsed < poll_timeout:
        active, owns_session = await _open_session(session, timeout, url=poll_url)
        try:
            blocked = await begin_provider_call(poll_url)
            if blocked:
                return b"", "", blocked
            async with active.get(poll_url, headers=poll_headers, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status == 429:
                        limited = await provider_limit_message(poll_url, resp, data, raw)
                        if limited:
                            return b"", "", limited
                    return b"", "", "Grok video generation failed: %s %s" % (resp.status, msg)
                data = ext_dict("video poll response", data)
                last_status = data.get("status", "")
                last_status = ext_str("video status", last_status, strip=False).strip().lower()
                if last_status == "done":
                    video = data.get("video")
                    if video is None:
                        return b"", "", "Grok video generation returned no video."
                    video_url = _video_output_url(video)
                    if not video_url:
                        return b"", "", "Grok video generation returned no video data."
                    async with active.get(video_url, timeout=timeout) as vid_resp:
                        vid_raw = await vid_resp.read()
                        if vid_resp.status >= 400 or not vid_raw:
                            return b"", "", "Grok video download failed: %s" % vid_resp.status
                        content_type = (vid_resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                        return vid_raw, content_type or "video/mp4", ""
                if last_status in {"failed", "error", "expired", "cancelled"}:
                    err = data.get("error")
                    msg = ""
                    if type(err) is dict:
                        msg = err.get("message") or err.get("code") or ""
                        if msg is not None:
                            msg = ext_str("video error message", msg, strip=False).strip()
                    elif type(err) is str:
                        msg = err.strip()
                    if not msg:
                        fallback = data.get("message", "")
                        if fallback is not None:
                            msg = ext_str("video message", fallback, strip=False).strip()
                    return b"", "", "Grok video generation failed: %s" % (msg or last_status)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            retryable = _is_retryable_transport_error(exc)
            logger.warning(
                "Grok video poll failed retryable=%s error=%s",
                retryable,
                last_error,
            )
            if not retryable:
                logger.error("Grok video generation failed error=%s", last_error)
                return b"", "", "Grok video generation failed: %s" % last_error
        finally:
            await end_provider_call(poll_url)
            if owns_session:
                await active.close()
        await asyncio.sleep(poll_interval)
        elapsed += poll_interval

    return b"", "", "Grok video generation failed: timed out after %ss (status=%s)" % (
        poll_timeout,
        last_status,
    )

GROK_BILLING_URL = "https://cli-chat-proxy.grok.com/v1/billing?format=credits"
GROK_SETTINGS_URL = "https://cli-chat-proxy.grok.com/v1/settings"

def _money_val(obj):
    if obj is None:
        return None
    if type(obj) is dict:
        val = ext_dict("billing money value", obj).get("val")
        if val is None:
            return None
        return ext_float("billing money val", val)
    return ext_float("billing money value", obj)

def _format_usage_reply(data, *, plan_name=""):
    data = ext_dict('billing response', data)
    config = data.get("config")
    config = ext_dict('billing config', config)

    used = config.get("creditUsagePercent")
    if used is None:
        on_demand_used = _money_val(config.get("onDemandUsed"))
        on_demand_cap = _money_val(config.get("onDemandCap"))
        if on_demand_cap and on_demand_cap > 0 and on_demand_used is not None:
            used = (on_demand_used / on_demand_cap) * 100.0
        else:
            used = 0.0
    used = float(ext_float("creditUsagePercent", used))
    remaining = max(0.0, 100.0 - used)

    period = config.get("currentPeriod")
    resets = ""
    if period is not None:
        period = ext_dict('billing currentPeriod', period)
        end = period.get("end")
        if end is not None:
            end = ext_str('billing currentPeriod.end', end, strip=False)
            resets = end.strip()
    if not resets:
        end = config.get("billingPeriodEnd")
        if end is not None:
            end = ext_str('billing billingPeriodEnd', end, strip=False)
            resets = end.strip()

    lines = []
    if plan_name:
        lines.append("Plan: %s" % plan_name)
    lines.append("Grok weekly usage: %.0f%% used (%.0f%% left)" % (used, remaining))
    if resets:
        lines.append("Resets: %s" % resets)

    products = config.get("productUsage")
    if products is not None:
        products = ext_list('billing productUsage', products)
        parts = []
        for item in products:
            item = ext_dict('billing productUsage item', item)
            name = item.get("product")
            name = ext_str('billing productUsage product', name, strip=False)
            name = name.strip()
            if not name:
                continue
            pct = item.get("usagePercent")
            if pct is None:
                parts.append(name)
                continue
            pct = float(ext_float("billing usagePercent", pct))
            parts.append("%s %.0f%%" % (name, pct))
        if parts:
            lines.append("By product: %s" % ", ".join(parts))

    on_demand_used = _money_val(config.get("onDemandUsed"))
    on_demand_cap = _money_val(config.get("onDemandCap"))
    prepaid = _money_val(config.get("prepaidBalance"))
    if on_demand_used is not None or on_demand_cap is not None:
        used_s = "%.0f" % on_demand_used if on_demand_used is not None else "?"
        cap_s = "%.0f" % on_demand_cap if on_demand_cap is not None else "?"
        lines.append("Extra credits: %s / %s" % (used_s, cap_s))
    if prepaid is not None and prepaid > 0:
        lines.append("Prepaid balance: %.0f" % prepaid)
    return "\n".join(lines)

def _codex_window_line(label, window):
    if type(window) is not dict:
        return ""
    used = window.get("used_percent")
    if type(used) not in {int, float} or isinstance(used, bool):
        return ""
    line = "%s: %.0f%% used" % (label, float(used))
    reset = window.get("reset_at") or window.get("resets_at")
    if reset is not None:
        line += ", resets %s" % ext_str("reset", reset)
    return line


def _format_codex_usage(data):
    data = ext_dict("chatgpt usage", data)
    lines = ["ChatGPT subscription usage"]
    plan = data.get("plan_type")
    if plan is not None:
        lines.append("Plan: %s" % ext_str("plan_type", plan))
    windows = [data.get("rate_limit") or {}]
    extra = data.get("additional_rate_limits") or []
    if type(extra) is list:
        for item in extra:
            if type(item) is dict:
                windows.append(item.get("rate_limit") or {})
    for rate in windows:
        if type(rate) is not dict:
            continue
        for label, key in (("Primary window", "primary_window"), ("Secondary window", "secondary_window")):
            line = _codex_window_line(label, rate.get(key))
            if line and line not in lines:
                lines.append(line)
    if len(lines) == 1:
        lines.append("Signed in. The usage response had no window to show.")
    return "\n".join(lines)


async def fetch_codex_usage(access_token):
    headers = _codex_headers(access_token)
    timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_connect=10, sock_read=20)
    active, owns_session = await _open_session(None, timeout, url=CODEX_USAGE_URL)
    try:
        blocked = await begin_provider_call(CODEX_USAGE_URL)
        if blocked:
            return blocked
        async with active.get(CODEX_USAGE_URL, headers=headers, timeout=timeout) as resp:
            raw = await resp.text()
            if resp.status < 200 or resp.status >= 300:
                data = None
                if raw and raw.lstrip()[:1] in {"{", "["}:
                    try:
                        data = json.loads(raw)
                    except json.JSONDecodeError:
                        data = None
                limited = await provider_limit_message(CODEX_USAGE_URL, resp, data, raw)
                if limited:
                    return limited
                return "ChatGPT usage failed (%s)" % resp.status
            return _format_codex_usage(json.loads(raw))
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.error("ChatGPT usage failed error=%s", _format_request_error(exc))
        return "ChatGPT usage failed: %s" % _format_request_error(exc)
    finally:
        await end_provider_call(CODEX_USAGE_URL)
        if owns_session:
            await active.close()


async def fetch_usage(*, session, access_token, max_attempts=3):
    token = access_token.strip() if access_token else ""
    if not token:
        return "Grok usage requires OAuth sign-in (not an API key). Use %s." % copy_span("/login")

    headers = _auth_headers(token)
    headers["X-XAI-Token-Auth"] = "xai-grok-cli"
    timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_connect=10, sock_read=20)
    last_error = ""
    attempts = max(1, max_attempts)
    plan_name = ""

    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=GROK_SETTINGS_URL)
        try:
            blocked = await begin_provider_call(GROK_BILLING_URL)
            if blocked:
                return blocked
            async with active.get(GROK_SETTINGS_URL, headers=headers, timeout=timeout) as settings_resp:
                settings_data, _ = await _read_json_body(settings_resp)
                if settings_resp.status < 400 and settings_data is not None:
                    settings_data = ext_dict('settings response', settings_data)
                    tier = settings_data.get("subscription_tier_display")
                    if tier is not None:
                        tier = ext_str('subscription_tier_display', tier, strip=False)
                    plan_name = (tier or "").strip()

            async with active.get(GROK_BILLING_URL, headers=headers, timeout=timeout) as resp:
                data, raw = await _read_json_body(resp)
                if resp.status >= 400:
                    msg = _error_message(data, raw, resp)
                    if resp.status in {401, 403}:
                        return "Grok usage failed: sign in again with %s (%s %s)" % (copy_span("/login"), resp.status, msg)
                    if resp.status == 429:
                        limited = await provider_limit_message(GROK_BILLING_URL, resp, data, raw)
                        if limited:
                            return limited
                    return "Grok usage failed: %s %s" % (resp.status, msg)
                try:
                    return _format_usage_reply(data, plan_name=plan_name)
                except (TypeError, ValueError) as e:
                    return "Grok usage failed: unexpected billing payload (%s)" % e
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            retryable = _is_retryable_transport_error(exc)
            logger.warning(
                "Grok usage attempt %d/%d failed retryable=%s error=%s",
                attempt,
                attempts,
                retryable,
                last_error,
            )
            if not retryable or attempt >= attempts:
                logger.error("Grok usage failed error=%s", last_error)
                return "Grok usage failed: %s" % last_error
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(GROK_BILLING_URL)
            if owns_session:
                await active.close()

    return "Grok usage failed: %s" % (last_error or "error")

async def synthesize_speech(
    *,
    session,
    settings,
    access_token,
    text,
    max_attempts=3,
):
    token = access_token or settings.api_key
    prompt = text.strip()
    if not prompt:
        return b"", ""
    if not token:
        raise ExternalError("Grok TTS missing access token")
    if _gpt_provider(settings):
        return await _synthesize_openai(
            session=session,
            settings=settings,
            token=token,
            text=prompt,
            max_attempts=max_attempts,
        )

    url = "%s/tts" % settings.base_url.rstrip("/")
    headers = _auth_headers(token)
    payload = {
        "text": prompt[:15000],
        "voice_id": settings.tts_voice_id,
        "language": settings.tts_language,
        "output_format": {"codec": "mp3", "sample_rate": 24000},
    }
    timeout = aiohttp.ClientTimeout(total=120, connect=20, sock_connect=20, sock_read=90)
    last_error = ""
    attempts = max(1, max_attempts)

    for attempt in range(1, attempts + 1):
        active, owns_session = await _open_session(session, timeout, url=url)
        try:
            blocked = await begin_provider_call(url)
            if blocked:
                raise ExternalError(blocked)
            async with active.post(url, headers=headers, json=payload, timeout=timeout) as resp:
                raw = await resp.read()
                content_type = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                if resp.status >= 400:
                    last_error = "%s %r" % (resp.status, raw[:400])
                    data = None
                    if "json" in content_type:
                        try:
                            data = json.loads(raw.decode("utf-8"))
                        except json.JSONDecodeError:
                            data = None
                    if resp.status == 429:
                        limited = await provider_limit_message(url, resp, data, raw)
                        if limited:
                            raise ExternalError(limited)
                    logger.error("Grok TTS failed: %s", last_error)
                    raise ExternalError("Grok TTS failed: %s" % last_error)
                if "application/json" in content_type:
                    data = json.loads(raw.decode("utf-8"))
                    data = ext_dict('tts response', data)
                    audio_b64 = data.get("audio", "")
                    audio_b64 = ext_str('tts audio', audio_b64, strip=False)
                    if not audio_b64:
                        raise ExternalError("Grok TTS returned no audio")
                    audio = base64.b64decode(audio_b64)
                    mime = data.get("content_type", "audio/mpeg")
                    mime = ext_str('tts content_type', mime, strip=False)
                    return audio, mime.strip() or "audio/mpeg"
                if not raw:
                    raise ExternalError("Grok TTS returned no audio")
                return raw, content_type or "audio/mpeg"
        except asyncio.CancelledError:
            raise
        except ExternalError:
            raise
        except Exception as exc:
            last_error = _format_request_error(exc)
            retryable = _is_retryable_transport_error(exc)
            logger.warning(
                "Grok TTS attempt %d/%d failed retryable=%s error=%s",
                attempt,
                attempts,
                retryable,
                last_error,
            )
            if not retryable or attempt >= attempts:
                logger.error("Grok TTS failed error=%s", last_error)
                raise ExternalError("Grok TTS failed: %s" % last_error)
            await asyncio.sleep(0.35 * attempt)
        finally:
            await end_provider_call(url)
            if owns_session:
                await active.close()

    raise ExternalError("Grok TTS failed: %s" % (last_error or "no audio"))
