import asyncio
import json

import aiohttp

DESC_CHARS = 400
TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "web_search",
            "description": "Search the public web. Returns titles, URLs, and short descriptions.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string"},
                },
                "required": ["query"],
            },
        },
    }
]


class LiaCall:
    __slots__ = ("ok", "reached", "limited", "status", "message", "micros", "offered_tools")

    def __init__(self, *, ok, reached, limited, status, message, micros, offered_tools=True):
        self.ok = ok
        self.reached = reached
        self.limited = limited
        self.status = status
        self.message = message
        self.micros = micros
        self.offered_tools = offered_tools


class LiaSearch:
    __slots__ = ("ok", "reached", "limited", "status", "text")

    def __init__(self, *, ok, reached, limited, status, text):
        self.ok = ok
        self.reached = reached
        self.limited = limited
        self.status = status
        self.text = text


def keep_hold(call):
    if call.limited or not call.reached:
        return False
    return call.status == 0 or call.status >= 500


def message_text(message):
    content = message.get("content")
    if type(content) is str:
        return content.strip()
    if type(content) is not list:
        return ""
    parts = []
    for item in content:
        if type(item) is str and item.strip():
            parts.append(item.strip())
            continue
        if type(item) is dict and type(item.get("text")) is str and item["text"].strip():
            parts.append(item["text"].strip())
    return "\n".join(parts).strip()


def web_search_calls(message):
    raw = message.get("tool_calls")
    found = []
    if type(raw) is not list:
        return found
    for item in raw:
        if type(item) is not dict:
            continue
        function = item.get("function")
        if type(function) is not dict or function.get("name") != "web_search":
            continue
        ident = item.get("id")
        if type(ident) is not str or not ident.strip():
            ident = "search"
        else:
            ident = ident.strip()
        arguments = function.get("arguments")
        query = ""
        if type(arguments) is str:
            try:
                arguments = json.loads(arguments)
            except json.JSONDecodeError:
                arguments = {}
        if type(arguments) is dict and type(arguments.get("query")) is str:
            query = arguments["query"].strip()
        if len(query) > 1024:
            query = query[:1024]
        found.append((ident, query))
    return found


def _json_dict(raw):
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    if type(data) is not dict:
        return {}
    return data


def _unwrap(data):
    if data.get("success") is False:
        return data, False
    result = data.get("result")
    if type(result) is dict:
        return result, True
    return data, True


def _field(item, *names):
    for name in names:
        value = item.get(name)
        if type(value) is str and value.strip():
            return value.strip()
    return ""


def render_results(data, limit):
    body, ok = _unwrap(data)
    if not ok:
        return "No results."
    rows = None
    if type(body.get("items")) is list:
        rows = body["items"]
    elif type(body.get("results")) is list:
        rows = body["results"]
    elif type(body.get("data")) is list:
        rows = body["data"]
    elif type(body) is list:
        rows = body
    if not rows:
        return "No results."
    lines = []
    for item in rows:
        if type(item) is not dict:
            continue
        title = _field(item, "title", "name")
        url = _field(item, "url", "link")
        description = _field(item, "description", "snippet", "content")
        if len(description) > DESC_CHARS:
            description = description[:DESC_CHARS]
        if not title and not url and not description:
            continue
        lines.append("\n".join(part for part in (title, url, description) if part))
        if len(lines) >= limit:
            break
    if not lines:
        return "No results."
    return "\n\n".join(lines)


def _headers(token):
    return {
        "Authorization": "Bearer %s" % token,
        "Content-Type": "application/json",
    }


async def _post_json(session, url, headers, payload, timeout):
    try:
        async with session.post(url, headers=headers, json=payload, timeout=timeout) as resp:
            data = _json_dict(await resp.read())
            return resp.status, True, data
    except asyncio.CancelledError:
        raise
    except aiohttp.ConnectionTimeoutError:
        return 0, False, {}
    except aiohttp.ClientConnectorError:
        return 0, False, {}
    except (aiohttp.ServerTimeoutError, asyncio.TimeoutError, aiohttp.ClientError):
        return 0, True, {}

