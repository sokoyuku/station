"""Personal WeChat over Tencent's iLink Bot API.

Protocol follows hermes-agent/plugins/platforms/weixin/adapter.py: QR login,
long-poll getupdates, context_token on every reply, AES-128-ECB CDN media.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import secrets
import time
import uuid
from urllib.parse import quote, urlparse

import aiohttp

from station import logger
from station.runtime import values
from station.conductor.account_auth import report_account_outdated
from station.conductor.platforms.guidance import prepare_outbound_caption, prepare_outbound_text
from station.conductor.platforms.keyboard import join_text_and_keyboard
from station.conductor.platforms.base import LocalPlatformAdapter
from station.conductor.util import ext_id, ext_str
from station.errors import ExternalError

ILINK_BASE_URL = "https://ilinkai.weixin.qq.com"
WEIXIN_CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"
ILINK_APP_ID = "bot"
CHANNEL_VERSION = "2.2.0"
ILINK_APP_CLIENT_VERSION = (2 << 16) | (2 << 8) | 0
EP_GET_UPDATES = "ilink/bot/getupdates"
EP_SEND_MESSAGE = "ilink/bot/sendmessage"
EP_SEND_TYPING = "ilink/bot/sendtyping"
EP_GET_CONFIG = "ilink/bot/getconfig"
EP_GET_UPLOAD_URL = "ilink/bot/getuploadurl"
EP_GET_BOT_QR = "ilink/bot/get_bot_qrcode"
EP_GET_QR_STATUS = "ilink/bot/get_qrcode_status"
EP_NOTIFY_START = "ilink/bot/msg/notifystart"
EP_NOTIFY_STOP = "ilink/bot/msg/notifystop"
BOT_AGENT = "Station"
LONG_POLL_TIMEOUT_MS = 35_000
API_TIMEOUT_MS = 15_000
CONFIG_TIMEOUT_MS = 10_000
QR_TIMEOUT_MS = 35_000
SESSION_EXPIRED_ERRCODE = -14
RATE_LIMIT_ERRCODE = -2
MAX_MESSAGE_LENGTH = 2000
BOT_TYPE = "3"
MSG_TYPE_BOT = 2
MSG_STATE_FINISH = 2
TYPING_START = 1
ITEM_TEXT, ITEM_IMAGE, ITEM_VOICE, ITEM_FILE, ITEM_VIDEO = 1, 2, 3, 4, 5
MEDIA_IMAGE, MEDIA_VIDEO, MEDIA_FILE, MEDIA_VOICE = 1, 2, 3, 4
_CDN_HOSTS = frozenset({
    "novac2c.cdn.weixin.qq.com",
    "ilinkai.weixin.qq.com",
    "wx.qlogo.cn",
    "thirdwx.qlogo.cn",
    "res.wx.qq.com",
    "mmbiz.qpic.cn",
    "mmbiz.qlogo.cn",
})
_INBOUND_KIND = {
    ITEM_IMAGE: ("image_item", "photo", "image/jpeg"),
    ITEM_VIDEO: ("video_item", "video", "video/mp4"),
    ITEM_FILE: ("file_item", "document", ""),
    ITEM_VOICE: ("voice_item", "voice", "audio/silk"),
}


def account_dir(conductor, acct_id: str, *, create: bool = True) -> str:
    base = (os.environ.get("LOCAL_CONDUCTOR_WEIXIN_DIR") or "").strip()
    if not base:
        db_path = conductor.config.database.path or "."
        parent = db_path if os.path.isdir(db_path) else os.path.dirname(os.path.abspath(db_path)) or "."
        base = os.path.join(parent, "weixin_accounts")
    path = os.path.join(base, (acct_id or "").strip())
    if create:
        os.makedirs(path, exist_ok=True)
    return path


def credential_path(conductor, acct_id: str) -> str:
    return os.path.join(account_dir(conductor, acct_id, create=False), "account.json")


def _read_json(path: str):
    try:
        with open(path, encoding="utf-8-sig") as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError):
        return None


def _write_json(path: str, payload: dict) -> None:
    parent = os.path.dirname(path)
    os.makedirs(parent, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False)
        handle.write("\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def invalidate_credentials(conductor, acct_id: str) -> None:
    path = credential_path(conductor, acct_id)
    if os.path.isfile(path):
        os.replace(path, path + ".expired")


def load_credentials(conductor, acct_id: str) -> dict | None:
    data = _read_json(credential_path(conductor, acct_id))
    if not isinstance(data, dict):
        return None
    token = str(data.get("token") or "").strip()
    bot_id = str(data.get("bot_id") or "").strip()
    if not token or not bot_id:
        return None
    base_url = str(data.get("base_url") or ILINK_BASE_URL).strip().rstrip("/") or ILINK_BASE_URL
    return {
        "token": token,
        "bot_id": bot_id,
        "base_url": base_url,
        "user_id": str(data.get("user_id") or "").strip(),
        "cdn_base_url": str(data.get("cdn_base_url") or WEIXIN_CDN_BASE_URL).strip().rstrip("/") or WEIXIN_CDN_BASE_URL,
    }


def ilink_base_url(conductor=None) -> str:
    raw = ""
    config = getattr(conductor, "config", None)
    if config is not None:
        raw = str(getattr(config, "weixin_ilink_base_url", "") or "").strip()
    if not raw:
        raw = (os.environ.get("WEIXIN_ILINK_BASE_URL") or "").strip()
    return raw.rstrip("/") or ILINK_BASE_URL


def _cdn_base_url(base_url: str) -> str:
    base = (base_url or ILINK_BASE_URL).rstrip("/")
    if base != ILINK_BASE_URL:
        return base
    return WEIXIN_CDN_BASE_URL


def save_credentials(conductor, acct_id: str, *, token: str, bot_id: str, base_url: str, user_id: str) -> None:
    base = (base_url or ILINK_BASE_URL).rstrip("/")
    _write_json(
        os.path.join(account_dir(conductor, acct_id), "account.json"),
        {
            "token": token,
            "bot_id": bot_id,
            "base_url": base,
            "user_id": user_id or "",
            "cdn_base_url": _cdn_base_url(base),
            "saved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        },
    )


def _sync_path(conductor, acct_id: str) -> str:
    return os.path.join(account_dir(conductor, acct_id, create=False), "sync.json")


def load_sync_buf(conductor, acct_id: str) -> str:
    data = _read_json(_sync_path(conductor, acct_id))
    if isinstance(data, dict):
        return str(data.get("get_updates_buf") or "")
    return ""


def save_sync_buf(conductor, acct_id: str, sync_buf: str) -> None:
    _write_json(_sync_path(conductor, acct_id), {"get_updates_buf": sync_buf})


class ContextTokenStore:
    def __init__(self, path: str):
        self.path = path
        self._data: dict[str, str] = {}
        self._lock = asyncio.Lock()
        raw = _read_json(path)
        if isinstance(raw, dict):
            self._data = {str(k): str(v) for k, v in raw.items() if str(v or "").strip()}

    async def get(self, peer: str) -> str:
        async with self._lock:
            return self._data.get(peer, "")

    async def set(self, peer: str, token: str) -> None:
        token = (token or "").strip()
        if not peer or not token:
            return
        async with self._lock:
            self._data[peer] = token
            _write_json(self.path, self._data)

    async def drop(self, peer: str) -> None:
        async with self._lock:
            if peer in self._data:
                self._data.pop(peer, None)
                _write_json(self.path, self._data)


def _headers(token: str | None, body: str) -> dict[str, str]:
    uin = base64.b64encode(str(int.from_bytes(secrets.token_bytes(4), "big")).encode("utf-8")).decode("ascii")
    headers = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "Content-Length": str(len(body.encode("utf-8"))),
        "X-WECHAT-UIN": uin,
        "iLink-App-Id": ILINK_APP_ID,
        "iLink-App-ClientVersion": str(ILINK_APP_CLIENT_VERSION),
    }
    if token:
        headers["Authorization"] = "Bearer %s" % token
    return headers


def _is_stale_session(ret, errcode, errmsg) -> bool:
    return (ret == RATE_LIMIT_ERRCODE or errcode == RATE_LIMIT_ERRCODE) and (errmsg or "").lower() in {
        "unknown error",
        "prepare failed",
    }


def _is_session_expired(resp: dict, ret, errcode) -> bool:
    errmsg = resp.get("errmsg") or resp.get("msg")
    return SESSION_EXPIRED_ERRCODE in (ret, errcode) or _is_stale_session(ret, errcode, errmsg)


def _api_failed(resp: dict) -> bool:
    ret = resp.get("ret", 0)
    errcode = resp.get("errcode", 0)
    return ret not in (0, None) or errcode not in (0, None)


def _pkcs7_pad(data: bytes, block_size: int = 16) -> bytes:
    pad_len = block_size - (len(data) % block_size)
    return data + bytes([pad_len] * pad_len)


def _aes128_ecb_encrypt(plaintext: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    encryptor = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return encryptor.update(_pkcs7_pad(plaintext)) + encryptor.finalize()


def _aes128_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    decryptor = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
    padded = decryptor.update(ciphertext) + decryptor.finalize()
    pad_len = padded[-1] if padded else 0
    if 1 <= pad_len <= 16 and padded.endswith(bytes([pad_len]) * pad_len):
        return padded[:-pad_len]
    return padded


def _parse_aes_key(aes_key_b64: str) -> bytes:
    decoded = base64.b64decode(aes_key_b64)
    if len(decoded) == 16:
        return decoded
    text = decoded.decode("ascii", errors="ignore") if len(decoded) == 32 else ""
    if text and all(ch in "0123456789abcdefABCDEF" for ch in text):
        return bytes.fromhex(text)
    raise ValueError("unexpected aes_key format")


def _padded_size(rawsize: int) -> int:
    pad = 16 - (rawsize % 16)
    if pad == 0:
        pad = 16
    return rawsize + pad


def _cdn_allowed(url: str, extra_host: str = "") -> bool:
    parsed = urlparse(url)
    host = parsed.hostname or ""
    if parsed.scheme.lower() not in ("http", "https") or not host:
        return False
    if host in _CDN_HOSTS:
        return True
    return bool(extra_host) and host == extra_host


def _assert_cdn_url(url: str) -> None:
    if not _cdn_allowed(url):
        raise ExternalError("WeChat media URL is not on the CDN allowlist")


class ILinkClient:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session

    async def _request(self, method: str, *, base_url: str, endpoint: str, headers: dict, timeout_ms: int, body: str | None = None) -> dict:
        url = "%s/%s" % (base_url.rstrip("/"), endpoint)

        async def _do():
            kwargs = {"data": body} if body is not None else {}
            async with self.session.request(method, url, headers=headers, **kwargs) as response:
                raw = await response.text()
                if response.status >= 400:
                    raise ExternalError("iLink %s %s HTTP %s" % (method, endpoint, response.status))
                try:
                    parsed = json.loads(raw) if raw else {}
                except json.JSONDecodeError as exc:
                    raise ExternalError("iLink %s returned malformed JSON" % endpoint) from exc
                if not isinstance(parsed, dict):
                    raise ExternalError("iLink %s returned a non-object" % endpoint)
                return parsed

        try:
            return await asyncio.wait_for(_do(), timeout=timeout_ms / 1000)
        except asyncio.TimeoutError:
            if endpoint == EP_GET_UPDATES:
                return {}
            raise

    async def post(self, *, base_url: str, endpoint: str, payload: dict, token: str | None, timeout_ms: int, include_base_info: bool = True) -> dict:
        body_payload = dict(payload)
        if include_base_info:
            body_payload["base_info"] = {"channel_version": CHANNEL_VERSION, "bot_agent": BOT_AGENT}
        body = json.dumps(body_payload, ensure_ascii=False, separators=(",", ":"))
        return await self._request(
            "POST",
            base_url=base_url,
            endpoint=endpoint,
            headers=_headers(token, body),
            timeout_ms=timeout_ms,
            body=body,
        )

    async def get(self, *, base_url: str, endpoint: str, timeout_ms: int) -> dict:
        headers = {
            "iLink-App-Id": ILINK_APP_ID,
            "iLink-App-ClientVersion": str(ILINK_APP_CLIENT_VERSION),
        }
        return await self._request("GET", base_url=base_url, endpoint=endpoint, headers=headers, timeout_ms=timeout_ms)

    async def fetch_qr(self, *, base_url: str | None = None, bot_type: str = BOT_TYPE) -> tuple[str, str]:
        resp = await self.post(
            base_url=base_url or ILINK_BASE_URL,
            endpoint="%s?bot_type=%s" % (EP_GET_BOT_QR, bot_type),
            payload={"local_token_list": []},
            token=None,
            timeout_ms=QR_TIMEOUT_MS,
            include_base_info=False,
        )
        return str(resp.get("qrcode") or ""), str(resp.get("qrcode_img_content") or "")

    async def qr_status(self, *, base_url: str, qrcode: str) -> dict:
        return await self.get(
            base_url=base_url,
            endpoint="%s?qrcode=%s" % (EP_GET_QR_STATUS, quote(qrcode, safe="")),
            timeout_ms=QR_TIMEOUT_MS,
        )

    async def get_updates(self, *, base_url: str, token: str, sync_buf: str, timeout_ms: int = LONG_POLL_TIMEOUT_MS) -> dict:
        try:
            return await self.post(
                base_url=base_url,
                endpoint=EP_GET_UPDATES,
                payload={"get_updates_buf": sync_buf},
                token=token,
                timeout_ms=timeout_ms + 5_000,
            )
        except asyncio.TimeoutError:
            return {"ret": 0, "msgs": [], "get_updates_buf": sync_buf}

    async def send_items(self, *, base_url: str, token: str, to: str, item_list: list, context_token: str, client_id: str) -> dict:
        message = {
            "from_user_id": "",
            "to_user_id": to,
            "client_id": client_id,
            "message_type": MSG_TYPE_BOT,
            "message_state": MSG_STATE_FINISH,
            "item_list": item_list,
        }
        if context_token:
            message["context_token"] = context_token
        return await self.post(
            base_url=base_url,
            endpoint=EP_SEND_MESSAGE,
            payload={"msg": message},
            token=token,
            timeout_ms=API_TIMEOUT_MS,
        )

    async def get_config(self, *, base_url: str, token: str, user_id: str, context_token: str) -> dict:
        payload = {"ilink_user_id": user_id}
        if context_token:
            payload["context_token"] = context_token
        return await self.post(
            base_url=base_url,
            endpoint=EP_GET_CONFIG,
            payload=payload,
            token=token,
            timeout_ms=CONFIG_TIMEOUT_MS,
        )

    async def send_typing(self, *, base_url: str, token: str, user_id: str, typing_ticket: str) -> dict:
        return await self.post(
            base_url=base_url,
            endpoint=EP_SEND_TYPING,
            payload={"ilink_user_id": user_id, "typing_ticket": typing_ticket, "status": TYPING_START},
            token=token,
            timeout_ms=CONFIG_TIMEOUT_MS,
        )


_QUOTE_MEDIA = {
    ITEM_IMAGE: "(image)",
    ITEM_VIDEO: "(video)",
    ITEM_FILE: "(file)",
    ITEM_VOICE: "(voice)",
}


def _flatten_items(item_list: list) -> list:
    out = []
    for item in item_list or []:
        if not isinstance(item, dict):
            continue
        out.append(item)
        ref = item.get("ref_msg")
        if isinstance(ref, dict) and isinstance(ref.get("message_item"), dict):
            out.append(ref["message_item"])
    return out


def _quoted_block(item: dict) -> str:
    ref = item.get("ref_msg") if isinstance(item, dict) else None
    if not isinstance(ref, dict) or not ref:
        return ""
    ref_item = ref.get("message_item") or {}
    if not isinstance(ref_item, dict) or not ref_item:
        return ""
    title = str(ref.get("title") or "").strip()
    kind = ref_item.get("type")
    if kind in _QUOTE_MEDIA:
        return "[Quoted message]: %s" % (title or _QUOTE_MEDIA[kind])
    quoted = _extract_text([ref_item])
    snippet = title
    if quoted:
        snippet = ("%s | %s" % (title, quoted)).strip(" |") if title else quoted
    if not snippet:
        return ""
    return "[Quoted message]: %s" % snippet


def _extract_text(item_list: list) -> str:
    for item in item_list or []:
        if not isinstance(item, dict) or item.get("type") != ITEM_TEXT:
            continue
        text = str((item.get("text_item") or {}).get("text") or "")
        block = _quoted_block(item)
        if block:
            return ("%s\n\n%s" % (block, text)).strip() if text else block
        return text
    for item in item_list or []:
        if not isinstance(item, dict) or item.get("type") != ITEM_VOICE:
            continue
        voice = item.get("voice_item") or {}
        text = str(voice.get("text") or "")
        if text and not (voice.get("media") or {}):
            return "[Voice transcription provided by Weixin]\n%s" % text
    return ""


def _reply_snippet(text: str) -> str:
    prefix = "[Quoted message]: "
    if not text.startswith(prefix):
        return ""
    return text[len(prefix):].split("\n", 1)[0].strip()


def _guess_private(message: dict, bot_id: str) -> tuple[bool, str]:
    room_id = str(message.get("room_id") or message.get("chat_room_id") or "").strip()
    sender = str(message.get("from_user_id") or "").strip()
    to_user = str(message.get("to_user_id") or "").strip()
    if room_id or sender.endswith("@chatroom"):
        return False, room_id or sender
    if to_user and bot_id and to_user != bot_id and message.get("msg_type") == 1:
        return False, to_user
    return True, sender


def _media_builder(filename: str, content_type: str):
    mime = (content_type or "").lower()
    name = (filename or "").lower()
    if mime.startswith("image/") or name.endswith((".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp")):
        return MEDIA_IMAGE, ITEM_IMAGE, "image_item"
    if mime.startswith("video/") or name.endswith((".mp4", ".mov", ".mkv", ".webm")):
        return MEDIA_VIDEO, ITEM_VIDEO, "video_item"
    return MEDIA_FILE, ITEM_FILE, "file_item"


def _media_item(item_type: int, key: str, **kw) -> dict:
    media = {
        "encrypt_query_param": kw["encrypt_query_param"],
        "aes_key": kw["aes_key_for_api"],
        "encrypt_type": 1,
    }
    extra = {}
    if item_type == ITEM_FILE:
        extra = {"file_name": kw["filename"], "len": str(kw["plaintext_size"])}
    elif item_type == ITEM_IMAGE:
        extra = {"mid_size": kw["ciphertext_size"]}
    elif item_type == ITEM_VIDEO:
        extra = {"video_size": kw["ciphertext_size"], "play_length": 0, "video_md5": kw.get("rawfilemd5", "")}
    return {"type": item_type, key: {"media": media, **extra}}


class WeixinIO:
    def __init__(self, conductor):
        self.conductor = conductor
        self._sessions: dict[str, aiohttp.ClientSession] = {}
        self._contexts: dict[str, ContextTokenStore] = {}
        self._typing: dict[str, tuple[str, float]] = {}
        self._seen: dict[str, set[str]] = {}
        self._poll_timeout_ms: dict[str, int] = {}

    def _context(self, acct_id: str) -> ContextTokenStore:
        store = self._contexts.get(acct_id)
        if store is None:
            store = ContextTokenStore(os.path.join(account_dir(self.conductor, acct_id), "context.json"))
            self._contexts[acct_id] = store
        return store

    async def session(self, acct_id: str) -> aiohttp.ClientSession:
        current = self._sessions.get(acct_id)
        if current is not None and not current.closed:
            return current
        current = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, connect=20, sock_connect=20),
            headers={"User-Agent": values.user_agent},
        )
        self._sessions[acct_id] = current
        return current

    async def close(self) -> None:
        for session in list(self._sessions.values()):
            if session and not session.closed:
                await session.close()
        self._sessions.clear()

    def _remember(self, acct_id: str, key: str) -> bool:
        seen = self._seen.setdefault(acct_id, set())
        if key in seen:
            return True
        seen.add(key)
        if len(seen) > 500:
            self._seen[acct_id] = set(list(seen)[-250:])
        return False

    async def send_text(self, *, acct_id: str, creds: dict, chat_id: str, text: str) -> bool:
        client = ILinkClient(await self.session(acct_id))
        store = self._context(acct_id)
        context_token = await store.get(chat_id)
        chunks = prepare_outbound_text("weixin", text or "")
        if not chunks:
            return False
        for index, chunk in enumerate(chunks):
            ok = await self._send_text_chunk(
                client,
                acct_id=acct_id,
                creds=creds,
                chat_id=chat_id,
                chunk=chunk,
                context_token=context_token,
                store=store,
            )
            if not ok:
                return False
            context_token = await store.get(chat_id)
            if index + 1 < len(chunks):
                await asyncio.sleep(1.0)
        return True

    async def _send_text_chunk(self, client, *, acct_id, creds, chat_id, chunk, context_token, store) -> bool:
        token = context_token
        retried = False
        last_error = ""
        for _ in range(4):
            try:
                resp = await client.send_items(
                    base_url=creds["base_url"],
                    token=creds["token"],
                    to=chat_id,
                    item_list=[{"type": ITEM_TEXT, "text_item": {"text": chunk}}],
                    context_token=token,
                    client_id="station-weixin-%s" % uuid.uuid4().hex,
                )
            except (aiohttp.ClientError, asyncio.TimeoutError, ExternalError) as exc:
                last_error = str(exc)
                await asyncio.sleep(1)
                continue
            ret, errcode = resp.get("ret"), resp.get("errcode")
            if not _api_failed(resp):
                return True
            errmsg = resp.get("errmsg") or resp.get("msg") or ""
            if _is_session_expired(resp, ret, errcode) and token and not retried:
                token = ""
                retried = True
                await store.drop(chat_id)
                continue
            if _is_stale_session(ret, errcode, errmsg):
                logger.error("weixin session not ready acct_id=%s chat_id=%s errmsg=%s", acct_id, chat_id, errmsg)
                return False
            if ret == SESSION_EXPIRED_ERRCODE or errcode == SESSION_EXPIRED_ERRCODE:
                invalidate_credentials(self.conductor, acct_id)
                await report_account_outdated(self.conductor, acct_id, "weixin_session_expired", str(errmsg or "session expired"))
                return False
            last_error = "ret=%s errcode=%s errmsg=%s" % (ret, errcode, errmsg)
            await asyncio.sleep(1)
        logger.error("weixin send failed acct_id=%s chat_id=%s error=%s", acct_id, chat_id, last_error)
        return False

    async def send_typing(self, *, acct_id: str, creds: dict, chat_id: str) -> bool:
        cached = self._typing.get("%s:%s" % (acct_id, chat_id))
        ticket = ""
        if cached and time.monotonic() - cached[1] < 600:
            ticket = cached[0]
        client = ILinkClient(await self.session(acct_id))
        if not ticket:
            try:
                resp = await client.get_config(
                    base_url=creds["base_url"],
                    token=creds["token"],
                    user_id=chat_id,
                    context_token=await self._context(acct_id).get(chat_id),
                )
            except (aiohttp.ClientError, asyncio.TimeoutError, ExternalError) as exc:
                logger.info("weixin typing config failed acct_id=%s error=%s", acct_id, exc)
                return True
            ticket = str(resp.get("typing_ticket") or "")
            if ticket:
                self._typing["%s:%s" % (acct_id, chat_id)] = (ticket, time.monotonic())
        if not ticket:
            return True
        try:
            await client.send_typing(
                base_url=creds["base_url"],
                token=creds["token"],
                user_id=chat_id,
                typing_ticket=ticket,
            )
        except (aiohttp.ClientError, asyncio.TimeoutError, ExternalError) as exc:
            logger.info("weixin typing failed acct_id=%s error=%s", acct_id, exc)
        return True

    async def send_file(self, *, acct_id: str, creds: dict, chat_id: str, filename: str, content_type: str, data: bytes, caption: str) -> bool:
        media_type, item_type, item_key = _media_builder(filename, content_type)
        aes_key = secrets.token_bytes(16)
        filekey = secrets.token_hex(16)
        rawsize = len(data)
        rawfilemd5 = hashlib.md5(data).hexdigest()
        ciphertext = _aes128_ecb_encrypt(data, aes_key)
        client = ILinkClient(await self.session(acct_id))
        upload = await client.post(
            base_url=creds["base_url"],
            endpoint=EP_GET_UPLOAD_URL,
            payload={
                "filekey": filekey,
                "media_type": media_type,
                "to_user_id": chat_id,
                "rawsize": rawsize,
                "rawfilemd5": rawfilemd5,
                "filesize": _padded_size(rawsize),
                "no_need_thumb": True,
                "aeskey": aes_key.hex(),
            },
            token=creds["token"],
            timeout_ms=API_TIMEOUT_MS,
        )
        upload_param = str(upload.get("upload_param") or "")
        upload_url = str(upload.get("upload_full_url") or "")
        if not upload_url and upload_param:
            upload_url = "%s/upload?encrypted_query_param=%s&filekey=%s" % (
                creds["cdn_base_url"].rstrip("/"),
                quote(upload_param, safe=""),
                quote(filekey, safe=""),
            )
        if not upload_url:
            logger.error("weixin upload url missing acct_id=%s", acct_id)
            return False
        session = await self.session(acct_id)
        async with session.post(upload_url, data=ciphertext, headers={"Content-Type": "application/octet-stream"}) as response:
            encrypted_param = response.headers.get("x-encrypted-param") if response.status == 200 else ""
            await response.read()
            if not encrypted_param:
                logger.error("weixin upload failed acct_id=%s status=%s", acct_id, response.status)
                return False
        item = _media_item(
            item_type,
            item_key,
            encrypt_query_param=encrypted_param,
            aes_key_for_api=base64.b64encode(aes_key.hex().encode("ascii")).decode("ascii"),
            ciphertext_size=len(ciphertext),
            plaintext_size=rawsize,
            filename=filename or "file",
            rawfilemd5=rawfilemd5,
        )
        store = self._context(acct_id)
        context_token = await store.get(chat_id)
        lists = []
        prepared = prepare_outbound_caption("weixin", caption or "")
        if prepared:
            lists.append([{"type": ITEM_TEXT, "text_item": {"text": prepared}}])
        lists.append([item])
        for item_list in lists:
            resp = await client.send_items(
                base_url=creds["base_url"],
                token=creds["token"],
                to=chat_id,
                item_list=item_list,
                context_token=context_token,
                client_id="station-weixin-%s" % uuid.uuid4().hex,
            )
            if _api_failed(resp):
                ret, errcode = resp.get("ret"), resp.get("errcode")
                errmsg = resp.get("errmsg") or resp.get("msg") or ""
                if _is_session_expired(resp, ret, errcode) and context_token:
                    context_token = ""
                    await store.drop(chat_id)
                    resp = await client.send_items(
                        base_url=creds["base_url"],
                        token=creds["token"],
                        to=chat_id,
                        item_list=item_list,
                        context_token="",
                        client_id="station-weixin-%s" % uuid.uuid4().hex,
                    )
                if _api_failed(resp):
                    logger.error("weixin media send failed acct_id=%s errmsg=%s", acct_id, errmsg)
                    return False
        return True

    def _cache_media(self, acct_id: str, data: bytes, filename: str, mime: str) -> str:
        file_id = uuid.uuid4().hex
        folder = os.path.join(account_dir(self.conductor, acct_id), "media")
        os.makedirs(folder, exist_ok=True)
        blob = os.path.join(folder, file_id)
        with open(blob, "wb") as handle:
            handle.write(data)
        _write_json(blob + ".json", {"file_name": filename, "content_type": mime})
        return file_id

    def read_cached_media(self, acct_id: str, file_id: str) -> bytes | None:
        safe = (file_id or "").strip()
        if not safe or "/" in safe or ".." in safe:
            return None
        blob = os.path.join(account_dir(self.conductor, acct_id), "media", safe)
        try:
            with open(blob, "rb") as handle:
                return handle.read()
        except OSError:
            return None

    async def notify(self, acct_id: str, creds: dict, endpoint: str) -> None:
        try:
            await ILinkClient(await self.session(acct_id)).post(
                base_url=creds["base_url"],
                endpoint=endpoint,
                payload={},
                token=creds["token"],
                timeout_ms=CONFIG_TIMEOUT_MS,
            )
        except (aiohttp.ClientError, asyncio.TimeoutError, ExternalError) as exc:
            logger.info("weixin %s failed acct_id=%s error=%s", endpoint, acct_id, exc)

    async def _download_media(self, client: ILinkClient, session, *, cdn_base_url: str, media: dict, aes_key_b64: str) -> bytes:
        encrypted = str(media.get("encrypt_query_param") or "")
        full_url = str(media.get("full_url") or "")
        cdn_host = urlparse(cdn_base_url).hostname or ""
        if full_url and _cdn_allowed(full_url, extra_host=cdn_host):
            url = full_url
        elif encrypted:
            url = "%s/download?encrypted_query_param=%s" % (cdn_base_url.rstrip("/"), quote(encrypted, safe=""))
        elif full_url:
            _assert_cdn_url(full_url)
            url = full_url
        else:
            raise ExternalError("WeChat media item has no download URL")
        async with session.get(url) as response:
            response.raise_for_status()
            raw = await response.read()
        if aes_key_b64:
            return _aes128_ecb_decrypt(raw, _parse_aes_key(aes_key_b64))
        return raw

    async def _collect_attachments(self, client, session, *, acct_id: str, creds: dict, item_list: list) -> list[dict]:
        attachments = []
        for item in item_list or []:
            if not isinstance(item, dict):
                continue
            spec = _INBOUND_KIND.get(item.get("type"))
            if not spec:
                continue
            key, kind, mime = spec
            payload = item.get(key) or {}
            media = payload.get("media") or {}
            filename = str(payload.get("file_name") or kind)
            if key != "image_item" and not str((media or {}).get("aes_key") or "").strip():
                continue
            aes_key = media.get("aes_key")
            if key == "image_item" and payload.get("aeskey"):
                try:
                    aes_key = base64.b64encode(bytes.fromhex(str(payload.get("aeskey")))).decode("ascii")
                except ValueError:
                    aes_key = media.get("aes_key")
            try:
                data = await self._download_media(
                    client,
                    session,
                    cdn_base_url=creds["cdn_base_url"],
                    media=media,
                    aes_key_b64=str(aes_key or ""),
                )
            except (aiohttp.ClientError, asyncio.TimeoutError, ExternalError, ValueError) as exc:
                logger.info("weixin media download failed acct_id=%s error=%s", acct_id, exc)
                continue
            file_id = self._cache_media(acct_id, data, filename, mime or "application/octet-stream")
            attachments.append({
                "type": kind,
                "file_id": file_id,
                "file_name": filename,
                "content_type": mime or "application/octet-stream",
            })
        return attachments

    async def handle_message(self, *, acct_id: str, creds: dict, message: dict) -> None:
        sender = str(message.get("from_user_id") or "").strip()
        message_id = str(message.get("message_id") or "").strip()
        if not sender or sender == creds["bot_id"]:
            return
        if message_id and self._remember(acct_id, message_id):
            return
        item_list = message.get("item_list") or []
        text = _extract_text(item_list)
        private, chat_id = _guess_private(message, creds["bot_id"])
        if not private or not chat_id:
            return
        context_token = str(message.get("context_token") or "").strip()
        if context_token:
            await self._context(acct_id).set(sender, context_token)
        session = await self.session(acct_id)
        client = ILinkClient(session)
        attachments = await self._collect_attachments(
            client, session, acct_id=acct_id, creds=creds, item_list=_flatten_items(item_list)
        )
        if not text and not attachments:
            return
        mapped = await self.conductor.ensure_chat_mapping(
            acct_id=acct_id,
            chat_id=chat_id,
            chat_type="weixin",
            carrier_user_id=sender,
        )
        if not mapped.model_id:
            return
        body = {
            "text": text,
            "user_id": sender,
            "platform": "weixin",
            "chat_type": "private",
            "chat_id": chat_id,
            "attachments": attachments,
            "msg_id": message_id,
        }
        reply_to_text = _reply_snippet(text)
        if reply_to_text:
            body["reply_to_text"] = reply_to_text
        await self.conductor.deliver_inbound(
            model_id=mapped.model_id,
            acct_id=acct_id,
            chat_id=chat_id,
            request_id=message_id or uuid.uuid4().hex,
            body=body,
        )

    async def poll_once(self, acct_id: str) -> str:
        creds = load_credentials(self.conductor, acct_id)
        if not creds:
            return "missing"
        sync_buf = load_sync_buf(self.conductor, acct_id)
        client = ILinkClient(await self.session(acct_id))
        timeout_ms = self._poll_timeout_ms.get(acct_id, LONG_POLL_TIMEOUT_MS)
        response = await client.get_updates(
            base_url=creds["base_url"], token=creds["token"], sync_buf=sync_buf, timeout_ms=timeout_ms
        )
        if not response:
            return "timeout"
        ret, errcode = response.get("ret", 0), response.get("errcode", 0)
        if _api_failed(response):
            if _is_session_expired(response, ret, errcode) and not _is_stale_session(ret, errcode, response.get("errmsg") or response.get("msg")):
                invalidate_credentials(self.conductor, acct_id)
                await report_account_outdated(
                    self.conductor,
                    acct_id,
                    "weixin_session_expired",
                    str(response.get("errmsg") or response.get("msg") or "session expired"),
                )
                return "expired"
            logger.warning(
                "weixin getupdates failed acct_id=%s ret=%s errcode=%s errmsg=%s",
                acct_id,
                ret,
                errcode,
                response.get("errmsg", ""),
            )
            return "error"
        for message in response.get("msgs") or []:
            if isinstance(message, dict):
                await self.handle_message(acct_id=acct_id, creds=creds, message=message)
        suggested = response.get("longpolling_timeout_ms")
        if isinstance(suggested, int) and suggested > 0:
            self._poll_timeout_ms[acct_id] = suggested
        nxt = response.get("get_updates_buf")
        if nxt and str(nxt) != sync_buf:
            save_sync_buf(self.conductor, acct_id, str(nxt))
        return "ok"


class WeixinAdapter(LocalPlatformAdapter):
    acct_type = "weixin"
    capabilities = frozenset({"send_typing", "download_file", "send_message", "send_media"})

    def __init__(self, conductor):
        self.conductor = conductor
        self.io = WeixinIO(conductor)

    def _creds(self, acct_id: str) -> dict | None:
        return load_credentials(self.conductor, acct_id)

    async def send_typing(self, *, acct: dict, token: str, chat_id: str) -> bool:
        acct_id = ext_id(acct.get("acct_id"), "acct_id").strip()
        creds = self._creds(acct_id)
        if not creds:
            return False
        return await self.io.send_typing(acct_id=acct_id, creds=creds, chat_id=chat_id)

    async def download_file(self, *, acct: dict, token: str, file_id: str) -> bytes | None:
        acct_id = ext_id(acct.get("acct_id"), "acct_id").strip()
        return self.io.read_cached_media(acct_id, file_id)

    async def send_message(self, *, acct: dict, token: str, chat_id: str, text: str, reply_to=None, keyboard=None) -> bool:
        acct_id = ext_id(acct.get("acct_id"), "acct_id").strip()
        creds = self._creds(acct_id)
        if not creds:
            return False
        text = join_text_and_keyboard(text, keyboard)
        if not text:
            return False
        return await self.io.send_text(acct_id=acct_id, creds=creds, chat_id=chat_id, text=text)

    async def send_media(self, *, acct, token, chat_id, method, payload, file_bytes, caption, reply_to) -> bool:
        acct_id = ext_id(acct.get("acct_id"), "acct_id").strip()
        creds = self._creds(acct_id)
        if not creds or file_bytes is None:
            return False
        filename = ext_str(payload.get("file_name"), "file_name", default="file")
        content_type = ext_str(payload.get("content_type"), "content_type")
        return await self.io.send_file(
            acct_id=acct_id,
            creds=creds,
            chat_id=chat_id,
            filename=filename,
            content_type=content_type,
            data=file_bytes,
            caption=caption or "",
        )

    async def poller_loop(self, acct_id: str) -> None:
        creds = load_credentials(self.conductor, acct_id)
        if creds:
            await self.io.notify(acct_id, creds, EP_NOTIFY_START)
        try:
            await self._poller_loop(acct_id)
        finally:
            creds = load_credentials(self.conductor, acct_id)
            if creds:
                await self.io.notify(acct_id, creds, EP_NOTIFY_STOP)

    async def _poller_loop(self, acct_id: str) -> None:
        failures = 0
        while not self.conductor.poller_stop.is_set():
            try:
                status = await self.io.poll_once(acct_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("unexpected where=weixin_poller acct_id=%s error=%s", acct_id, exc, exc_info=exc)
                status = "error"
            if status == "expired":
                return
            if status == "ok":
                failures = 0
                continue
            if status == "timeout":
                continue
            failures += 1
            await asyncio.sleep(30 if failures >= 3 else 2)
            if failures >= 3:
                failures = 0

    async def close(self) -> None:
        await self.io.close()
