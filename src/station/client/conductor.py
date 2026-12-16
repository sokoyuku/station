import asyncio
import json
import os

import aiohttp

from station.access import require_service_address
from station.client.retry import CircuitOpen, RetryableError, is_transient_status, retry_transient
from station.conductor.platforms.policy import plan_outbound
from station.database.consul_state import apply_consul_prototype, fetch_and_apply_model
from station.errors import ExternalError
from station import logger
from station.prototypes.boundary import ext_dict, ext_int, ext_str
from station.runtime import values
from station.timeouts import BoundedSemaphore


def conductor_timeout():
    total = values.conductor_timeout_seconds
    connect = values.connect_timeout_seconds
    return aiohttp.ClientTimeout(total=total, connect=connect, sock_connect=connect, sock_read=total)

_SUPPORTED_REPLY_METHODS = {
    "send_message",
    "send_photo",
    "send_video",
    "send_audio",
    "send_document",
    "send_voice",
    "send_animation",
    "send_sticker",
}

_SUPPORTED_GATEWAY_METHODS = {
    "send_webrtc",
    "send_discord_voice",
    "send_typing",
    "download_file",
}

_SUPPORTED_METHODS = _SUPPORTED_REPLY_METHODS | _SUPPORTED_GATEWAY_METHODS

_outbound_sem: asyncio.Semaphore | None = None
_outbound_sem_limit = 0

def configure_outbound_concurrency(limit: int) -> None:
    global _outbound_sem, _outbound_sem_limit
    if limit <= 0:
        _outbound_sem = None
        _outbound_sem_limit = 0
        return
    if _outbound_sem is None or limit != _outbound_sem_limit:
        _outbound_sem = BoundedSemaphore(limit, where="conductor outbound")
        _outbound_sem_limit = limit

def _outbound_semaphore() -> asyncio.Semaphore | None:
    if _outbound_sem_limit <= 0:
        return None
    return _outbound_sem

async def _sync_prototype_from_consul(ctx):
    from station.client.consul import fetch_prototype

    fetched = await fetch_prototype(session=ctx.session, consul_url=ctx.consul_url, token=ctx.token)
    await apply_consul_prototype(ctx.db, fetched, ctx)
    return True

async def _sync_model_from_consul(ctx, model_id, token):
    from station.client.consul import fetch_model
    from station.database.consul_state import apply_consul_model

    remote = await fetch_model(session=ctx.session, consul_url=ctx.consul_url, token=token, model_id=model_id)
    await apply_consul_model(ctx.db, model_id, remote)
    if ctx.model_versions is not None and model_id:
        ctx.model_versions.pop(model_id, None)
    return True

def _ext_addr(value, name):
    if value is None:
        return ""
    return ext_str(name, value, default="").rstrip("/")

def _ext_version(value, name):
    if value is None:
        return 0
    return ext_int(name, value)

def _extract_conductor_address_from_491(body):
    body = ext_dict("conductor 491 body", body)
    data = body.get("data")
    if data is None:
        return ""
    data = ext_dict("conductor 491 data", data)
    return _ext_addr(data.get("conductor_address"), "conductor_address")

async def _update_conductor_addr(ctx, model_id, conductor_address):
    if not conductor_address:
        return
    conductor_address = require_service_address(conductor_address).rstrip("/")
    if ctx.conductor_addresses is not None and model_id:
        ctx.conductor_addresses[model_id] = conductor_address
    if ctx.db:
        await ctx.db.update_model_conductor_addr(model_id, conductor_address)

async def _conductor_address_from_consul(ctx, model_id, token, body):
    _extract_conductor_address_from_491(body)
    try:
        if ctx.db:
            remote = await fetch_and_apply_model(ctx.db, model_id, ctx.session, ctx.consul_url, token)
        else:
            from station.client.consul import fetch_model

            remote = await fetch_model(session=ctx.session, consul_url=ctx.consul_url, token=token, model_id=model_id)
    except ExternalError as e:
        logger.error("conductor address refresh failed model_id=%s error=%s", model_id, e)
        return ""
    consul_addr = _ext_addr(remote.get("conductor_address"), "conductor_address")
    if not consul_addr:
        logger.error("consul model has empty conductor_address model_id=%s", model_id)
        if ctx.conductor_addresses is not None and model_id:
            ctx.conductor_addresses.pop(model_id, None)
        return ""
    await _update_conductor_addr(ctx, model_id, consul_addr)
    return consul_addr

async def _cached_model_versions(ctx, model_id):
    if not model_id:
        return 0, 0
    cached = ctx.model_versions.get(model_id)
    if cached is not None:
        return cached
    version = 0
    chat_version = 0
    if ctx.db is not None:
        stored = await ctx.db.get_model(model_id)
        if stored is not None:
            version = int(stored.get("version") or 0)
            chat_version = int(stored.get("chat_version") or 0)
    ctx.model_versions[model_id] = (version, chat_version)
    return version, chat_version


def _set_model_version_headers(headers, version, chat_version):
    headers["X-Model-Version"] = str(version)
    headers["X-Chat-Version"] = str(chat_version)


async def _maybe_add_prototype_version_header(ctx, headers):
    version = ctx.prototype_version
    if version is None and ctx.db and ctx.prototype_id:
        stored = await ctx.db.get_prototype_info(ctx.prototype_id)
        if stored is None:
            version = 0
        else:
            version = _ext_version(stored.get("version"), "version")
        ctx.prototype_version = version
    if version is None:
        version = 0
    headers["X-Prototype-Version"] = str(version)

def _build_headers_fast(ctx, token, model_id=None):
    headers = {}
    if token:
        headers["X-Prototype-Token"] = token
    version = ctx.prototype_version
    headers["X-Prototype-Version"] = str(0 if version is None else version)
    cached = ctx.model_versions.get(model_id) if model_id else None
    if cached is None:
        cached = (0, 0)
    _set_model_version_headers(headers, cached[0], cached[1])
    return headers

async def _build_headers(ctx, token, model_id=None):
    headers = {}
    if token:
        headers["X-Prototype-Token"] = token
    await _maybe_add_prototype_version_header(ctx, headers)
    model_version, chat_version = await _cached_model_versions(ctx, model_id)
    _set_model_version_headers(headers, model_version, chat_version)
    return headers

def _local_tenant(ctx):
    if ctx.app is None or ctx.prototype_id is None:
        return None
    registry = ctx.app.get("tenants")
    if registry is None:
        return None
    tenant = registry.get(ctx.prototype_id)
    if tenant is None or not tenant.is_local:
        return None
    return tenant

def _local_conductor(ctx):
    if _local_tenant(ctx) is None:
        return None
    lc = ctx.app.get("local_conductor")
    if lc is None:
        return None
    return lc

async def _resolve_conductor_address(ctx, *, model_id, token):
    if ctx.conductor_addresses and model_id:
        cached = ctx.conductor_addresses.get(model_id)
        if cached is None:
            cached = ""
        cached = cached.strip()
        if cached:
            return require_service_address(cached).rstrip("/")

    conductor_address = ""
    if ctx.db and model_id:
        stored_model = await ctx.db.get_model(model_id)
        if stored_model is not None:
            conductor_address = _ext_addr(stored_model.get("conductor_address"), "conductor_address")

    if (
        not conductor_address
        and ctx.session
        and ctx.consul_url.strip()
        and token.strip()
        and model_id
    ):
        if ctx.db:
            remote = await fetch_and_apply_model(ctx.db, model_id, ctx.session, ctx.consul_url, token)
        else:
            from station.client.consul import fetch_model

            remote = await fetch_model(session=ctx.session, consul_url=ctx.consul_url, token=token, model_id=model_id)
        conductor_address = _ext_addr(remote.get("conductor_address"), "conductor_address")

    if not conductor_address:
        lc = _local_conductor(ctx)
        if lc is not None:
            conductor_address = _ext_addr(lc.conductor_address(), "conductor_address")

    if not conductor_address:
        return conductor_address
    conductor_address = require_service_address(conductor_address).rstrip("/")

    if ctx.conductor_addresses is not None and model_id:
        ctx.conductor_addresses[model_id] = conductor_address
    return conductor_address

async def _invoke_local(
    ctx,
    *,
    model_id,
    method,
    params,
    files,
    chat_id,
    acct_id,
):
    lc = _local_conductor(ctx)
    if lc is None:
        return None
    return await lc.invoke(
        method=method,
        prototype_id=ctx.prototype_id,
        model_id=model_id,
        chat_id=chat_id,
        acct_id=acct_id,
        params=params,
        files=files,
    )

def _prepare_request_data(payload, files, method=None):
    if not files:
        return {"json": payload}, []

    data = aiohttp.FormData()
    for k, v in payload.items():
        if isinstance(v, (dict, list)):
            data.add_field(k, json.dumps(v))
        else:
            data.add_field(k, v)

    opened_files = []
    try:
        for field_name, file_path in files.items():
            f = open(file_path, "rb")
            opened_files.append(f)
            data.add_field(field_name, f)
        return {"data": data}, opened_files
    except Exception:
        for f in opened_files:
            f.close()
        raise

def _close_opened_files(opened_files):
    for file_handle in opened_files:
        file_handle.close()

def _build_conductor_url(
    conductor_url,
    *,
    method,
    prototype_id,
    model_id,
    chat_id=None,
    acct_id=None,
):
    if not acct_id:
        return None
    chat_id_str = chat_id if chat_id else "0"
    return "%s/gateway/%s/%s/%s/%s/%s" % (conductor_url, method, chat_id_str, prototype_id, model_id, acct_id)

async def _conductor_proxy(
    ctx,
    *,
    model_id,
    token,
    method,
    params,
    files,
    chat_id,
    acct_id,
):
    if method not in _SUPPORTED_METHODS:
        return False

    if not ctx.prototype_version:
        try:
            await _sync_prototype_from_consul(ctx)
        except ExternalError as e:
            logger.error("conductor_proxy prototype sync failed method=%s error=%s", method, e)
            return False

    local_result = await _invoke_local(
        ctx,
        model_id=model_id,
        method=method,
        params=params,
        files=files,
        chat_id=chat_id,
        acct_id=acct_id,
    )
    if local_result is not None:
        return bool(local_result)

    if not ctx.session:
        return False

    try:
        conductor_url = await _resolve_conductor_address(ctx, model_id=model_id, token=token)
    except ExternalError as e:
        logger.error("conductor_proxy address failed method=%s model_id=%s error=%s", method, model_id, e)
        return False
    if not conductor_url:
        return False

    prototype_id = ctx.prototype_id

    for attempt in range(2):
        url = _build_conductor_url(
            conductor_url,
            method=method,
            prototype_id=prototype_id,
            model_id=model_id,
            chat_id=chat_id,
            acct_id=acct_id,
        )
        if not url:
            return False

        body = dict(params or {})
        request_kwargs, opened_files = _prepare_request_data(body, files, method)
        try:
            await _cached_model_versions(ctx, model_id)
            if ctx.prototype_version:
                headers = _build_headers_fast(ctx, token, model_id)
            else:
                headers = await _build_headers(ctx, token, model_id)

            async def _post():
                async with ctx.session.post(url, headers=headers, timeout=conductor_timeout(), **request_kwargs) as response:
                    status = response.status
                    body = None
                    if status in (490, 491) or status >= 400:
                        try:
                            body = await response.json(content_type=None)
                        except (aiohttp.ContentTypeError, json.JSONDecodeError, ValueError):
                            body = None
                    retry = is_transient_status(status)
                    if isinstance(body, dict) and body.get("retry") is True:
                        retry = True
                    if retry:
                        raise RetryableError("status=%s" % status)
                    return status, body

            try:
                status, body = await retry_transient(_post, circuit_name="conductor")
            except CircuitOpen:
                return False
            except (aiohttp.ClientConnectionError, asyncio.TimeoutError, RetryableError) as e:
                logger.error("conductor_proxy failed method=%s error=%s", method, e)
                return False
            if status == 490 and attempt == 0:
                try:
                    await _sync_prototype_from_consul(ctx)
                    await _sync_model_from_consul(ctx, model_id, token)
                except ExternalError as e:
                    logger.error("conductor_proxy prototype sync failed method=%s error=%s", method, e)
                    return False
                continue
            if status == 491 and attempt == 0:
                new_url = await _conductor_address_from_consul(ctx, model_id, token, body)
                if new_url:
                    conductor_url = new_url
                    continue
                return False
            if status >= 500:
                logger.error("conductor_proxy failed method=%s status=%s", method, status)
                return False
            if status >= 400:
                logger.warning("conductor_proxy failed method=%s status=%s", method, status)
                return False
            logger.debug("conductor_proxy ok: method=%s", method)
            return True
        finally:
            _close_opened_files(opened_files)

    return False

async def send_proxy(
    ctx,
    *,
    model_id=None,
    token=None,
    method="send_message",
    params=None,
    files=None,
    chat_id=None,
    acct_id=None,
    **kwargs):
    if params is None:
        params = {}
    params = dict(params)
    params.update(kwargs)

    if token is None and ctx.token:
        token = ctx.token

    sem = _outbound_semaphore()
    if sem is None:
        return await _conductor_proxy(
            ctx,
            model_id=model_id,
            token=token,
            method=method,
            params=params,
            files=files,
            chat_id=chat_id,
            acct_id=acct_id,
        )
    async with sem:
        return await _conductor_proxy(
            ctx,
            model_id=model_id,
            token=token,
            method=method,
            params=params,
            files=files,
            chat_id=chat_id,
            acct_id=acct_id,
        )

async def _gateway_file_transfer(
    ctx,
    *,
    model_id,
    token,
    method,
    params,
    max_attempts,
    acct_id,
    chat_id,
    error_label,
):
    if not ctx.session:
        return None
    if not acct_id:
        return None

    try:
        conductor_url = await _resolve_conductor_address(ctx, model_id=model_id, token=token)
    except ExternalError as e:
        logger.error("%s address failed model_id=%s error=%s", error_label, model_id, e)
        return None
    if not conductor_url:
        return None

    prototype_id = ctx.prototype_id
    chat_id_str = chat_id if chat_id else "0"
    request_kwargs, _ = _prepare_request_data(params, None, method=method)

    for attempt in range(max_attempts):
        url = "%s/gateway/%s/%s/%s/%s/%s" % (conductor_url, method, chat_id_str, prototype_id, model_id, acct_id)
        headers = await _build_headers(ctx, token, model_id)

        async def _post():
            async with ctx.session.post(url, headers=headers, timeout=conductor_timeout(), **request_kwargs) as response:
                status = response.status
                if is_transient_status(status):
                    raise RetryableError("status=%s" % status)
                body = None
                raw = None
                if status in (490, 491):
                    body = await response.json(content_type=None)
                elif status < 400:
                    raw = await response.read()
                return status, body, raw

        try:
            status, body, raw = await retry_transient(_post, circuit_name="conductor")
        except CircuitOpen:
            return None
        except (aiohttp.ClientConnectionError, asyncio.TimeoutError, RetryableError) as e:
            logger.error("%s failed error=%s", error_label, e)
            return None
        if status == 490:
            try:
                await _sync_prototype_from_consul(ctx)
                await _sync_model_from_consul(ctx, model_id, token)
            except ExternalError as e:
                logger.error("%s prototype sync failed error=%s", error_label, e)
                return None
            continue
        if status == 491:
            new_url = await _conductor_address_from_consul(ctx, model_id, token, body)
            if new_url:
                conductor_url = new_url
                continue
            return None
        if status >= 500:
            logger.error("%s failed status=%s", error_label, status)
            continue
        if status >= 400:
            logger.warning("%s failed status=%s", error_label, status)
            continue
        return raw

    return None

async def download_file(ctx, *, model_id=None, token=None, chat_id=None, file_id=None, max_attempts=3, acct_id=None):
    if token is None and ctx.token:
        token = ctx.token
    if not file_id:
        return None
    local_result = await _invoke_local(
        ctx,
        model_id=model_id,
        method="download_file",
        params={"file_id": file_id},
        files=None,
        chat_id=chat_id,
        acct_id=acct_id,
    )
    if local_result is not None:
        if local_result is False:
            return None
        return local_result
    return await _gateway_file_transfer(
        ctx,
        model_id=model_id,
        token=token,
        method="download_file",
        params={"file_id": file_id},
        max_attempts=max_attempts,
        acct_id=acct_id,
        chat_id=chat_id,
        error_label="Download",
    )

def resolve_attachment(proto, attachment):
    item = dict(attachment)
    fid = item.get("file_id")
    if not fid:
        return item
    remote = proto.remote_file_id_for(fid)
    if remote:
        item["remote_id"] = remote
    row = proto.file_row(fid)
    if row and row.get("status") == "ready":
        path = proto.resolve_file_id(fid)
        if os.path.isfile(path):
            item["local_path"] = path
    return item

async def _ensure_path(proto, file_id):
    if not file_id:
        return None
    try:
        meta = await proto.download_chat_file(file_id=file_id)
    except Exception as e:
        logger.error("unexpected where=outbound_ensure_path file_id=%s error=%s", file_id, e, exc_info=e)
        return None
    if not meta:
        return None
    return proto.resolve_file_id(file_id)

async def _send_step(proto, step, *, chat_id, acct_id):
    raw_params = step.get("params")
    params = dict(raw_params) if raw_params is not None else {}
    files = step.get("files")
    download = step.get("download")
    reused = step.get("reused")
    if reused is None:
        reused = False
    if download and not files and not reused:
        path = await _ensure_path(proto, download)
        if not path:
            return False
        field = step.get("field")
        files = {field if field is not None else "document": path}
    method = step.get("method")
    if method is None:
        method = "send_message"
    ok = await proto.send_proxy(
        method=method,
        chat_id=chat_id,
        params=params,
        files=files,
        acct_id=acct_id)
    if ok or not reused or not download:
        return ok
    path = await _ensure_path(proto, download)
    if not path:
        return False
    retry = dict(params)
    field = step.get("field")
    if field:
        retry.pop(field, None)
    return await proto.send_proxy(
        method=method,
        chat_id=chat_id,
        params=retry,
        files={field if field is not None else "document": path},
        acct_id=acct_id)

async def send_outbound(
    proto,
    *,
    text="",
    attachments=None,
    reply_to=None,
    chat_id=None,
    acct_id=None,
    platform="",
    chat_type="",
    keyboard=None):
    if not proto.client_context:
        return False
    if platform is None:
        platform = ""
    if chat_type is None:
        chat_type = ""
    if reply_to is not None and str(reply_to).startswith("callback:"):
        reply_to = ""
    resolved = []
    for att in attachments if attachments is not None else []:
        resolved.append(resolve_attachment(proto, att))
    steps = plan_outbound(
        platform,
        text=text,
        attachments=resolved,
        reply_to="" if reply_to is None else reply_to,
        chat_type=chat_type,
        keyboard=keyboard,
    )
    if not steps:
        return False
    ok = True
    for step in steps:
        if chat_type:
            step["params"]["chat_type"] = chat_type
        sent = await _send_step(
            proto,
            step,
            chat_id=chat_id,
            acct_id=acct_id,
        )
        if not sent:
            ok = False
    return ok
