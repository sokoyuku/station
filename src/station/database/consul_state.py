from station.access import require_service_address, same_prototype
from station.client.consul import fetch_model
from station.client.context import update_client_context_prototype
from station import logger

def _norm_addr(value):
    if value is None:
        return ""
    return str(value).strip().rstrip("/")

def _acct_rich(model):
    for acct in model.get("accts") or []:
        if isinstance(acct, dict) and (acct.get("acct_token") or acct.get("acct_type") or acct.get("acct_username")):
            return True
    return False

def _snapshot_version(remote, key):
    from station.conductor.util import ext_int
    from station.errors import ExternalError

    value = None if remote is None else remote.get(key)
    if value is None:
        raise ExternalError("missing %s" % key, status=502)
    value = ext_int(value, key)
    if value <= 0:
        raise ExternalError("invalid %s" % key, status=502)
    return value


def version_is_stale(local, remote_version, field):
    if not local or remote_version is None:
        return False
    stored = local.get(field)
    if stored is None:
        stored = 0
    stored = int(stored)
    return stored > 0 and int(remote_version) <= stored


def log_stale_snapshot(kind, model_id, remote_version, local_version):
    if int(remote_version) < int(local_version):
        logger.error(
            "stale %s snapshot model_id=%s remote=%s local=%s",
            kind,
            model_id,
            remote_version,
            local_version,
        )


def _require_conductor_address(remote):
    if remote is None:
        return
    addr = remote.get("conductor_address")
    if addr is None or not str(addr).strip():
        return
    require_service_address(addr)


async def apply_consul_model(db, model_id, remote):
    _require_conductor_address(remote)
    local = await db.get_model(model_id)
    remote_proto = None if remote is None else remote.get("prototype_id")
    foreign = (
        local is not None
        and remote_proto is not None
        and not same_prototype(local.get("prototype_id"), remote_proto)
    )
    if not foreign:
        remote_version = _snapshot_version(remote, "version")
        if version_is_stale(local, remote_version, "version"):
            log_stale_snapshot("model", model_id, remote_version, local.get("version"))
            return local
        if local and _acct_rich(local) and not _acct_rich(remote):
            updated = dict(local)
            changed = False
            if _norm_addr(local.get("conductor_address")) != _norm_addr(remote.get("conductor_address")):
                updated["conductor_address"] = remote.get("conductor_address") or ""
                changed = True
            if changed:
                await db.put_model(model_id, updated)
                stored = await db.get_model(model_id)
                if stored is not None:
                    return stored
            return updated
    await db.put_model(model_id, remote)
    remote_model_id = remote.get("model_id")
    if remote_model_id and remote_model_id != model_id:
        await db.put_model(remote_model_id, remote)
    stored = await db.get_model(model_id)
    if stored is None and remote_model_id:
        stored = await db.get_model(remote_model_id)
    if stored is None:
        return remote
    return stored

async def fetch_and_apply_model(db, model_id, session, consul_url, token):
    remote = await fetch_model(session=session, consul_url=consul_url, token=token, model_id=model_id)
    return await apply_consul_model(db, model_id, remote)

def merge_consul_prototype(local, remote):
    merged = dict(local) if local else {}
    for key, value in remote.items():
        merged[key] = value
    if "call_support" not in remote and "call_support" in merged:
        merged.pop("call_support", None)
    return merged

async def apply_consul_prototype(db, remote, ctx=None):
    remote = dict(remote)
    prototype_id = remote.get("prototype_id")
    local = None
    if db is not None and prototype_id is not None:
        local = await db.get_prototype_info(prototype_id)
    merged = merge_consul_prototype(local, remote)
    if db is not None:
        await db.put_prototype(merged)
    if ctx is not None:
        update_client_context_prototype(ctx, merged)
    return merged
